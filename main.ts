// Sharpest Sprint — a momentum paper-trading bot for pump.fun bonding curves.
//
// Protocol: agent-fun/replay/v2. The harness streams NDJSON on stdin:
// a `hello` line, then one `batch` per slot carrying universe events, then
// `done`. We answer every batch with one `reply` line on stdout carrying
// our orders for that slot. Orders decided at slot s resolve at s + 2
// (latency_slots), against the post-trade reserves of that slot, with
// ~1.25% curve fees per side plus a flat tx fee per order, and a seeded 2%
// of orders fail outright. Everything here is deterministic: no clocks, no
// randomness, no network, no file reads — the bot's only input is stdin.
//
// Strategy (written from first principles for bonding-curve memecoins):
//   * Ride fresh breakouts. A coin earns a buy only while it is young, its
//     price has risen sharply over its last dozen trades, buyers dominate
//     recent volume, and the price is still hugging its recent high. Most
//     pump.fun coins rug within minutes, so we only chase coins the crowd
//     is already pushing up, and we never average down. Two tiers: proven
//     curves (>= 20 SOL of real reserves) take the base gates, while
//     emerging curves (8-20 SOL) must show a much stronger move to earn a
//     smaller buy — the small-curve band is where most rugs live.
//   * Size small and capped. Each buy targets 0.12 SOL but never more than
//     0.9% of the curve's real SOL reserves (the harness caps orders at 1%),
//     and never below 0.012 SOL, so every round trip clears the 0.01 SOL
//     minimum the guardrails demand. At most 5 positions stay open.
//   * Exit fast, win or lose. Take profit at +20%, stop out at -8%,
//     trail 6% once a coin is up 12%, dump stale coins after ~8 minutes
//     of holding or ~6 minutes without a trade. Sells allow 20% slippage
//     so a stop-loss still executes while a coin rugs, instead of being
//     rejected and riding the coin to zero. Quick turnover is what
//     lets 5 slots cover the 20-distinct-mint minimum over a 6h window.
//   * Never re-buy a coin we just sold (10-minute cooldown) and never buy
//     a completed curve; the harness closes those positions itself.
//
// All prices come from the curve's virtual reserves:
//   price (lamports per token) = virtual_sol_reserves / virtual_token_reserves
// Marks in a batch only cover positions and pending orders, so the bot
// tracks every mint's price itself from the TradeEvents it is handed.

import * as readline from "node:readline";

// ------------------------------------------------------------------ tuning

// One SOL in lamports.
const LAMPORTS_PER_SOL = 1_000_000_000n;
// Flat tx fee per order, filled from the hello message (base + priority).
let txFeeLamports = 105_000n;

// Target size of one entry, in lamports.
const BUY_TARGET_LAMPORTS = 120_000_000n; // 0.12 SOL
// Smallest buy we bother with (guardrail minimum round trip is 0.01 SOL).
const MIN_BUY_LAMPORTS = 12_000_000n; // 0.012 SOL
// Keep a cash buffer so sells and future buys always afford their tx fee.
const CASH_BUFFER_LAMPORTS = 20_000_000n; // 0.02 SOL

// Entry signal. Two tiers: proven curves (>= 20 SOL real) get the base
// gates; emerging curves (8-20 SOL real) must show a much stronger move
// to earn a smaller buy, because most small curves rug.
const ENTRY_MIN_TRADES = 12; // trades we must have seen on the mint
const ENTRY_WINDOW = 8; // trades of lookback for the momentum read
const ENTRY_MIN_RISE_BPS = 500; // +5% over the lookback window (proven)
const ENTRY_MIN_BUY_SHARE_BPS = 6500; // buyers >= 65% of window volume
const ENTRY_NEAR_HIGH_BPS = 9800; // price within 2% of the window high
const ENTRY_MIN_RECENT_RISE_BPS = 100; // still rising: +1% over last 3 trades
const ENTRY_MAX_RISE_FROM_FIRST_BPS = 15000; // skip coins already up 2.5x
const ENTRY_MAX_AGE_SLOTS = 2400; // ~16 min after creation, then too old
const ENTRY_MIN_REAL_SOL = 20_000_000_000n; // proven curve: >= 20 SOL real
const ENTRY_MAX_REAL_SOL = 70_000_000_000n; // <= 70 SOL (completes ~85)
// Emerging tier (8-20 SOL real): stricter gates, smaller size.
const TIER_B_MIN_REAL_SOL = 8_000_000_000n;
const TIER_B_MIN_RISE_BPS = 1500; // +15% over the last 4 trades
const TIER_B_MIN_BUY_SHARE_BPS = 8000; // buyers >= 80% of window volume
const TIER_B_NEAR_HIGH_BPS = 9900; // within 1% of the window high
const TIER_B_MIN_RECENT_RISE_BPS = 300; // +3% over the last 3 trades
const TIER_B_MAX_RISE_FROM_FIRST_BPS = 10000; // skip coins already up 2x
const TIER_B_MAX_AGE_SLOTS = 1800; // ~12 min after creation, then too old
const TIER_B_BUY_TARGET_LAMPORTS = 40_000_000n; // 0.04 SOL
const COOLDOWN_SLOTS = 1500; // ~10 min before re-buying a sold mint
const STALE_SLOTS = 900; // ~6 min without a trade means a dead coin

// Exit rules.
const TAKE_PROFIT_BPS = 2000; // +20%
const STOP_LOSS_BPS = 800; // -8%
const TRAIL_TRIGGER_BPS = 1200; // start trailing once up 12%
const TRAIL_DROP_BPS = 600; // sell after a 6% pullback from the peak
const MAX_HOLD_SLOTS = 1200; // ~8 min, then take whatever is there

// How far past the decision-time price a fill may slip before we refuse it.
// Sells get a wide berth on purpose: a stop-loss that is rejected for
// slippage while a coin rugs is worth far more than the extra slippage.
const BUY_SLIPPAGE_BPS = 600; // 6%
const SELL_SLIPPAGE_BPS = 2000; // 20%

// How many recent trades we remember per mint (bounds memory and keeps the
// signal focused on the freshest action).
const WINDOW_TRADES = 24;
// Forget idle mints we hold nothing in, to bound memory over a long window.
const FORGET_AFTER_SLOTS = 30000;

// Caps from hello, with the competition's published values as fallback.
let maxOpenPositions = 5;
let maxOrdersPerBatch = 16;
let maxOrderBpsOfRealReserve = 100;

// ------------------------------------------------------------------- types

// One trade's worth of signal: post-trade price plus which side paid.
interface TradePoint {
  price: number; // lamports per token, from virtual reserves after the trade
  buySol: number; // SOL spent by buyers in this trade (0 when it is a sell)
  sellSol: number; // SOL taken out by sellers in this trade (0 on a buy)
}

// Everything we track about one mint.
interface MintState {
  mint: string;
  createdSlot: number;
  lastTradeSlot: number;
  trades: number;
  recent: TradePoint[]; // last WINDOW_TRADES trades, oldest first
  firstPrice: number; // price of the first trade we saw (0 until then)
  realSol: bigint; // latest real SOL reserves seen
  complete: boolean;
  lastPrice: number; // latest price seen (events or marks)  lastPriceSlot: number; // slot that price belongs to
}

// What we remember about a position we hold, keyed by mint.
interface HeldInfo {
  entryPrice: number; // average cost, lamports per token (cost / tokens)
  peakPrice: number; // highest price seen since entry
  entrySlot: number; // slot we first saw the position
}

// An order we are about to send, in protocol shape.
interface OrderOut {
  side: "buy" | "sell";
  client_id: string;
  mint: string;
  quote_lamports?: string;
  token_amount?: string;
  max_slippage_bps: number;
}

// ------------------------------------------------------------------- state

// Every mint we have ever seen a CreateEvent for.
const mints = new Map<string, MintState>();
// Positions we currently hold, mirrored from the harness account each batch.
const held = new Map<string, HeldInfo>();
// Mints with an order of ours still waiting to resolve (2-slot latency).
const pendingBuy = new Set<string>();
const pendingSell = new Set<string>();
// Slot before which a mint may not be bought again (after we sold it).
const cooldownUntil = new Map<string, number>();

let cashLamports = 0n;
let curSlot = 0;
let batchesSeen = 0;
let orderCounter = 0;

// ----------------------------------------------------------------- helpers

// Price of one token in SOL from a curve's virtual reserves.
function priceOf(virtualSol: string, virtualTokens: string): number {
  const sol = Number(BigInt(virtualSol));
  const tok = Number(BigInt(virtualTokens));
  if (tok <= 0 || sol < 0) return 0;
  return sol / tok;
}

// Fetch a mint's state, creating it on first sight (a trade arriving ahead
// of its CreateEvent still gets tracked, with slot 0 as its birth).
function mintState(mint: string): MintState {
  let m = mints.get(mint);
  if (m === undefined) {
    m = {
      mint,
      createdSlot: curSlot,
      lastTradeSlot: curSlot,
      trades: 0,
      recent: [],
      firstPrice: 0,
      realSol: 0n,
      complete: false,
      lastPrice: 0,
      lastPriceSlot: curSlot,
    };
    mints.set(mint, m);
  }
  return m;
}

// Record one trade's price and side volume on a mint, keeping only the
// freshest WINDOW_TRADES points.
function recordTrade(m: MintState, price: number, isBuy: boolean, solAmount: string): void {
  const sol = Number(BigInt(solAmount)) / 1e9;
  if (m.trades === 0 && m.firstPrice === 0) m.firstPrice = price;
  m.recent.push({
    price,
    buySol: isBuy ? sol : 0,
    sellSol: isBuy ? 0 : sol,
  });
  if (m.recent.length > WINDOW_TRADES) m.recent.shift();
  m.trades += 1;
  m.lastTradeSlot = curSlot;
  if (curSlot >= m.lastPriceSlot) {
    m.lastPrice = price;
    m.lastPriceSlot = curSlot;
  }
}

// Read the momentum signal over a mint's lookback window. Returns null
// when there is not enough history to judge.
function momentum(m: MintState): {
  riseBps: number;
  buyShareBps: number;
  nearHighBps: number;
  recentRiseBps: number;
  shortRiseBps: number;
  windowTrades: number;
} | null {
  const n = m.recent.length;
  if (n < ENTRY_WINDOW) return null;
  const window = m.recent.slice(n - ENTRY_WINDOW);
  const first = window[0]!.price;
  const last = window[window.length - 1]!.price;
  if (first <= 0 || last <= 0) return null;
  let high = 0;
  let buyVol = 0;
  let totalVol = 0;
  for (const p of window) {
    if (p.price > high) high = p.price;
    buyVol += p.buySol;
    totalVol += p.buySol + p.sellSol;
  }
  if (totalVol <= 0 || high <= 0) return null;
  // Is the move still accelerating right now, not just over the window?
  const threeAgo = m.recent[n - 3]!.price;
  const recentRiseBps = threeAgo > 0 ? Math.round(((last - threeAgo) / threeAgo) * 10000) : 0;
  // And over the last 4 trades: the sharpest acceleration read, for the
  // emerging tier, which must catch the move while it is still forming.
  const fourAgo = m.recent[n - 4]!.price;
  const shortRiseBps = fourAgo > 0 ? Math.round(((last - fourAgo) / fourAgo) * 10000) : 0;
  return {
    riseBps: Math.round(((last - first) / first) * 10000),
    buyShareBps: Math.round((buyVol / totalVol) * 10000),
    nearHighBps: Math.round((last / high) * 10000),
    recentRiseBps,
    shortRiseBps,
    windowTrades: n,
  };
}

// Next unique client id for an order (letters, digits and dashes only,
// unique across the whole run so the harness never sees a duplicate).
function nextClientId(kind: string): string {
  orderCounter += 1;
  return `${kind}-${curSlot}-${orderCounter}`;
}

// Drop mints we no longer care about: no position, nothing pending, and no
// trade for a long while. Runs rarely so it never costs a batch.
function pruneMints(): void {
  for (const [mint, m] of mints) {
    if (held.has(mint) || pendingBuy.has(mint) || pendingSell.has(mint)) continue;
    if (curSlot - m.lastTradeSlot > FORGET_AFTER_SLOTS) mints.delete(mint);
  }
}

// ------------------------------------------------------- batch bookkeeping

// A fill (or rejection, or failure) arrived for one of our orders: the
// mint is no longer pending on that side. A filled sell starts the
// re-buy cooldown for that mint.
function applyFills(fills: any[]): void {
  for (const f of fills) {
    if (typeof f !== "object" || f === null) continue;
    const mint = typeof f.mint === "string" ? f.mint : "";
    if (mint === "") continue;
    if (f.side === "buy") pendingBuy.delete(mint);
    if (f.side === "sell") {
      pendingSell.delete(mint);
      if (f.status === "filled") cooldownUntil.set(mint, curSlot + COOLDOWN_SLOTS);
    }
  }
}

// Reconcile what we hold with the harness account: it is the source of
// truth. New positions get an entry price from cost / tokens; positions
// the harness closed (curve completed, window flattened) drop out, and a
// completed mint is never bought again.
function applyAccount(account: any): void {
  if (typeof account !== "object" || account === null) return;
  if (typeof account.cash_lamports === "string") {
    try {
      cashLamports = BigInt(account.cash_lamports);
    } catch {
      // keep the previous cash figure on a malformed line
    }
  }
  const seen = new Set<string>();
  const positions = Array.isArray(account.positions) ? account.positions : [];
  for (const p of positions) {
    if (typeof p !== "object" || p === null) continue;
    const mint = typeof p.mint === "string" ? p.mint : "";
    if (mint === "") continue;
    seen.add(mint);
    const tokens = Number(BigInt(String(p.token_amount ?? "0")));
    const cost = Number(BigInt(String(p.cost_lamports ?? "0")));
    const entryPrice = tokens > 0 && cost > 0 ? cost / tokens : 0;
    const prev = held.get(mint);
    if (prev === undefined) {
      const now = mintState(mint).lastPrice;
      held.set(mint, {
        entryPrice,
        peakPrice: Math.max(entryPrice, now),
        entrySlot: curSlot,
      });
    } else if (entryPrice > 0) {
      // A second buy averaged the position in: refresh the average cost.
      prev.entryPrice = entryPrice;
      if (prev.peakPrice < entryPrice) prev.peakPrice = entryPrice;
    }
  }
  for (const mint of [...held.keys()]) {
    if (!seen.has(mint)) {
      held.delete(mint);
      pendingSell.delete(mint);
      cooldownUntil.set(mint, curSlot + COOLDOWN_SLOTS);
    }
  }
}

// Fold one batch's events into the per-mint state.
function applyEvents(events: any[]): string[] {
  const touched: string[] = [];
  if (!Array.isArray(events)) return touched;
  for (const e of events) {
    if (typeof e !== "object" || e === null) continue;
    const mint = typeof e.mint === "string" ? e.mint : "";
    if (mint === "") continue;
    if (e.event === "CreateEvent") {
      const m = mintState(mint);
      m.createdSlot = curSlot;
      if (typeof e.virtual_sol_reserves === "string" && typeof e.virtual_token_reserves === "string") {
        const p = priceOf(e.virtual_sol_reserves, e.virtual_token_reserves);
        if (p > 0) {
          m.lastPrice = p;
          m.lastPriceSlot = curSlot;
        }
      }
      touched.push(mint);
    } else if (e.event === "TradeEvent") {
      const m = mintState(mint);
      if (typeof e.virtual_sol_reserves === "string" && typeof e.virtual_token_reserves === "string") {
        const p = priceOf(e.virtual_sol_reserves, e.virtual_token_reserves);
        if (p > 0) recordTrade(m, p, e.is_buy === true, String(e.sol_amount ?? "0"));
      }
      if (typeof e.real_sol_reserves === "string") {
        try {
          m.realSol = BigInt(e.real_sol_reserves);
        } catch {
          // keep the previous reserve figure
        }
      }
      touched.push(mint);
    } else if (e.event === "CompleteEvent") {
      const m = mintState(mint);
      m.complete = true;
      touched.push(mint);
    }
  }
  return touched;
}

// Marks only ever cover positions and pending orders: fold their reserves
// into the price we hold for those mints, when newer than what we have.
function applyMarks(marks: any[]): void {
  if (!Array.isArray(marks)) return;
  for (const mk of marks) {
    if (typeof mk !== "object" || mk === null) continue;
    const mint = typeof mk.mint === "string" ? mk.mint : "";
    if (mint === "") continue;
    const m = mints.get(mint);
    if (m === undefined) continue;
    const slot = typeof mk.slot === "number" ? mk.slot : m.lastPriceSlot;
    if (
      slot >= m.lastPriceSlot &&
      typeof mk.virtual_quote_reserves === "string" &&
      typeof mk.virtual_token_reserves === "string"
    ) {
      const p = priceOf(mk.virtual_quote_reserves, mk.virtual_token_reserves);
      if (p > 0) {
        m.lastPrice = p;
        m.lastPriceSlot = slot;
      }
    }
    if (typeof mk.real_quote_reserves === "string") {
      try {
        m.realSol = BigInt(mk.real_quote_reserves);
      } catch {
        // keep the previous reserve figure
      }
    }
  }
}

// ------------------------------------------------------------- decisions

// Decide sells for every position we hold. A position is sold whole: the
// harness has no partial-close advantage here, and a full exit keeps the
// books (and the 20-mint count) clean.
function decideSells(orders: OrderOut[], account: any): void {
  const positions = Array.isArray(account?.positions) ? account.positions : [];
  for (const p of positions) {
    if (typeof p !== "object" || p === null) continue;
    const mint = typeof p.mint === "string" ? p.mint : "";
    if (mint === "") continue;
    if (pendingSell.has(mint)) continue; // a sell is already on its way
    const m = mints.get(mint);
    const info = held.get(mint);
    if (m === undefined || info === undefined) continue;
    if (m.complete) continue; // the harness closes completed curves itself
    const price = m.lastPrice;
    if (price <= 0 || info.entryPrice <= 0) continue;
    // Track the peak for the trailing exit.
    if (price > info.peakPrice) info.peakPrice = price;
    const pnlBps = Math.round(((price - info.entryPrice) / info.entryPrice) * 10000);
    const peakBps = Math.round(((info.peakPrice - info.entryPrice) / info.entryPrice) * 10000);
    const heldSlots = curSlot - info.entrySlot;
    const stale = curSlot - m.lastTradeSlot > STALE_SLOTS;
    const trailing =
      peakBps >= TRAIL_TRIGGER_BPS &&
      Math.round(((info.peakPrice - price) / info.peakPrice) * 10000) >= TRAIL_DROP_BPS;
    const timeUp = heldSlots >= MAX_HOLD_SLOTS;
    if (pnlBps >= TAKE_PROFIT_BPS || pnlBps <= -STOP_LOSS_BPS || trailing || timeUp || stale) {
      orders.push({
        side: "sell",
        client_id: nextClientId("s"),
        mint,
        token_amount: String(p.token_amount ?? "0"),
        max_slippage_bps: SELL_SLIPPAGE_BPS,
      });
      pendingSell.add(mint);
    }
  }
}

// Decide buys among the mints that traded in this batch. Every gate must
// pass: young enough, enough history, sharp rise, buyers in charge, price
// still near its high, curve big enough to take our size but not about to
// complete, a free position slot, no pending buy, and no cooldown.
function decideBuys(orders: OrderOut[], touched: string[]): void {
  const openSlots = maxOpenPositions - held.size - pendingBuy.size;
  if (openSlots <= 0) return;
  let buys = 0;
  for (const mint of touched) {
    if (buys >= openSlots) break;
    if (orders.length >= maxOrdersPerBatch) break;
    if (held.has(mint) || pendingBuy.has(mint) || pendingSell.has(mint)) continue;
    const m = mints.get(mint);
    if (m === undefined || m.complete) continue;
    if (m.trades < ENTRY_MIN_TRADES) continue;
    if (curSlot - m.lastTradeSlot > STALE_SLOTS) continue;
    const cool = cooldownUntil.get(mint);
    if (cool !== undefined && curSlot < cool) continue;
    if (m.realSol > ENTRY_MAX_REAL_SOL) continue;
    // Pick the tier by curve size, then apply that tier's gates.
    const tierB = m.realSol < ENTRY_MIN_REAL_SOL;
    if (tierB && m.realSol < TIER_B_MIN_REAL_SOL) continue;
    const maxAge = tierB ? TIER_B_MAX_AGE_SLOTS : ENTRY_MAX_AGE_SLOTS;
    if (curSlot - m.createdSlot > maxAge) continue;
    const sig = momentum(m);
    if (sig === null) continue;
    // The proven tier wants a solid move over the window; the emerging tier
    // wants a violent move over the last 4 trades, caught while forming.
    if (tierB) {
      if (sig.shortRiseBps < TIER_B_MIN_RISE_BPS) continue;
    } else if (sig.riseBps < ENTRY_MIN_RISE_BPS) continue;
    if (sig.buyShareBps < (tierB ? TIER_B_MIN_BUY_SHARE_BPS : ENTRY_MIN_BUY_SHARE_BPS)) continue;
    if (sig.nearHighBps < (tierB ? TIER_B_NEAR_HIGH_BPS : ENTRY_NEAR_HIGH_BPS)) continue;
    if (sig.recentRiseBps < (tierB ? TIER_B_MIN_RECENT_RISE_BPS : ENTRY_MIN_RECENT_RISE_BPS)) continue;
    // Never chase a coin whose easy move is already behind it.
    if (m.firstPrice > 0 && m.lastPrice > 0) {
      const fromFirstBps = Math.round(((m.lastPrice - m.firstPrice) / m.firstPrice) * 10000);
      const cap = tierB ? TIER_B_MAX_RISE_FROM_FIRST_BPS : ENTRY_MAX_RISE_FROM_FIRST_BPS;
      if (fromFirstBps > cap) continue;
    }
    // Size: target size, but never over 0.9% of real reserves (harness cap
    // is 1%) and never over what cash affords after fees and buffer.
    let size = tierB ? TIER_B_BUY_TARGET_LAMPORTS : BUY_TARGET_LAMPORTS;
    const reserveCap = (m.realSol * 90n) / 10000n;
    if (size > reserveCap) size = reserveCap;
    if (size < MIN_BUY_LAMPORTS) continue;
    if (size + txFeeLamports + CASH_BUFFER_LAMPORTS > cashLamports) continue;
    orders.push({
      side: "buy",
      client_id: nextClientId("b"),
      mint,
      quote_lamports: size.toString(),
      max_slippage_bps: BUY_SLIPPAGE_BPS,
    });
    pendingBuy.add(mint);
    buys += 1;
  }
}

// One batch in, one reply out.
function handleBatch(batch: any): void {
  curSlot = typeof batch.slot === "number" ? batch.slot : curSlot;
  batchesSeen += 1;
  applyFills(Array.isArray(batch.fills) ? batch.fills : []);
  applyAccount(batch.account);
  const touched = applyEvents(Array.isArray(batch.events) ? batch.events : []);
  applyMarks(Array.isArray(batch.marks) ? batch.marks : []);
  const orders: OrderOut[] = [];
  decideSells(orders, batch.account);
  decideBuys(orders, touched);
  if (batchesSeen % 1000 === 0) pruneMints();
  const reply = { type: "reply", seq: batch.seq, orders };
  process.stdout.write(JSON.stringify(reply) + "\n");
}

// The hello line carries the caps and fees the run grades under; adopt
// them, falling back to the competition's published values when absent.
function handleHello(hello: any): void {
  if (typeof hello !== "object" || hello === null) return;
  if (typeof hello.capital?.lamports === "string") {
    try {
      cashLamports = BigInt(hello.capital.lamports);
    } catch {
      // keep the 0 default; the first batch's account corrects it
    }
  }
  const caps = hello.caps;
  if (typeof caps === "object" && caps !== null) {
    if (typeof caps.max_open_positions === "number") maxOpenPositions = caps.max_open_positions;
    if (typeof caps.max_orders_per_batch === "number") maxOrdersPerBatch = caps.max_orders_per_batch;
    if (typeof caps.max_order_bps_of_real_reserve === "number") {
      maxOrderBpsOfRealReserve = caps.max_order_bps_of_real_reserve;
    }
  }
  const fees = hello.fees;
  if (typeof fees === "object" && fees !== null) {
    try {
      const base = BigInt(String(fees.base_fee_lamports ?? "5000"));
      const prio = BigInt(String(fees.priority_fee_lamports ?? "100000"));
      txFeeLamports = base + prio;
    } catch {
      // keep the 105,000 default
    }
  }
  // The reserve cap is expressed in bps; keep the 0.9% sizing rule inside
  // it even if a run ever loosened the cap.
  void maxOrderBpsOfRealReserve;
}

// ------------------------------------------------------------------ main

// Read NDJSON off stdin, one message per line. Every batch gets exactly
// one reply; `done` ends the run cleanly. Nothing but replies ever goes
// to stdout — a stray log line there would corrupt the protocol stream.
function main(): void {
  const lines = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
  lines.on("line", (line: string) => {
    if (line.trim() === "") return;
    let msg: any;
    try {
      msg = JSON.parse(line);
    } catch {
      process.stderr.write("sharpest-sprint: skipping an unparsable input line\n");
      return;
    }
    try {
      if (msg.type === "hello") {
        handleHello(msg);
      } else if (msg.type === "batch") {
        handleBatch(msg);
      } else if (msg.type === "done") {
        process.exit(0);
      }
      // Unknown message types are ignored: the bot only ever answers batches.
    } catch (err) {
      // Never crash mid-run: answer the batch empty and keep trading.
      process.stderr.write(`sharpest-sprint: batch error: ${String(err)}\n`);
      if (msg.type === "batch") {
        process.stdout.write(JSON.stringify({ type: "reply", seq: msg.seq, orders: [] }) + "\n");
      }
    }
  });
  lines.on("close", () => process.exit(0));
}

main();
