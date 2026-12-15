// pumpsprint14: conservative momentum paper-trading bot for the pumpfun-replay/v2 harness.
//
// Idea, in one paragraph: most fresh pump.fun coins die, and round-trip fees
// (about 1.25% of curve fees each way plus a fixed transaction fee) mean a
// trade needs a real move just to break even. So this bot only buys coins
// that already have meaningful real SOL reserves (liquidity, and room under
// the harness size cap of 1% of real reserves), show strong net buy flow
// from several distinct buyers over the last minute or so, and have risen
// moderately without going parabolic or rolling over from their recent
// peak. Positions are small (well under 1% of the 10 SOL capital each),
// at most five at once, one entry per coin ever, and every position has a
// take-profit, a tight stop-loss, a trailing stop once in profit, and a
// time stop. A session loss cap stops new normal entries after a bad run,
// and stake shrinks after consecutive losses. Because the guardrail needs
// round trips on at least 20 distinct coins, a pace check loosens the
// entry bar in steps late in the window (at minimum size) if too few
// distinct coins have been traded; quality still comes first early on.
//
// Determinism: decisions use only the event stream (slots, reserves, trade
// flow). No clock, no environment, no randomness. Candidate ties break on
// the mint string, so two runs on the same data emit identical orders.
// stdout is the protocol channel (owned by the vendored shim); this file
// writes nothing anywhere else.

import {
  LAMPORTS_PER_SOL,
  runBot,
  type Batch,
  type BotState,
  type OrderInput,
} from './vendor/makefun-bot.ts';

// ---------------------------------------------------------------- parameters

const P = {
  // Window shape: a 6 hour replay at roughly 400 ms per slot. Only used for
  // pacing (distinct-coin fallback, late-entry cut-off), never for pricing.
  windowSlots: 54_000,
  noNewEntryAfterFrac: 0.94,
  flattenAfterFrac: 0.985,

  // Flow / price lookbacks, in slots.
  flowWindow: 175, // ~70 s of buy/sell flow
  priceLookback: 375, // ~2.5 min price change
  sampleEvery: 8, // keep at most one price sample per this many slots
  sampleKeep: 1_800, // drop price samples older than this

  // Normal entry bar.
  minRealReserveSol: 6, // liquidity floor; also lifts the 1% size cap
  maxRealReserveSol: 82, // stay clear of near-complete curves
  minTradesSeen: 18,
  minNetBuySol: 0.9, // net buy flow inside flowWindow
  minBuySellRatio: 2.0,
  minBuyCount: 6,
  minUniqueBuyers: 4,
  minPriceChange: 0.03, // risen at least 3% over priceLookback
  maxPriceChange: 0.45, // but not already parabolic
  maxOffPeak: 0.05, // and still within 5% of the recent peak price
  maxRecentSellSol: 0.35, // no heavy selling in the last ~10 s
  recentSellWindow: 25,

  // Sizing.
  stakeSol: 0.08,
  minStakeSol: 0.03, // comfortably above the 0.01 SOL round-trip guardrail
  buySlippageBps: 700,
  sellSlippageBps: 1_200,

  // Exits, on estimated net sell value versus cost (fees included).
  takeProfit: 0.14,
  stopLoss: -0.08,
  trailArm: 0.08, // trailing stop arms once peak PnL reaches +8%
  trailGiveBack: 0.055, // exit if PnL falls this far below its peak
  softTimeStopSlots: 2_250, // ~15 min: leave if not meaningfully in profit
  softTimeStopPnl: 0.03,
  hardTimeStopSlots: 4_500, // ~30 min: always leave, recycle the slot
  decaySlots: 750, // ~5 min in and still down: momentum thesis failed
  decayPnl: -0.02,

  // Session risk.
  lossCapSol: -0.35, // stop normal entries below this realised PnL
  lossStreakShrinkAt: 3,
  lossStreakShrinkMoreAt: 5,

  // Distinct-coin pace fallback. Target comfortably above the 20 guardrail.
  distinctTarget: 26,
  maxBuyAttemptsPerMint: 2,
  retryCooldownSlots: 125,
};

const SOL = Number(LAMPORTS_PER_SOL);

// ---------------------------------------------------------------- per-mint state

interface FlowItem {
  slot: number;
  sol: number; // signed: buys positive, sells negative
  buyer: string | null; // set for buys, for the unique-buyer count
}

interface MintStats {
  firstSlot: number;
  lastTradeSlot: number;
  trades: number;
  price: number; // virtual quote reserves / virtual token reserves
  peakPrice: number; // peak inside sampleKeep, maintained loosely
  samples: { slot: number; price: number }[];
  lastSampleSlot: number;
  flow: FlowItem[];
  flowHead: number; // index of the oldest live flow item
  buySol: number;
  sellSol: number;
  buyCount: number;
  buyers: Map<string, number>;
  recentSells: { slot: number; sol: number }[];
  recentSellSol: number;
}

interface OpenTrade {
  entrySlot: number;
  peakPnl: number;
  sellPending: boolean;
}

const stats = new Map<string, MintStats>();
const openTrades = new Map<string, OpenTrade>();
const tradedMints = new Set<string>(); // filled buys: the distinct-coin count
const buyAttempts = new Map<string, number>();
const cooldownUntil = new Map<string, number>();
const pendingBuyMints = new Set<string>();

let firstSlot: number | null = null;
let firstTimestamp: number | null = null;
let lastTimestamp: number | null = null;
let realisedPnlSol = 0;
let lossStreak = 0;
let batchesSeen = 0;

// ---------------------------------------------------------------- helpers

function priceOf(virtualQuote: bigint, virtualToken: bigint): number {
  if (virtualToken <= 0n || virtualQuote <= 0n) return 0;
  return Number(virtualQuote) / Number(virtualToken);
}

/**
 * Estimated SOL received for selling `tokens` into the curve now, after the
 * roughly 1.25% curve fee. Constant-product: the quote side gives up
 * vq * t / (vt + t). This is the number exits are judged on, so a position
 * only counts as in profit once it could actually leave in profit.
 */
function estimatedSellSol(state: BotState, mint: string, tokens: bigint): number {
  const curve = state.curves.get(mint);
  if (curve === undefined || tokens <= 0n) return 0;
  const vt = Number(curve.virtual_token_reserves);
  const vq = Number(curve.virtual_quote_reserves);
  if (vt <= 0 || vq <= 0) return 0;
  const gross = (vq * Number(tokens)) / (vt + Number(tokens));
  return (gross * 0.9875) / SOL;
}

function statsFor(mint: string, slot: number): MintStats {
  let s = stats.get(mint);
  if (s === undefined) {
    s = {
      firstSlot: slot,
      lastTradeSlot: slot,
      trades: 0,
      price: 0,
      peakPrice: 0,
      samples: [],
      lastSampleSlot: -1_000_000,
      flow: [],
      flowHead: 0,
      buySol: 0,
      sellSol: 0,
      buyCount: 0,
      buyers: new Map<string, number>(),
      recentSells: [],
      recentSellSol: 0,
    };
    stats.set(mint, s);
  }
  return s;
}

function pruneFlow(s: MintStats, slot: number): void {
  const cutoff = slot - P.flowWindow;
  while (s.flowHead < s.flow.length && s.flow[s.flowHead].slot <= cutoff) {
    const item = s.flow[s.flowHead];
    s.flowHead += 1;
    if (item.sol >= 0) {
      s.buySol -= item.sol;
      s.buyCount -= 1;
      if (item.buyer !== null) {
        const n = (s.buyers.get(item.buyer) ?? 1) - 1;
        if (n <= 0) s.buyers.delete(item.buyer);
        else s.buyers.set(item.buyer, n);
      }
    } else {
      s.sellSol += item.sol; // item.sol is negative
    }
  }
  // Compact occasionally so a hot coin's array does not grow without bound.
  if (s.flowHead > 512 && s.flowHead * 2 >= s.flow.length) {
    s.flow = s.flow.slice(s.flowHead);
    s.flowHead = 0;
  }
  const sellCutoff = slot - P.recentSellWindow;
  while (s.recentSells.length > 0 && s.recentSells[0].slot <= sellCutoff) {
    s.recentSellSol -= s.recentSells[0].sol;
    s.recentSells.shift();
  }
  while (s.samples.length > 0 && s.samples[0].slot < slot - P.sampleKeep) {
    s.samples.shift();
  }
}

/** Price change versus the sample nearest to `lookback` slots ago. */
function priceChange(s: MintStats, slot: number, lookback: number): number | null {
  const target = slot - lookback;
  let base: number | null = null;
  for (const sample of s.samples) {
    if (sample.slot <= target) base = sample.price;
    else break;
  }
  if (base === null || base <= 0 || s.price <= 0) return null;
  return s.price / base - 1;
}

function observeBatch(state: BotState, batch: Batch): void {
  for (const e of batch.events) {
    const ts = Number(BigInt(e.timestamp));
    if (ts > 0) {
      if (firstTimestamp === null) firstTimestamp = ts;
      if (lastTimestamp === null || ts > lastTimestamp) lastTimestamp = ts;
    }
    if (e.event === 'CreateEvent') {
      const s = statsFor(e.mint, e.slot);
      s.price = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
      if (s.price > 0) {
        s.samples.push({ slot: e.slot, price: s.price });
        s.lastSampleSlot = e.slot;
        s.peakPrice = s.price;
      }
    } else if (e.event === 'TradeEvent') {
      const s = statsFor(e.mint, e.slot);
      s.lastTradeSlot = e.slot;
      s.trades += 1;
      s.price = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
      if (s.price > s.peakPrice) s.peakPrice = s.price;
      if (e.slot - s.lastSampleSlot >= P.sampleEvery && s.price > 0) {
        s.samples.push({ slot: e.slot, price: s.price });
        s.lastSampleSlot = e.slot;
      }
      const sol = Number(BigInt(e.quote_amount)) / SOL;
      pruneFlow(s, e.slot);
      if (e.is_buy) {
        s.flow.push({ slot: e.slot, sol, buyer: e.user });
        s.buySol += sol;
        s.buyCount += 1;
        s.buyers.set(e.user, (s.buyers.get(e.user) ?? 0) + 1);
      } else {
        s.flow.push({ slot: e.slot, sol: -sol, buyer: null });
        s.sellSol += sol;
        s.recentSells.push({ slot: e.slot, sol });
        s.recentSellSol += sol;
      }
    }
  }
  // Fills: book-keep realised PnL, distinct coins and pending flags. The
  // shim has already folded the account itself into `state`.
  for (const f of batch.fills) {
    if (f.side === 'buy') {
      pendingBuyMints.delete(f.mint);
      if (f.status === 'filled') {
        tradedMints.add(f.mint);
        if (!openTrades.has(f.mint)) {
          openTrades.set(f.mint, { entrySlot: f.slot, peakPnl: 0, sellPending: false });
        }
      } else {
        // Rejected costs nothing, a failed transaction costs its fee; either
        // way wait before any retry so a hot coin cannot drain fees.
        cooldownUntil.set(f.mint, batch.slot + P.retryCooldownSlots);
      }
    } else {
      const trade = openTrades.get(f.mint);
      if (trade !== undefined) trade.sellPending = false;
      if (f.status === 'filled') {
        const proceeds = Number(BigInt(f.quote_lamports)) / SOL;
        const holding = state.positions.get(f.mint);
        const stillHeldCost = holding === undefined ? 0 : Number(holding.cost_lamports) / SOL;
        // Cost basis of what was sold is unknowable exactly after the fill;
        // for a full exit (the only kind this bot sends) stillHeldCost is 0
        // and the entry cost was recorded through the buy fill below.
        const entryCost = entryCostSol.get(f.mint) ?? proceeds;
        const soldCost = Math.max(0, entryCost - stillHeldCost);
        const pnl = proceeds - soldCost;
        realisedPnlSol += pnl;
        if (pnl < 0) lossStreak += 1;
        else lossStreak = 0;
        if (holding === undefined) {
          openTrades.delete(f.mint);
          entryCostSol.delete(f.mint);
        }
      }
    }
  }
  for (const f of batch.fills) {
    if (f.side === 'buy' && f.status === 'filled') {
      entryCostSol.set(f.mint, Number(BigInt(f.quote_lamports)) / SOL);
    }
  }
}

const entryCostSol = new Map<string, number>();

/** Drop stats for coins that went quiet long ago and are not held. */
function pruneStats(slot: number): void {
  for (const [mint, s] of stats) {
    if (slot - s.lastTradeSlot > 9_000 && !openTrades.has(mint)) stats.delete(mint);
  }
}

// ---------------------------------------------------------------- exits

function exitOrders(state: BotState, batch: Batch, flattenAll: boolean): OrderInput[] {
  const orders: OrderInput[] = [];
  const mints = [...state.positions.keys()].sort();
  for (const mint of mints) {
    const holding = state.positions.get(mint);
    if (holding === undefined) continue;
    const trade = openTrades.get(mint) ?? {
      entrySlot: batch.slot,
      peakPnl: 0,
      sellPending: false,
    };
    openTrades.set(mint, trade);
    if (trade.sellPending) continue;
    const curve = state.curves.get(mint);
    if (curve !== undefined && curve.complete) continue; // harness closes it
    const cost = Number(holding.cost_lamports) / SOL;
    const value = estimatedSellSol(state, mint, holding.token_amount);
    const pnl = cost > 0 ? value / cost - 1 : 0;
    if (pnl > trade.peakPnl) trade.peakPnl = pnl;
    const heldSlots = batch.slot - trade.entrySlot;
    const shouldExit =
      flattenAll ||
      pnl >= P.takeProfit ||
      pnl <= P.stopLoss ||
      (trade.peakPnl >= P.trailArm && pnl <= trade.peakPnl - P.trailGiveBack) ||
      (heldSlots >= P.decaySlots && pnl <= P.decayPnl) ||
      (heldSlots >= P.softTimeStopSlots && pnl < P.softTimeStopPnl) ||
      heldSlots >= P.hardTimeStopSlots;
    if (!shouldExit) continue;
    trade.sellPending = true;
    orders.push({
      side: 'sell',
      mint,
      token_amount: holding.token_amount,
      max_slippage_bps: P.sellSlippageBps,
    });
  }
  return orders;
}

// ---------------------------------------------------------------- entries

interface Candidate {
  mint: string;
  score: number;
  stakeSol: number;
}

/**
 * How far behind the distinct-coin pace we are: 0 = on pace (normal bar),
 * 1..3 = progressively looser fallback bars at minimum size. The pace line
 * aims for distinctTarget coins by 85% of the window, leaving room for the
 * last round trips to close.
 */
function fallbackLevel(elapsedFrac: number): number {
  const expected = P.distinctTarget * Math.min(1, elapsedFrac / 0.85);
  const behind = expected - tradedMints.size - pendingBuyMints.size;
  if (elapsedFrac < 0.35 || behind <= 1) return 0;
  if (behind <= 5) return 1;
  if (behind <= 10) return 2;
  return 3;
}

function entryCandidates(
  state: BotState,
  batch: Batch,
  level: number,
  normalAllowed: boolean,
): Candidate[] {
  // Bars per fallback level. Level 0 is the real strategy; levels 1-3 trade
  // selectivity for distinct-coin count, at shrinking size, only when the
  // pace check says the guardrail is at risk.
  const bars = [
    {
      minReserve: P.minRealReserveSol,
      minNetBuy: P.minNetBuySol,
      minRatio: P.minBuySellRatio,
      minBuys: P.minBuyCount,
      minBuyers: P.minUniqueBuyers,
      minChange: P.minPriceChange,
      maxChange: P.maxPriceChange,
      stake: P.stakeSol,
    },
    { minReserve: 3.5, minNetBuy: 0.35, minRatio: 1.4, minBuys: 4, minBuyers: 3, minChange: 0.0, maxChange: 0.6, stake: 0.02 },
    { minReserve: 2.2, minNetBuy: 0.05, minRatio: 1.05, minBuys: 3, minBuyers: 2, minChange: -0.04, maxChange: 0.8, stake: 0.015 },
    { minReserve: 1.1, minNetBuy: -0.5, minRatio: 0.5, minBuys: 2, minBuyers: 1, minChange: -0.2, maxChange: 2.0, stake: 0.012 },
  ];
  const bar = bars[level];
  if (level === 0 && !normalAllowed) return [];

  let stakeScale = 1;
  if (lossStreak >= P.lossStreakShrinkMoreAt) stakeScale = 0.4;
  else if (lossStreak >= P.lossStreakShrinkAt) stakeScale = 0.6;

  const seenThisBatch = new Set<string>();
  const candidates: Candidate[] = [];
  for (const e of batch.events) {
    if (e.event !== 'TradeEvent' || seenThisBatch.has(e.mint)) continue;
    seenThisBatch.add(e.mint);
    const mint = e.mint;
    if (tradedMints.has(mint) || pendingBuyMints.has(mint)) continue;
    if (state.positions.has(mint) || openTrades.has(mint)) continue;
    if ((buyAttempts.get(mint) ?? 0) >= P.maxBuyAttemptsPerMint) continue;
    if ((cooldownUntil.get(mint) ?? 0) > batch.slot) continue;
    const curve = state.curves.get(mint);
    const s = stats.get(mint);
    if (curve === undefined || s === undefined || curve.complete) continue;
    const reserveSol = Number(curve.real_quote_reserves) / SOL;
    if (reserveSol < bar.minReserve || reserveSol > P.maxRealReserveSol) continue;
    if (level === 0 && s.trades < P.minTradesSeen) continue;
    pruneFlow(s, batch.slot);
    const netBuy = s.buySol - s.sellSol;
    if (netBuy < bar.minNetBuy) continue;
    if (s.buyCount < bar.minBuys || s.buyers.size < bar.minBuyers) continue;
    if (s.buySol < bar.minRatio * Math.max(s.sellSol, 0.01)) continue;
    if (level === 0 && s.recentSellSol > P.maxRecentSellSol) continue;
    const change = priceChange(s, batch.slot, P.priceLookback);
    if (change === null && level < 2) continue;
    if (change !== null && (change < bar.minChange || change > bar.maxChange)) continue;
    if (level === 0 && s.peakPrice > 0 && s.price < s.peakPrice * (1 - P.maxOffPeak)) continue;
    const capSol = Number(state.maxBuyLamports(mint)) / SOL;
    let stake = Math.min(bar.stake * stakeScale, capSol);
    if (level === 0) stake = Math.max(stake, 0); // sizing below enforces the floor
    const floor = level >= 2 ? 0.012 : level === 1 ? 0.02 : P.minStakeSol;
    if (stake < floor) {
      // The size cap is the binding constraint; only take the trade if the
      // cap itself still clears the floor (guardrail needs >= 0.01 SOL).
      if (capSol >= floor) stake = Math.min(capSol, Math.max(floor, bar.stake * stakeScale));
      else continue;
    }
    // Score: net flow strength dominates, price confirmation breaks ties.
    const score = netBuy + 2 * Math.max(0, change ?? 0) + 0.05 * s.buyers.size;
    candidates.push({ mint, score, stakeSol: stake });
  }
  candidates.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));
  return candidates;
}

// ---------------------------------------------------------------- main loop

await runBot({
  onBatch(state, batch) {
    if (firstSlot === null) firstSlot = batch.slot;
    batchesSeen += 1;
    observeBatch(state, batch);
    if (batchesSeen % 2_000 === 0) pruneStats(batch.slot);

    const elapsed = batch.slot - firstSlot;
    // Pace by whichever clock runs faster: slots (nominal 400 ms) or the
    // events' own timestamps over the 6 hour window. They agree on a full
    // window; taking the max keeps the distinct-coin fallback honest if a
    // window's slot span and wall span disagree.
    const slotFrac = elapsed / P.windowSlots;
    const timeFrac =
      firstTimestamp !== null && lastTimestamp !== null
        ? (lastTimestamp - firstTimestamp) / (6 * 3_600)
        : 0;
    const elapsedFrac = Math.min(1, Math.max(0, slotFrac, timeFrac));
    const flattenAll = elapsedFrac >= P.flattenAfterFrac;

    const orders: OrderInput[] = exitOrders(state, batch, flattenAll);
    const maxOrders = state.hello.caps.max_orders_per_batch;
    if (flattenAll || elapsedFrac >= P.noNewEntryAfterFrac) return orders.slice(0, maxOrders);

    const level = fallbackLevel(elapsedFrac);
    const normalAllowed = realisedPnlSol > P.lossCapSol;
    const candidates = entryCandidates(state, batch, level, normalAllowed);

    let freeSlots = state.hello.caps.max_open_positions - state.committedPositionCount();
    let freeCash = Number(state.freeCashLamports()) / SOL;
    const txSol = Number(state.txFeeLamports()) / SOL;
    for (const c of candidates) {
      if (orders.length >= maxOrders || freeSlots <= 0) break;
      if (freeCash < c.stakeSol + txSol) continue;
      orders.push({
        side: 'buy',
        mint: c.mint,
        quote_lamports: BigInt(Math.round(c.stakeSol * SOL)),
        max_slippage_bps: P.buySlippageBps,
      });
      buyAttempts.set(c.mint, (buyAttempts.get(c.mint) ?? 0) + 1);
      pendingBuyMints.add(c.mint);
      freeSlots -= 1;
      freeCash -= c.stakeSol + txSol;
    }
    return orders;
  },
});
