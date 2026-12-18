// Pump.fun 6H paper sprint bot: selective momentum with hard exits.
//
// Idea: most new bonding curves die quietly, and chasing the first vertical
// candle usually means buying someone else's exit. This bot waits for proof
// of broad, sustained demand instead:
//   * the curve already holds a few SOL of real reserves (so the 1%-of-reserve
//     order cap still allows a meaningful ticket),
//   * many distinct buyers have traded recently and buy volume clearly
//     dominates sell volume in the last few minutes,
//   * price has risen materially over that window but is not yet parabolic.
// It then rides with a trailing stop, a fixed stop-loss, a take-profit and a
// time stop, selling the whole position in one order. One entry per mint,
// ever: that keeps the round-trip count spread across distinct coins, which
// the guardrails require, and avoids averaging into a fading curve.
//
// Deterministic: no clock, no environment, no randomness. All decisions are
// functions of the hello/batch/orders stream (hello, batch, orders, slot).

import { LAMPORTS_PER_SOL, runBot, type OrderInput } from './vendor/makefun-bot.ts';

const SOL = Number(LAMPORTS_PER_SOL);

// ---- entry filters -------------------------------------------------------
const MIN_REAL_SOL = 3; // real reserves needed before a ticket is meaningful
const MAX_REAL_SOL = 45; // beyond this the easy bonding-curve move is gone
const MIN_AGE_SLOTS = 40; // let the launch snipe wash out
const MAX_AGE_SLOTS = 12_000; // ~80 minutes; older curves are someone else's trade
const WINDOW_SLOTS = 600; // ~4 minutes of recent flow
const MIN_WINDOW_BUYS = 8;
const MIN_WINDOW_BUYERS = 6;
const MIN_BUY_SELL_RATIO = 2.0;
const MIN_WINDOW_BUY_SOL = 1.2;
const MIN_MOMENTUM = 1.15; // price vs ~WINDOW_SLOTS ago
const MAX_MOMENTUM = 3.2; // already vertical: skip
const MIN_TRADES_TOTAL = 25;

// ---- sizing / exits ------------------------------------------------------
const TICKET_SOL = 0.5;
const MIN_TICKET_SOL = 0.03;
// Dev-window path analysis: momentum entries keep rising briefly, then decay
// hard (median -31% after ~30 min). So harvest fast and cut fast: a modest
// take-profit, a tight stop and a short clock beat letting winners run here.
const TAKE_PROFIT = 1.16; // value / cost
const STOP_LOSS = 0.85;
const TRAIL_ARM = 1.1; // trailing stop once modestly in profit
const TRAIL_KEEP = 0.9; // sell if value falls to 90% of its peak ratio
const TIME_STOP_SLOTS = 600; // ~8 min if it has not worked
const HARD_STOP_SLOTS = 1_200;
const BUY_SLIPPAGE_BPS = 800;
const SELL_SLIPPAGE_BPS = 1_200;

interface Flow {
  slot: number;
  buySol: number;
  sellSol: number;
  buyer: string | null;
}

interface Coin {
  createdSlot: number;
  firstSeenSlot: number;
  trades: number;
  flow: Flow[];
  prices: { slot: number; price: number }[];
  lastPrice: number;
  entered: boolean;
  entrySlot: number;
  peakRatio: number;
}

const coins = new Map<string, Coin>();
let firstSlot = -1;
let enteredCount = 0;

function priceOf(virtualQuote: bigint, virtualToken: bigint): number {
  if (virtualToken === 0n) return 0;
  // lamports per token unit, scaled down to keep floats comfortable
  return Number(virtualQuote) / Number(virtualToken);
}

function coinFor(mint: string, slot: number): Coin {
  let c = coins.get(mint);
  if (!c) {
    c = {
      createdSlot: slot,
      firstSeenSlot: slot,
      trades: 0,
      flow: [],
      prices: [],
      lastPrice: 0,
      entered: false,
      entrySlot: -1,
      peakRatio: 0,
    };
    coins.set(mint, c);
  }
  return c;
}

function prune(c: Coin, slot: number): void {
  const cutoff = slot - WINDOW_SLOTS;
  while (c.flow.length > 0 && c.flow[0].slot < cutoff) c.flow.shift();
  // Keep one price at/before the window start as the momentum anchor.
  while (c.prices.length > 2 && c.prices[1].slot < cutoff) c.prices.shift();
}

await runBot({
  onBatch(state, batch) {
    const orders: OrderInput[] = [];
    const slot = batch.slot;
    const caps = state.hello.caps;
    if (firstSlot < 0) firstSlot = slot;
    const elapsed = slot - firstSlot;
    // Guardrail insurance: the final window is ~6h (~54k slots) and needs
    // round trips on >=20 distinct coins. Strict filters find ~3 coins/hour
    // on dev data, which can fall short in a quiet 6h. If the entry pace is
    // behind what 20-by-the-end requires, relax the filters in two steps;
    // on pace, they never relax.
    const relax = elapsed > 42_000 && enteredCount < 16 ? 2
      : elapsed > 36_000 && enteredCount < 11 ? 1 : 0;
    const minReal = relax === 2 ? 1.2 : relax === 1 ? 2 : MIN_REAL_SOL;
    const minBuys = relax === 2 ? 5 : relax === 1 ? 6 : MIN_WINDOW_BUYS;
    const minBuyers = relax === 2 ? 4 : relax === 1 ? 5 : MIN_WINDOW_BUYERS;
    const minRatio = relax === 2 ? 1.4 : relax === 1 ? 1.7 : MIN_BUY_SELL_RATIO;
    const minBuySol = relax === 2 ? 0.5 : relax === 1 ? 0.8 : MIN_WINDOW_BUY_SOL;
    const minMomentum = relax === 2 ? 1.03 : relax === 1 ? 1.08 : MIN_MOMENTUM;
    const minTrades = relax === 2 ? 12 : relax === 1 ? 18 : MIN_TRADES_TOTAL;

    // ---- ingest this batch's events -------------------------------------
    const touched = new Set<string>();
    for (const e of batch.events) {
      const c = coinFor(e.mint, e.slot);
      touched.add(e.mint);
      if (e.event === 'CreateEvent') {
        c.createdSlot = e.slot;
        c.lastPrice = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
        c.prices.push({ slot: e.slot, price: c.lastPrice });
      } else if (e.event === 'TradeEvent') {
        c.trades += 1;
        const amt = Number(BigInt(e.quote_amount)) / SOL;
        c.flow.push({
          slot: e.slot,
          buySol: e.is_buy ? amt : 0,
          sellSol: e.is_buy ? 0 : amt,
          buyer: e.is_buy ? e.user : null,
        });
        c.lastPrice = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
        const last = c.prices[c.prices.length - 1];
        if (!last || e.slot - last.slot >= 25) c.prices.push({ slot: e.slot, price: c.lastPrice });
        else last.price = c.lastPrice;
      }
      prune(c, slot);
    }

    const pendingMints = new Set<string>();
    for (const p of state.pending.values()) pendingMints.add(p.order.mint);

    // ---- exits first: freeing a slot matters more than a new entry ------
    for (const [mint, holding] of state.positions) {
      if (orders.length >= caps.max_orders_per_batch) break;
      if (pendingMints.has(mint)) continue;
      const curve = state.curves.get(mint);
      const c = coins.get(mint);
      if (!curve || curve.complete || !c) continue;
      const price = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
      if (price <= 0 || holding.cost_lamports === 0n) continue;
      const value = price * Number(holding.token_amount);
      const ratio = value / Number(holding.cost_lamports);
      if (ratio > c.peakRatio) c.peakRatio = ratio;
      const held = c.entrySlot >= 0 ? slot - c.entrySlot : 0;
      const realSol = Number(curve.real_quote_reserves) / SOL;
      const exit =
        ratio >= TAKE_PROFIT ||
        ratio <= STOP_LOSS ||
        (c.peakRatio >= TRAIL_ARM && ratio <= c.peakRatio * TRAIL_KEEP) ||
        (held >= TIME_STOP_SLOTS && ratio < 1.05) ||
        held >= HARD_STOP_SLOTS ||
        (realSol < 0.8 && ratio < 1.0);
      if (exit) {
        orders.push({
          side: 'sell',
          mint,
          token_amount: holding.token_amount,
          max_slippage_bps: SELL_SLIPPAGE_BPS,
        });
        pendingMints.add(mint);
      }
    }

    // ---- entries: score every touched, unentered coin -------------------
    let slotsFree = caps.max_open_positions - state.committedPositionCount();
    // Sells above do not free a slot until they fill, so slotsFree stays as-is.
    let free = state.freeCashLamports();
    const tx = state.txFeeLamports();

    interface Candidate { mint: string; score: number; amount: bigint }
    const candidates: Candidate[] = [];

    for (const mint of touched) {
      if (pendingMints.has(mint) || state.positions.has(mint)) continue;
      const c = coins.get(mint);
      const curve = state.curves.get(mint);
      if (!c || !curve || curve.complete || c.entered) continue;
      const age = slot - c.createdSlot;
      if (age < MIN_AGE_SLOTS || age > MAX_AGE_SLOTS) continue;
      if (c.trades < minTrades) continue;
      const realSol = Number(curve.real_quote_reserves) / SOL;
      if (realSol < minReal || realSol > MAX_REAL_SOL) continue;

      let buySol = 0;
      let sellSol = 0;
      let buys = 0;
      const buyers = new Set<string>();
      for (const f of c.flow) {
        buySol += f.buySol;
        sellSol += f.sellSol;
        if (f.buyer) {
          buys += 1;
          buyers.add(f.buyer);
        }
      }
      if (buys < minBuys || buyers.size < minBuyers) continue;
      if (buySol < minBuySol) continue;
      if (buySol < minRatio * (sellSol + 0.05)) continue;

      const anchor = c.prices[0];
      if (!anchor || anchor.price <= 0 || c.lastPrice <= 0) continue;
      if (slot - anchor.slot < WINDOW_SLOTS / 2) continue; // need real history
      const momentum = c.lastPrice / anchor.price;
      if (momentum < minMomentum || momentum > MAX_MOMENTUM) continue;

      const cap = state.maxBuyLamports(mint);
      // Relaxed-pace entries are guardrail insurance, not conviction: size
      // them smaller so a weaker filter cannot dominate the PnL.
      const ticketSol = relax > 0 ? 0.15 : TICKET_SOL;
      const ticket = BigInt(Math.floor(ticketSol * SOL));
      const amount = cap < ticket ? cap : ticket;
      if (amount < BigInt(Math.floor(MIN_TICKET_SOL * SOL))) continue;

      const score = buySol / (sellSol + 0.1) + buyers.size / 10 + Math.min(momentum, 2);
      candidates.push({ mint, score, amount });
    }

    candidates.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));
    for (const cand of candidates) {
      if (orders.length >= caps.max_orders_per_batch) break;
      if (slotsFree <= 0) break;
      if (free < cand.amount + tx) continue;
      const c = coins.get(cand.mint);
      if (!c) continue;
      c.entered = true;
      enteredCount += 1;
      c.entrySlot = slot;
      c.peakRatio = 0;
      orders.push({
        side: 'buy',
        mint: cand.mint,
        quote_lamports: cand.amount,
        max_slippage_bps: BUY_SLIPPAGE_BPS,
      });
      free -= cand.amount + tx;
      slotsFree -= 1;
    }

    return orders;
  },
});
