// Tidepool Sniper: deterministic paper-trading bot for pumpfun-replay/v2.
//
// Two sleeves, both sized by the 1%-of-real-reserve order cap and both built
// around the 2-slot fill latency (the main cost in this replay: price usually
// jumps between decision and fill, so buy slippage limits are tight):
//
//  1. Launch sniper (primary). In a coin's first 3 slots, buy only quiet
//     launches: at most one non-creator buyer so far, creator buy <= 2.5 SOL,
//     real reserve 1-8 SOL (so the cap allows a >= 0.01 SOL round trip).
//     Bundled launches with many early wallets are skipped: they are usually
//     a cluster waiting to dump. Exit fast: +22% take profit, -8% stop,
//     8-slot time stop, or immediately if the creator sells.
//  2. Deep-dip reversion (secondary, small). A mature curve (real reserve
//     >= 25 SOL) that fell 30-45% from its 2500-slot high while buyers are
//     stepping back in (last trade a buy, >= 3 of last 6 buys, net flow
//     >= 0) is bought small for a partial rebound: +35% / -8% / 300 slots.
//
// A pace probe keeps the 20-coin guardrail reachable in a quiet 6h window:
// if distinct coins bought lag the pace halfway through, the sniper filters
// relax in two steps with smaller stakes. In a busy window it never fires.
//
// Deterministic: no clock, no randomness, no environment, no network.
// Iteration is over insertion-ordered maps fed by the batch stream.

import { createInterface } from 'node:readline';

const LAM = 1_000_000_000n;

interface Curve {
  mint: string;
  createdSlot: number;
  creator: string;
  vq: bigint;
  vt: bigint;
  rq: bigint;
  complete: boolean;
  devBuy: bigint;
  devSold: boolean;
  buyers: Set<string>;
  tape: TapeEntry[];
  firstPrice: number;
}
interface TapeEntry {
  slot: number;
  price: number;
  isBuy: boolean;
  amt: bigint;
}
interface Position {
  mint: string;
  tokens: bigint;
  cost: bigint;
  entrySlot: number;
  entryPrice: number;
  peak: number;
  sleeve: 'sniper' | 'rev';
}
interface Pending {
  clientId: string;
  mint: string;
  side: 'buy' | 'sell';
  amt: bigint;
  sleeve: 'sniper' | 'rev';
}
interface Order {
  side: 'buy' | 'sell';
  client_id: string;
  mint: string;
  quote_lamports?: string;
  token_amount?: string;
  max_slippage_bps: number;
}

const curves = new Map<string, Curve>();
const positions = new Map<string, Position>();
const pending = new Map<string, Pending>();
const entries = new Map<string, number>();
const lastExit = new Map<string, number>();
const boughtCoins = new Set<string>();

let maxPositions = 5;
let maxOrders = 16;
let capBps = 100n;
let txFee = 105_000n;
let cash = 10n * LAM;
let firstSlot: number | null = null;
let orderSeq = 0;

function price(c: Curve): number {
  return c.vt > 0n ? Number(c.vq) / Number(c.vt) : 0;
}
function getCurve(mint: string, slot: number): Curve {
  let c = curves.get(mint);
  if (!c) {
    c = {
      mint, createdSlot: slot, creator: '', vq: 0n, vt: 0n, rq: 0n,
      complete: false, devBuy: 0n, devSold: false, buyers: new Set(),
      tape: [], firstPrice: 0,
    };
    curves.set(mint, c);
  }
  return c;
}
function freeCash(): bigint {
  let free = cash;
  for (const p of pending.values()) {
    free -= txFee;
    if (p.side === 'buy') free -= p.amt;
  }
  return free;
}
function committedCount(): number {
  const mints = new Set<string>(positions.keys());
  for (const p of pending.values()) if (p.side === 'buy') mints.add(p.mint);
  return mints.size;
}

function onBatch(batch: any): Order[] {
  const slot: number = batch.slot;
  if (firstSlot === null) firstSlot = slot;
  const elapsed = slot - firstSlot;
  const touched: string[] = [];

  for (const e of batch.events ?? []) {
    const c = getCurve(e.mint, slot);
    if (e.event === 'CreateEvent') {
      c.createdSlot = slot;
      c.creator = e.creator ?? '';
      c.vq = BigInt(e.virtual_quote_reserves);
      c.vt = BigInt(e.virtual_token_reserves);
      c.rq = 0n;
      if (c.firstPrice === 0) c.firstPrice = price(c);
    } else if (e.event === 'TradeEvent') {
      c.vq = BigInt(e.virtual_quote_reserves);
      c.vt = BigInt(e.virtual_token_reserves);
      c.rq = BigInt(e.real_quote_reserves);
      if (c.firstPrice === 0) c.firstPrice = price(c);
      const amt = BigInt(e.quote_amount);
      c.tape.push({ slot, price: price(c), isBuy: !!e.is_buy, amt });
      if (c.tape.length > 800) c.tape = c.tape.slice(-800);
      if (e.is_buy && e.user !== c.creator) c.buyers.add(e.user);
      if (e.user === c.creator && c.creator !== '') {
        if (e.is_buy && slot <= c.createdSlot + 1) c.devBuy += amt;
        if (!e.is_buy) c.devSold = true;
      }
    } else if (e.event === 'CompleteEvent') {
      c.complete = true;
      if (positions.has(e.mint)) {
        positions.delete(e.mint);
        lastExit.set(e.mint, slot);
      }
    }
    touched.push(e.mint);
  }
  for (const mk of batch.marks ?? []) {
    const c = getCurve(mk.mint, slot);
    c.vq = BigInt(mk.virtual_quote_reserves);
    c.vt = BigInt(mk.virtual_token_reserves);
    c.rq = BigInt(mk.real_quote_reserves);
  }
  if (batch.account) {
    cash = BigInt(batch.account.cash_lamports);
    const held = new Set<string>();
    for (const pos of batch.account.positions ?? []) {
      held.add(pos.mint);
      const existing = positions.get(pos.mint);
      if (existing) {
        existing.tokens = BigInt(pos.token_amount);
        existing.cost = BigInt(pos.cost_lamports);
      } else if (BigInt(pos.token_amount) > 0n) {
        const c = curves.get(pos.mint);
        positions.set(pos.mint, {
          mint: pos.mint, tokens: BigInt(pos.token_amount),
          cost: BigInt(pos.cost_lamports), entrySlot: slot,
          entryPrice: c ? price(c) : 0, peak: c ? price(c) : 0, sleeve: 'rev',
        });
      }
    }
    for (const mint of [...positions.keys()]) {
      if (!held.has(mint)) positions.delete(mint);
    }
  }
  for (const f of batch.fills ?? []) {
    const p = pending.get(f.client_id);
    if (p) pending.delete(f.client_id);
    if (f.status === 'filled' && f.side === 'buy') {
      boughtCoins.add(f.mint);
      const c = curves.get(f.mint);
      const existing = positions.get(f.mint);
      if (!existing) {
        positions.set(f.mint, {
          mint: f.mint, tokens: BigInt(f.token_amount),
          cost: BigInt(f.quote_lamports), entrySlot: slot,
          entryPrice: c ? price(c) : 0, peak: c ? price(c) : 0,
          sleeve: p ? p.sleeve : 'sniper',
        });
      }
    }
    if (f.status === 'filled' && f.side === 'sell') {
      positions.delete(f.mint);
      lastExit.set(f.mint, slot);
    }
  }

  const orders: Order[] = [];
  const pendingMints = new Set<string>();
  for (const p of pending.values()) pendingMints.add(p.mint);

  // ---- exits ----
  for (const pos of [...positions.values()]) {
    if (pendingMints.has(pos.mint) || orders.length >= maxOrders) continue;
    const c = curves.get(pos.mint);
    if (!c || c.complete) continue;
    const pr = price(c);
    if (pr <= 0 || pos.entryPrice <= 0 || pos.tokens <= 0n) continue;
    pos.peak = Math.max(pos.peak, pr);
    const liq = Number(pos.tokens) * pr * 0.9875;
    const ret = pos.cost > 0n ? liq / Number(pos.cost) - 1 : 0;
    const age = slot - pos.entrySlot;
    let sell = false;
    if (pos.sleeve === 'sniper') {
      if (ret >= 0.22 || ret <= -0.08 || age >= 8 || c.devSold) sell = true;
    } else {
      if (ret >= 0.35 || ret <= -0.08 || age >= 300) sell = true;
      else if (pos.peak / pos.entryPrice - 1 >= 0.15 && pr / pos.peak - 1 <= -0.12) sell = true;
    }
    if (sell) {
      const id = `o${++orderSeq}`;
      orders.push({
        side: 'sell', client_id: id, mint: pos.mint,
        token_amount: pos.tokens.toString(), max_slippage_bps: 3000,
      });
      pending.set(id, { clientId: id, mint: pos.mint, side: 'sell', amt: 0n, sleeve: pos.sleeve });
      pendingMints.add(pos.mint);
    }
  }

  // ---- pace probe relaxation ----
  let maxBuyers = 1;
  let sniperSlip = 250;
  let sniperStake = 60_000_000n;
  if (elapsed > 45_000 && boughtCoins.size < 22) {
    maxBuyers = 5; sniperSlip = 1500; sniperStake = 15_000_000n;
  } else if (elapsed > 27_000 && boughtCoins.size < 14) {
    maxBuyers = 3; sniperSlip = 800; sniperStake = 20_000_000n;
  }

  // ---- entries ----
  interface Cand { score: number; mint: string; sleeve: 'sniper' | 'rev'; stake: bigint; slip: number }
  const cand: Cand[] = [];
  const seen = new Set<string>();
  for (const mint of touched) {
    if (seen.has(mint) || positions.has(mint) || pendingMints.has(mint)) continue;
    seen.add(mint);
    const c = curves.get(mint);
    if (!c || c.complete || price(c) <= 0) continue;
    const age = slot - c.createdSlot;
    const nEntries = entries.get(mint) ?? 0;

    if (age <= 3 && nEntries < 1) {
      if (
        c.rq >= LAM && c.rq <= 8n * LAM &&
        c.devBuy <= (5n * LAM) / 2n &&
        c.buyers.size <= maxBuyers && !c.devSold
      ) {
        cand.push({ score: 3, mint, sleeve: 'sniper', stake: sniperStake, slip: sniperSlip });
        continue;
      }
    }
    // One reversion attempt per coin only: in dev replay, second entries into
    // the same falling curve were a consistent source of bleed.
    if (c.rq >= 25n * LAM && nEntries < 1 && slot - (lastExit.get(mint) ?? -1_000_000_000) >= 3000) {
      const tape = c.tape.filter((t) => t.slot > slot - 2500);
      if (tape.length >= 6) {
        let hi = 0;
        for (const t of tape) hi = Math.max(hi, t.price);
        const dd = hi > 0 ? 1 - price(c) / hi : 0;
        const flow = c.tape.slice(-6);
        const nBuy = flow.filter((t) => t.isBuy).length;
        let net = 0n;
        for (const t of flow) net += t.isBuy ? t.amt : -t.amt;
        const last = c.tape[c.tape.length - 1];
        if (dd >= 0.32 && dd <= 0.45 && last && last.isBuy && nBuy >= 3 && net >= 0n) {
          cand.push({ score: 1.5 + dd, mint, sleeve: 'rev', stake: 30_000_000n, slip: 1000 });
        }
      }
    }
  }
  cand.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));

  let committed = committedCount();
  let reserved = 0n;
  for (const cd of cand) {
    if (committed >= maxPositions || orders.length >= maxOrders) break;
    const c = curves.get(cd.mint);
    if (!c) continue;
    const cap = (c.rq * capBps) / 10_000n;
    const amt = cd.stake < cap ? cd.stake : cap;
    if (amt < 10_000_000n) continue;
    if (freeCash() - reserved - amt - txFee < LAM / 5n) continue;
    const id = `o${++orderSeq}`;
    orders.push({
      side: 'buy', client_id: id, mint: cd.mint,
      quote_lamports: amt.toString(), max_slippage_bps: cd.slip,
    });
    pending.set(id, { clientId: id, mint: cd.mint, side: 'buy', amt, sleeve: cd.sleeve });
    entries.set(cd.mint, (entries.get(cd.mint) ?? 0) + 1);
    committed += 1;
    reserved += amt;
  }
  return orders;
}

const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
for await (const line of rl) {
  const trimmed = line.trim();
  if (!trimmed) continue;
  let msg: any;
  try {
    msg = JSON.parse(trimmed);
  } catch {
    continue;
  }
  if (msg.type === 'hello') {
    if (msg.caps) {
      maxPositions = msg.caps.max_open_positions ?? maxPositions;
      maxOrders = msg.caps.max_orders_per_batch ?? maxOrders;
      capBps = BigInt(msg.caps.max_order_bps_of_real_reserve ?? 100);
    }
    if (msg.fees) {
      txFee = BigInt(msg.fees.base_fee_lamports) + BigInt(msg.fees.priority_fee_lamports);
    }
    if (msg.capital) cash = BigInt(msg.capital.lamports);
  } else if (msg.type === 'batch') {
    let orders: Order[] = [];
    try {
      orders = onBatch(msg);
    } catch (err) {
      console.error('batch error', String(err));
      orders = [];
    }
    process.stdout.write(JSON.stringify({ type: 'reply', seq: msg.seq, orders }) + '\n');
  } else if (msg.type === 'done') {
    break;
  }
}
