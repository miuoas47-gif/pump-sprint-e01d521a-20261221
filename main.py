#!/usr/bin/env python3
"""Second-wave momentum paper bot for the pumpfun-replay/v2 harness.

Protocol (newline-delimited JSON): the harness sends one ``hello`` line
(capital, caps, fees), then ``batch`` lines carrying a ``slot``, trade/create
``events``, price ``marks``, our ``fills`` and the authoritative ``account``
(cash + positions).  For every batch we answer exactly one line
``{"type":"reply","seq":<batch seq>,"orders":[...]}`` where a buy order is
{side, client_id, mint, quote_lamports, max_slippage_bps} and a sell order
swaps quote_lamports for token_amount.  A ``done`` line ends the run.

Strategy: ride confirmed breakouts, never chase verticals.  A mint becomes a
candidate only after a sustained rise off a reference price a few hundred
slots old, with buy-side flow dominating recent trade value, several distinct
buyers, and enough real SOL reserve that our capped order is a small slice of
the curve.  Exits are mechanical: hard stop, take-profit, a trailing stop once
a trade is well in profit, a momentum-fade exit, and time stops so capital
keeps rotating.  A mint stopped out is never rebought.  Everything is a pure
function of the input stream (sorted candidates, counter client ids, no clock,
no randomness), so identical input gives byte-identical orders.
"""

import json
import sys
from collections import deque

LAMPORTS = 1_000_000_000
MIN_ROUND_TRIP_BUY = 10_000_000          # 0.01 SOL guardrail floor per mint
TARGET_DISTINCT_MINTS = 24               # guardrail needs 20; keep a margin
MAX_ORDERS_FALLBACK = 16

# Entry gates.
MIN_REAL_RESERVE = 6 * LAMPORTS          # curve must hold real SOL depth
MIN_TRADES_RECENT = 7
MIN_BUYERS_RECENT = 4
MIN_BUY_SHARE = 0.62                     # buy lamports / all recent lamports
MOMENTUM_LO = 0.07                       # breakout vs reference price
MOMENTUM_HI = 0.55                       # above this we are chasing
MAX_RUN_FROM_FIRST = 1.6                 # skip already-vertical mints
SHORT_MOMENTUM_MIN = -0.02               # not rolling over right now

# Sizing (lamports).  The harness also caps each order at 100 bps of the
# mint's real reserve; we stay at 88% of that cap for latency drift.
STRONG_SIZE = 550_000_000                # 0.55 SOL best signals
BASE_SIZE = 320_000_000                  # 0.32 SOL ordinary signals
PROBE_SIZE = 45_000_000                  # 0.045 SOL guardrail probes
MAX_EXPOSURE_FRAC = 0.30                 # of starting capital, all positions
SLIPPAGE_BPS = 250
EXIT_SLIPPAGE_BPS = 800   # stops must fill even in a fast dump

# Exits, as fractions of entry price.
STOP_LOSS = -0.09
TAKE_PROFIT = 0.24
TRAIL_ARM = 0.12                         # trailing stop arms above this gain
TRAIL_GAP = 0.07                         # exit this far below the peak price
FADE_MIN_HOLD_SLOTS = 120
TIME_STOP_SLOTS = 2_600                  # exit if still under +3% by then
TIME_STOP_MIN_GAIN = 0.03
MAX_HOLD_SLOTS = 6_500
REBUY_COOLDOWN_SLOTS = 3_000

FLOW_WINDOW_SLOTS = 900                  # recent-flow accounting window
REF_LAG_SLOTS = 220                      # breakout reference lag
SAMPLE_EVERY_SLOTS = 25
PRUNE_AFTER_SLOTS = 7_000


def as_int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


class MintWatch:
    """Rolling per-mint market picture built from events and marks."""

    __slots__ = ("first_slot", "first_price", "price", "real_reserve",
                 "last_slot", "samples", "flow", "buyers", "complete")

    def __init__(self, slot, price, real_reserve):
        self.first_slot = slot
        self.first_price = price
        self.price = price
        self.real_reserve = real_reserve
        self.last_slot = slot
        self.samples = deque()           # (slot, price), sparse
        self.flow = deque()              # (slot, buy_lamports, sell_lamports)
        self.buyers = deque()            # (slot, user)
        self.complete = False

    def observe(self, slot, price, real_reserve):
        if price > 0:
            self.price = price
            if not self.samples or slot - self.samples[-1][0] >= SAMPLE_EVERY_SLOTS:
                self.samples.append((slot, price))
        if real_reserve > 0:
            self.real_reserve = real_reserve
        self.last_slot = max(self.last_slot, slot)
        while self.samples and slot - self.samples[0][0] > 4_000:
            self.samples.popleft()
        while self.flow and slot - self.flow[0][0] > FLOW_WINDOW_SLOTS:
            self.flow.popleft()
        while self.buyers and slot - self.buyers[0][0] > FLOW_WINDOW_SLOTS:
            self.buyers.popleft()

    def reference_price(self, slot, lag):
        """Latest sampled price at or before slot-lag, else the earliest."""
        target = slot - lag
        ref = None
        for sample_slot, sample_price in self.samples:
            if sample_slot <= target:
                ref = sample_price
            else:
                break
        if ref is None and self.samples:
            ref = self.samples[0][1]
        return ref

    def flow_totals(self):
        buys = sum(item[1] for item in self.flow)
        sells = sum(item[2] for item in self.flow)
        return buys, sells

    def distinct_buyers(self):
        return len({user for _, user in self.buyers})


class SprintBot:
    def __init__(self):
        self.capital = 10 * LAMPORTS
        self.max_positions = 5
        self.max_order_bps = 100
        self.max_orders = MAX_ORDERS_FALLBACK
        self.first_slot = None
        self.cash = self.capital
        self.watches = {}
        self.positions = {}              # mint -> dict(token, cost, since, peak)
        self.pending = {}                # mint -> slot the order was sent
        self.bought_mints = set()        # filled buys (round-trip progress)
        self.probe_mints = set()         # small guardrail positions: exit sooner
        self.banned = set()              # stopped out: never rebuy
        self.cooldown_until = {}         # mint -> slot
        self.order_counter = 0
        self.peak_equity = float(self.capital)

    # -- harness messages -------------------------------------------------
    def on_hello(self, msg):
        self.capital = as_int((msg.get("capital") or {}).get("lamports"),
                              self.capital) or self.capital
        self.cash = self.capital
        self.peak_equity = float(self.capital)
        caps = msg.get("caps") or {}
        self.max_positions = as_int(caps.get("max_open_positions"), 5) or 5
        self.max_order_bps = as_int(caps.get("max_order_bps_of_real_reserve"), 100)
        self.max_orders = as_int(caps.get("max_orders_per_batch"),
                                 MAX_ORDERS_FALLBACK) or MAX_ORDERS_FALLBACK

    def _watch(self, mint, slot, price, real_reserve):
        watch = self.watches.get(mint)
        if watch is None:
            watch = MintWatch(slot, price, real_reserve)
            self.watches[mint] = watch
        watch.observe(slot, price, real_reserve)
        return watch

    def _ingest(self, batch, slot):
        for event in batch.get("events") or []:
            mint = event.get("mint")
            if not mint:
                continue
            kind = event.get("event")
            if kind == "CompleteEvent":
                watch = self.watches.get(mint)
                if watch is not None:
                    watch.complete = True
                continue
            v_quote = as_int(event.get("virtual_quote_reserves")
                             or event.get("virtual_sol_reserves"))
            v_token = as_int(event.get("virtual_token_reserves"))
            real = as_int(event.get("real_quote_reserves")
                          or event.get("real_sol_reserves"))
            price = (v_quote / v_token) if v_token > 0 else 0.0
            watch = self._watch(mint, slot, price, real)
            if kind == "TradeEvent":
                amount = as_int(event.get("quote_amount")
                                or event.get("sol_amount"))
                if event.get("is_buy"):
                    watch.flow.append((slot, amount, 0))
                    user = event.get("user")
                    if user:
                        watch.buyers.append((slot, user))
                else:
                    watch.flow.append((slot, 0, amount))
        for mark in batch.get("marks") or []:
            mint = mark.get("mint")
            if not mint:
                continue
            v_quote = as_int(mark.get("virtual_quote_reserves"))
            v_token = as_int(mark.get("virtual_token_reserves"))
            price = (v_quote / v_token) if v_token > 0 else 0.0
            self._watch(mint, slot, price,
                        as_int(mark.get("real_quote_reserves")))

    def _sync_account(self, batch, slot):
        account = batch.get("account") or {}
        self.cash = as_int(account.get("cash_lamports"), self.cash)
        seen = {}
        for pos in account.get("positions") or []:
            mint = pos.get("mint")
            token = as_int(pos.get("token_amount"))
            if not mint or token <= 0:
                continue
            prior = self.positions.get(mint) or {}
            watch = self.watches.get(mint)
            price = watch.price if watch else 0.0
            seen[mint] = {
                "token": token,
                "cost": as_int(pos.get("cost_lamports")),
                "since": prior.get("since", slot),
                "peak": max(prior.get("peak", 0.0), price),
            }
        self.positions = seen
        for fill in batch.get("fills") or []:
            mint = fill.get("mint")
            self.pending.pop(mint, None)
            if fill.get("status") == "filled" and fill.get("side") == "buy":
                if as_int(fill.get("quote_lamports")) >= MIN_ROUND_TRIP_BUY:
                    self.bought_mints.add(mint)
            elif fill.get("side") == "buy" and fill.get("status") in ("rejected", "failed"):
                # Do not hammer a curve that just refused us (slippage/cap);
                # wait for a fresh picture before any retry.
                self.cooldown_until[mint] = slot + 500
                self.probe_mints.discard(mint)
        for mint, sent_slot in list(self.pending.items()):
            if slot - sent_slot > 60:
                del self.pending[mint]

    # -- decisions ----------------------------------------------------------
    def _equity(self):
        total = float(self.cash)
        for mint, pos in self.positions.items():
            watch = self.watches.get(mint)
            if watch and watch.price > 0:
                total += pos["token"] * watch.price
            else:
                total += pos["cost"]
        return total

    def _exit_orders(self, slot):
        orders = []
        for mint in sorted(self.positions):
            if mint in self.pending:
                continue
            pos = self.positions[mint]
            watch = self.watches.get(mint)
            if watch is None or watch.price <= 0 or pos["token"] <= 0:
                continue
            entry = pos["cost"] / pos["token"] if pos["cost"] > 0 else 0.0
            if entry <= 0:
                continue
            gain = watch.price / entry - 1.0
            held = slot - pos["since"]
            buys, sells = watch.flow_totals()
            # Fade needs real sell dominance plus a price actually rolling
            # over on the 60-slot horizon, not merely one noisy batch where
            # sells edge out buys while price still holds.
            short_ref = watch.reference_price(slot, 60)
            short_momentum = (watch.price / short_ref - 1.0) if short_ref else 0.0
            fading = (sells > buys * 1.25 and gain < 0.02
                      and short_momentum < -0.015)
            # Progressive trail: the further into profit the peak ran, the
            # tighter the give-back allowed, locking in outsized moves
            # while ordinary +12% trades keep the wider 7% breathing room.
            peak_gain = pos["peak"] / entry - 1.0 if entry > 0 else 0.0
            if peak_gain >= 0.30:
                trail_gap = 0.05
            elif peak_gain >= 0.20:
                trail_gap = 0.06
            else:
                trail_gap = TRAIL_GAP
            reason = None
            if watch.complete:
                reason = "complete"
            elif gain <= STOP_LOSS:
                reason = "stop"
            elif gain >= TAKE_PROFIT:
                reason = "profit"
            elif (pos["peak"] >= entry * (1.0 + TRAIL_ARM)
                  and watch.price <= pos["peak"] * (1.0 - trail_gap)):
                reason = "trail"
            elif held >= FADE_MIN_HOLD_SLOTS and fading:
                reason = "fade"
            elif mint in self.probe_mints and held >= 1_200 and gain < 0.06:
                reason = "probe-time"
            elif mint in self.probe_mints and gain >= 0.12:
                reason = "probe-profit"
            elif held >= TIME_STOP_SLOTS and gain < TIME_STOP_MIN_GAIN:
                reason = "stale"
            elif held >= MAX_HOLD_SLOTS:
                reason = "maxhold"
            if reason is None:
                continue
            self.order_counter += 1
            orders.append({
                "side": "sell",
                "client_id": "x%d-%s" % (self.order_counter, reason),
                "mint": mint,
                "token_amount": str(pos["token"]),
                "max_slippage_bps": EXIT_SLIPPAGE_BPS,
            })
            self.pending[mint] = slot
            if reason in ("stop", "fade", "complete"):
                self.banned.add(mint)
            else:
                self.cooldown_until[mint] = slot + REBUY_COOLDOWN_SLOTS
        return orders

    def _candidate_score(self, mint, watch, slot, relaxed):
        """Return (score, strong) or None when the mint fails the gates."""
        if watch.complete or watch.price <= 0:
            return None
        if watch.real_reserve < MIN_REAL_RESERVE:
            return None
        if slot - watch.last_slot > 300:
            return None
        buys, sells = watch.flow_totals()
        trades = len(watch.flow)
        total_flow = buys + sells
        if total_flow <= 0:
            return None
        buy_share = buys / total_flow
        # Two horizons: a fast breakout off ~220 slots, or a slower grind
        # off ~900.  Either qualifies; the stronger reading scores, but a
        # vertical reading on both horizons is still chasing (checked via
        # the run-from-first gate and the upper band below).
        readings = []
        for lag in (REF_LAG_SLOTS, 900):
            ref = watch.reference_price(slot, lag)
            if ref and ref > 0:
                readings.append(watch.price / ref - 1.0)
        if not readings:
            return None
        in_band = [r for r in readings if MOMENTUM_LO <= r <= MOMENTUM_HI]
        momentum = max(in_band) if in_band else max(readings)
        short_ref = watch.reference_price(slot, 60)
        short_momentum = (watch.price / short_ref - 1.0) if short_ref else 0.0
        run = (watch.price / watch.first_price - 1.0) if watch.first_price > 0 else 0.0
        if run > MAX_RUN_FROM_FIRST and not relaxed:
            return None
        if relaxed:
            # Guardrail probe: liquid, active, not in freefall.  Small size
            # caps the cost of buying the round-trip count.
            if trades < 4 or buy_share < 0.45 or momentum < -0.06:
                return None
            if short_momentum < -0.08:
                return None
        else:
            if trades < MIN_TRADES_RECENT:
                return None
            if watch.distinct_buyers() < MIN_BUYERS_RECENT:
                return None
            if buy_share < MIN_BUY_SHARE:
                return None
            if not (MOMENTUM_LO <= momentum <= MOMENTUM_HI):
                return None
            if short_momentum < SHORT_MOMENTUM_MIN:
                return None
        unseen_bonus = 0.05 if mint not in self.bought_mints else 0.0
        score = (momentum * 1.6 + (buy_share - 0.5) * 0.9
                 + min(total_flow / (25 * LAMPORTS), 0.25)
                 + min(watch.real_reserve / (200 * LAMPORTS), 0.15)
                 + unseen_bonus)
        strong = momentum >= 0.16 and buy_share >= 0.72 and trades >= 12
        return score, strong

    def _entry_orders(self, slot, slots_left_in_batch):
        orders = []
        open_slots = self.max_positions - len(self.positions) - sum(
            1 for m in self.pending if m not in self.positions)
        if open_slots <= 0 or slots_left_in_batch <= 0:
            return orders
        equity = self._equity()
        self.peak_equity = max(self.peak_equity, equity)
        # Capital-preservation brake: deep drawdown stops fresh risk except
        # the small probes the distinct-mint guardrail still needs.
        drawdown = 1.0 - equity / self.peak_equity if self.peak_equity > 0 else 0.0
        elapsed = slot - (self.first_slot if self.first_slot is not None else slot)
        distinct = len(self.bought_mints | set(self.positions))
        # Graduated urgency: the 20-mint round-trip guardrail must not be
        # left to the last hour.  Probes are tiny, so starting rotation
        # early costs little and de-risks a quiet or short window.
        if elapsed > 18_000:
            probe_needed = distinct < TARGET_DISTINCT_MINTS
        elif elapsed > 9_000:
            probe_needed = distinct < 16
        elif elapsed > 3_000:
            probe_needed = distinct < 8
        else:
            probe_needed = False
        if drawdown > 0.28 and not probe_needed:
            return orders
        exposure = sum(pos["cost"] for pos in self.positions.values())
        exposure_cap = int(self.capital * MAX_EXPOSURE_FRAC)
        if drawdown > 0.15:
            exposure_cap //= 2

        ranked = []
        for mint, watch in self.watches.items():
            if (mint in self.positions or mint in self.pending
                    or mint in self.banned):
                continue
            if slot < self.cooldown_until.get(mint, 0):
                continue
            scored = self._candidate_score(mint, watch, slot, relaxed=False)
            if scored is not None:
                ranked.append((scored[0], mint, scored[1], False))
        ranked.sort(key=lambda item: (-item[0], item[1]))
        if probe_needed and len(ranked) < open_slots:
            probes = []
            for mint, watch in self.watches.items():
                if (mint in self.positions or mint in self.pending
                        or mint in self.banned or mint in self.bought_mints):
                    continue
                if slot < self.cooldown_until.get(mint, 0):
                    continue
                scored = self._candidate_score(mint, watch, slot, relaxed=True)
                if scored is not None:
                    probes.append((scored[0], mint, False, True))
            probes.sort(key=lambda item: (-item[0], item[1]))
            ranked.extend(probes[:open_slots])

        for _score, mint, strong, is_probe in ranked:
            if len(orders) >= min(open_slots, slots_left_in_batch):
                break
            watch = self.watches[mint]
            reserve_cap = int(watch.real_reserve * self.max_order_bps / 10_000 * 0.88)
            if is_probe:
                # Late guardrail urgency graduates probe size up a little
                # (still tiny vs capital) so a thin reserve cap is less
                # likely to shrink it under the 0.01 SOL round-trip floor;
                # early probes stay at the cheaper base size.
                wanted = 60_000_000 if (elapsed > 18_000 and distinct < 20) else PROBE_SIZE
            else:
                wanted = STRONG_SIZE if strong else BASE_SIZE
                # Drawdown-scaled sizing: de-risk gradually instead of the
                # binary exposure-cap halving alone.  Probes are exempt --
                # the distinct-mint guardrail must still be satisfiable.
                if drawdown > 0.15:
                    wanted //= 2
                elif drawdown > 0.08:
                    wanted = wanted * 3 // 4
            size = min(wanted, reserve_cap, self.cash // 4,
                       exposure_cap - exposure)
            if size < MIN_ROUND_TRIP_BUY * 2:
                continue
            self.order_counter += 1
            orders.append({
                "side": "buy",
                "client_id": "b%d-%s" % (self.order_counter,
                                         "probe" if is_probe else "ride"),
                "mint": mint,
                "quote_lamports": str(size),
                "max_slippage_bps": SLIPPAGE_BPS,
            })
            self.pending[mint] = slot
            if is_probe:
                self.probe_mints.add(mint)
            exposure += size
        return orders

    def on_batch(self, batch):
        slot = as_int(batch.get("slot"))
        if self.first_slot is None:
            self.first_slot = slot
        self._ingest(batch, slot)
        self._sync_account(batch, slot)
        orders = self._exit_orders(slot)
        orders.extend(self._entry_orders(slot, self.max_orders - len(orders)))
        if slot % 500 < 25:
            stale = [m for m, w in self.watches.items()
                     if slot - w.last_slot > PRUNE_AFTER_SLOTS
                     and m not in self.positions]
            for mint in stale:
                del self.watches[mint]
        return orders[:self.max_orders]


def main():
    bot = SprintBot()
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        kind = msg.get("type")
        if kind == "hello":
            bot.on_hello(msg)
        elif kind == "batch":
            orders = bot.on_batch(msg)
            reply = {"type": "reply", "seq": as_int(msg.get("seq")),
                     "orders": orders}
            out.write(json.dumps(reply, separators=(",", ":")) + "\n")
            out.flush()
        elif kind == "done":
            break
    return 0


if __name__ == "__main__":
    sys.exit(main())
