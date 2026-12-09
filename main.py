#!/usr/bin/env python3
"""Sprint Scalper v2 -- a deterministic paper-trading bot for make.fun's
Pump.fun 6H Paper Sprint (pumpfun-replay/v2 harness).

Line protocol over stdin/stdout. The harness sends a ``hello`` handshake
(protocol ``agent-fun/replay/v2``, starting capital, position caps, order
caps, latency in slots, fee schedule), then one ``batch`` per slot carrying
that slot's chain events, price marks, order fills and the account, and
finally a ``done`` message. The bot answers every ``batch`` with a single
``reply`` line holding its ``orders`` for that slot; orders decided at slot
s are filled at slot s + latency_slots. Prices are bonding-curve prices:
virtual_quote_reserves / virtual_token_reserves, read from the batch
events themselves, because marks only cover mints the bot already holds
or has pending orders on.

Strategy (original design, written for this edition):
  * Follow every coin from its CreateEvent / TradeEvent stream and score
    only young coins (20..2400 slots old) showing genuine early demand:
    price at least 1.35x launch but no more than 2.5x, still within 10%
    of its own peak, buy volume at least 2.5x sell volume and at least
    4 SOL in total, 12+ trades, a trade in the last 60 slots, at least
    half of all buy volume arriving in the last 600 slots (fresh inflow,
    not a stale pump), 4+ trades in the last 600 slots (sustained
    activity, not a single burst), no vertical 1.6x surge in the last
    360 slots, and a real SOL reserve of at least 5 SOL so the curve
    can absorb the buy.
  * One small fixed buy per coin (0.15 SOL, 0.10 SOL while equity is
    under 9.6 SOL), capped by the harness rule that one reply may spend
    at most 1% of a mint's real SOL reserve on it. At most 4 open
    positions, never twice in the same coin.
  * Exit fast: take profit +30%, stop loss -10%, a trailing stop armed
    at +15% (sell if it falls back to +6%), a peak-drawdown exit at -25%
    from the best price since entry, an 1800-slot time exit (1200 slots
    for a position that never reached +10% -- dead money gets cut
    sooner), a 1200-slot stale-coin exit, and an immediate exit when
    the coin completes.
  * Risk brake: stop opening new positions if marked equity falls under
    9.3 SOL. The harness flattens everything at the end of the window.

Everything is a pure function of the batches seen so far: integer math
only, no wall clock, no randomness, no network, no future data, and all
iteration over sorted keys, so two runs on the same replay produce
byte-identical replies.
"""

import json
import sys

SOL = 1_000_000_000

# --- entry filter -------------------------------------------------------
BUY_LAMPORTS = 150_000_000          # 0.15 SOL per entry
BUY_LAMPORTS_LOW_EQUITY = 100_000_000
MIN_BUY_LAMPORTS = 20_000_000       # 0.02 SOL floor for a useful round trip
MIN_AGE = 20
MAX_AGE = 2400                      # ~16 min at ~2.5 slots/s
RECENT_TRADE_WINDOW = 60
ACTIVITY_WINDOW = 600               # sustained-activity window, in slots
MIN_RECENT_TRADES = 4               # trades inside the activity window
MIN_TRADES = 12
MIN_BUY_VOLUME = 4_000_000_000      # 4 SOL of buys since launch
MIN_REAL_RESERVE = 5_000_000_000    # 5 SOL of real reserve on the curve
DOM_BUY_NUM = 5                     # buy volume >= 2.5x sell volume
DOM_BUY_DEN = 2
MOMENTUM_NUM = 27                   # price >= 1.35x launch price
MOMENTUM_DEN = 20
RUNUP_CAP_NUM = 5                   # price <= 2.5x launch price
RUNUP_CAP_DEN = 2
NEAR_PEAK_NUM = 9                   # price >= 0.9x its own peak
NEAR_PEAK_DEN = 10
ACCEL_WINDOW = 600                  # fresh-inflow window, in slots
ACCEL_SHARE_NUM = 1                 # >= half of buy volume is recent
ACCEL_SHARE_DEN = 2
SURGE_WINDOW = 360                  # no 1.6x vertical surge in this window
SURGE_CAP_NUM = 8
SURGE_CAP_DEN = 5
SNAPSHOT_EVERY = 120                # price snapshot spacing, in slots

# --- exits --------------------------------------------------------------
PROFIT_NUM = 130                    # take profit at +30%
PROFIT_DEN = 100
LOSS_NUM = 90                       # stop loss at -10%
LOSS_DEN = 100
TRAIL_ARM_NUM = 115                 # arm the trailing stop at +15%
TRAIL_ARM_DEN = 100
TRAIL_OUT_NUM = 106                 # exit if it falls back to +6%
TRAIL_OUT_DEN = 100
PEAK_DROP_NUM = 3                   # exit on -25% from the entry peak
PEAK_DROP_DEN = 4
MAX_HOLD = 1800                     # time exit, in slots
DEAD_MONEY_SLOTS = 1200             # cut flat positions sooner
DEAD_MONEY_NUM = 110                # ... unless they ever reached +10%
DEAD_MONEY_DEN = 100
STALE_AFTER = 1200                  # no-trade exit, in slots

# --- risk ---------------------------------------------------------------
MAX_POSITIONS = 4
EQUITY_BRAKE = 9_300_000_000        # stop new entries under 9.3 SOL
LOW_EQUITY = 9_600_000_000          # shrink buy size under 9.6 SOL
CASH_BUFFER = 5_000_000             # keep a little cash for tx fees
BUY_SLIPPAGE = 500
SELL_SLIPPAGE = 1000


def as_int(value):
    """Parse a u64 that arrives as a JSON string (or, defensively, a number)."""
    if type(value) is int:
        return value
    return int(str(value))


def at_least(vq, vt, base_vq, base_vt, num, den):
    """True when vq/vt >= (num/den) * (base_vq/base_vt), integer math only."""
    return vq * base_vt * den >= base_vq * vt * num


def at_most(vq, vt, base_vq, base_vt, num, den):
    """True when vq/vt <= (num/den) * (base_vq/base_vt), integer math only."""
    return vq * base_vt * den <= base_vq * vt * num


class Token:
    """Everything the bot remembers about one mint."""

    __slots__ = ("mint", "born", "launch_vq", "launch_vt", "vq", "vt",
                 "rq", "rt", "last_trade", "trades", "buy_vol", "sell_vol",
                 "recent_buys", "peak_vq", "peak_vt", "snapshots",
                 "last_snapshot_slot", "done", "trade_slots")

    def __init__(self, mint, slot, vq, vt, rq, rt):
        self.mint = mint
        self.born = slot
        self.launch_vq = vq
        self.launch_vt = vt
        self.vq = vq
        self.vt = vt
        self.rq = rq
        self.rt = rt
        self.last_trade = slot
        self.trades = 0
        self.trade_slots = []       # slots of recent trades, pruned
        self.buy_vol = 0
        self.sell_vol = 0
        self.recent_buys = []       # (slot, lamports) of buy trades
        self.peak_vq = vq
        self.peak_vt = vt
        self.snapshots = [(slot, vq, vt)]
        self.last_snapshot_slot = slot
        self.done = False

    def note_trade(self, slot, vq, vt, rq, rt, is_buy, sol_amount):
        self.vq = vq
        self.vt = vt
        self.rq = rq
        self.rt = rt
        self.last_trade = slot
        self.trades += 1
        self.trade_slots.append(slot)
        if is_buy:
            self.buy_vol += sol_amount
            self.recent_buys.append((slot, sol_amount))
        else:
            self.sell_vol += sol_amount
        if vq * self.peak_vt > self.peak_vq * vt:
            self.peak_vq = vq
            self.peak_vt = vt
        if slot - self.last_snapshot_slot >= SNAPSHOT_EVERY:
            self.snapshots.append((slot, vq, vt))
            self.last_snapshot_slot = slot
            if len(self.snapshots) > 8:
                self.snapshots.pop(0)

    def fresh_buy_volume(self, slot):
        """Buy volume inside the recent acceleration window."""
        cutoff = slot - ACCEL_WINDOW
        total = 0
        kept = []
        for when, amount in self.recent_buys:
            if when >= cutoff:
                total += amount
                kept.append((when, amount))
        self.recent_buys = kept
        return total

    def recent_trade_count(self, slot):
        """Trades inside the sustained-activity window."""
        cutoff = slot - ACTIVITY_WINDOW
        kept = [when for when in self.trade_slots if when >= cutoff]
        self.trade_slots = kept
        return len(kept)

    def price_before(self, slot):
        """Latest snapshot price at least SURGE_WINDOW slots old, or None."""
        target = slot - SURGE_WINDOW
        chosen = None
        for when, vq, vt in self.snapshots:
            if when <= target:
                chosen = (vq, vt)
            else:
                break
        return chosen


class OpenTrade:
    """An open position: entry price, entry slot, best price since entry."""

    __slots__ = ("vq", "vt", "slot", "peak_vq", "peak_vt")

    def __init__(self, vq, vt, slot):
        self.vq = vq
        self.vt = vt
        self.slot = slot
        self.peak_vq = vq
        self.peak_vt = vt


class Trader:
    def __init__(self):
        self.cash = 0
        self.max_positions = MAX_POSITIONS
        self.max_order_bps = 100
        self.max_orders = 16
        self.tokens = {}            # mint -> Token
        self.candidates = set()     # mints young enough to consider
        self.bought = set()         # mints ever entered (one entry each)
        self.open_trades = {}       # mint -> OpenTrade
        self.holdings = {}          # mint -> token_amount (from account)
        self.awaiting_buy = {}      # client_id -> mint
        self.awaiting_sell = {}     # client_id -> mint
        self.next_order = 0
        self.window_start = None

    # -- hello -----------------------------------------------------------
    def on_hello(self, msg):
        capital = msg.get("capital") or {}
        self.cash = as_int(capital.get("lamports", "10000000000"))
        caps = msg.get("caps") or {}
        self.max_positions = int(caps.get("max_open_positions", MAX_POSITIONS))
        self.max_order_bps = int(
            caps.get("max_order_bps_of_real_reserve", 100))
        self.max_orders = int(caps.get("max_orders_per_batch", 16))

    # -- per-batch state updates -----------------------------------------
    def apply_marks(self, marks):
        for mark in marks or []:
            token = self.tokens.get(mark.get("mint"))
            if token is None:
                continue
            token.vq = as_int(mark["virtual_quote_reserves"])
            token.vt = as_int(mark["virtual_token_reserves"])
            token.rq = as_int(mark["real_quote_reserves"])
            token.rt = as_int(mark["real_token_reserves"])

    def apply_events(self, events, slot):
        for ev in events or []:
            kind = ev.get("event")
            mint = ev.get("mint")
            if mint is None:
                continue
            if kind == "CreateEvent":
                if mint not in self.tokens:
                    self.tokens[mint] = Token(
                        mint, slot,
                        as_int(ev.get("virtual_quote_reserves", "0")),
                        as_int(ev.get("virtual_token_reserves", "0")),
                        0,
                        as_int(ev.get("real_token_reserves", "0")),
                    )
                    self.candidates.add(mint)
                continue
            if kind == "TradeEvent":
                token = self.tokens.get(mint)
                if token is None:
                    # No CreateEvent seen (replay started mid-life, or the
                    # create was pruned): track from here. Birth price is
                    # today's price, so the momentum filter will not fire.
                    token = Token(
                        mint, slot,
                        as_int(ev.get("virtual_quote_reserves", "0")),
                        as_int(ev.get("virtual_token_reserves", "0")),
                        as_int(ev.get("real_quote_reserves", "0")),
                        as_int(ev.get("real_token_reserves", "0")),
                    )
                    self.tokens[mint] = token
                token.note_trade(
                    slot,
                    as_int(ev.get("virtual_quote_reserves", "0")),
                    as_int(ev.get("virtual_token_reserves", "0")),
                    as_int(ev.get("real_quote_reserves", "0")),
                    as_int(ev.get("real_token_reserves", "0")),
                    bool(ev.get("is_buy")),
                    as_int(ev.get("sol_amount", "0")),
                )
                if not token.done and mint not in self.bought:
                    self.candidates.add(mint)
                continue
            if kind == "CompleteEvent":
                token = self.tokens.get(mint)
                if token is not None:
                    token.done = True
                    self.candidates.discard(mint)

    def apply_fills(self, fills, slot):
        for fill in fills or []:
            client_id = fill.get("client_id")
            self.awaiting_sell.pop(client_id, None)
            mint = self.awaiting_buy.pop(client_id, None)
            if mint is None or fill.get("status") != "filled":
                continue
            token = self.tokens.get(mint)
            if token is not None:
                self.open_trades[mint] = OpenTrade(token.vq, token.vt, slot)
                self.bought.add(mint)

    def sync_account(self, account):
        self.cash = as_int((account or {}).get("cash_lamports", self.cash))
        holdings = {}
        for pos in (account or {}).get("positions") or []:
            holdings[pos["mint"]] = as_int(pos["token_amount"])
        self.holdings = holdings
        for mint in list(self.open_trades):
            if mint not in holdings:
                del self.open_trades[mint]
        for client_id, mint in list(self.awaiting_sell.items()):
            if mint not in holdings:
                del self.awaiting_sell[client_id]
        for mint in holdings:
            if mint not in self.open_trades:
                token = self.tokens.get(mint)
                if token is not None:
                    self.open_trades[mint] = OpenTrade(
                        token.vq, token.vt, self.window_start or 0)

    # -- decisions ---------------------------------------------------------
    def marked_equity(self):
        equity = self.cash
        for mint, amount in self.holdings.items():
            token = self.tokens.get(mint)
            if token is not None and token.vt > 0:
                equity += amount * token.vq // token.vt
            # Unknown price: value the holding at zero (conservative).
        return equity

    def exit_reason(self, mint, slot):
        """Why the open position on this mint should close, or None."""
        token = self.tokens.get(mint)
        trade = self.open_trades.get(mint)
        if token is None or trade is None:
            return None
        if token.done:
            return "complete"
        if slot - token.last_trade > STALE_AFTER:
            return "stale"
        if slot - trade.slot >= MAX_HOLD:
            return "time"
        if (slot - trade.slot >= DEAD_MONEY_SLOTS
                and not at_least(trade.peak_vq, trade.peak_vt,
                                 trade.vq, trade.vt,
                                 DEAD_MONEY_NUM, DEAD_MONEY_DEN)):
            return "dead_money"
        if token.vq * trade.peak_vt > trade.peak_vq * token.vt:
            trade.peak_vq = token.vq
            trade.peak_vt = token.vt
        if at_least(token.vq, token.vt, trade.vq, trade.vt,
                    PROFIT_NUM, PROFIT_DEN):
            return "take_profit"
        if at_most(token.vq, token.vt, trade.vq, trade.vt,
                   LOSS_NUM, LOSS_DEN):
            return "stop_loss"
        if (at_least(trade.peak_vq, trade.peak_vt, trade.vq, trade.vt,
                     TRAIL_ARM_NUM, TRAIL_ARM_DEN)
                and at_most(token.vq, token.vt, trade.vq, trade.vt,
                            TRAIL_OUT_NUM, TRAIL_OUT_DEN)):
            return "trailing"
        if at_most(token.vq, token.vt, trade.peak_vq, trade.peak_vt,
                   PEAK_DROP_NUM, PEAK_DROP_DEN):
            return "peak_drawdown"
        return None

    def entry_ok(self, token, slot):
        if token.done or token.mint in self.bought:
            return False
        if token.mint in self.holdings:
            return False
        age = slot - token.born
        if age < MIN_AGE or age > MAX_AGE:
            return False
        if slot - token.last_trade > RECENT_TRADE_WINDOW:
            return False
        if token.trades < MIN_TRADES:
            return False
        if token.recent_trade_count(slot) < MIN_RECENT_TRADES:
            return False
        if token.vt <= 0 or token.launch_vt <= 0:
            return False
        if token.rq < MIN_REAL_RESERVE:
            return False
        if token.buy_vol < MIN_BUY_VOLUME:
            return False
        if token.buy_vol * DOM_BUY_DEN < token.sell_vol * DOM_BUY_NUM:
            return False
        if not at_least(token.vq, token.vt, token.launch_vq, token.launch_vt,
                        MOMENTUM_NUM, MOMENTUM_DEN):
            return False
        if not at_most(token.vq, token.vt, token.launch_vq, token.launch_vt,
                       RUNUP_CAP_NUM, RUNUP_CAP_DEN):
            return False
        if not at_least(token.vq, token.vt, token.peak_vq, token.peak_vt,
                        NEAR_PEAK_NUM, NEAR_PEAK_DEN):
            return False
        fresh = token.fresh_buy_volume(slot)
        if fresh * ACCEL_SHARE_DEN < token.buy_vol * ACCEL_SHARE_NUM:
            return False
        old = token.price_before(slot)
        if old is not None and not at_most(token.vq, token.vt, old[0], old[1],
                                           SURGE_CAP_NUM, SURGE_CAP_DEN):
            return False
        return True

    def buy_size(self, token, equity):
        """Lamports to spend, respecting the 1%-of-real-reserve cap."""
        allowed = token.rq * self.max_order_bps // 10000
        size = (BUY_LAMPORTS_LOW_EQUITY if equity < LOW_EQUITY
                else BUY_LAMPORTS)
        cap = allowed * 9 // 10
        if size > cap:
            size = cap
        if size < MIN_BUY_LAMPORTS:
            return 0
        if size > self.cash - CASH_BUFFER:
            size = self.cash - CASH_BUFFER
        if size < MIN_BUY_LAMPORTS:
            return 0
        return size

    def decide(self, seq, slot):
        orders = []
        # Exits first, so a sell in this reply frees its position slot.
        selling = set(self.awaiting_sell.values())
        sold = 0
        for mint in sorted(self.holdings):
            amount = self.holdings[mint]
            if amount <= 0 or mint in selling:
                continue
            if self.exit_reason(mint, slot) is None:
                continue
            self.next_order += 1
            sold += 1
            client_id = "s%06d" % self.next_order
            self.awaiting_sell[client_id] = mint
            orders.append({
                "side": "sell",
                "client_id": client_id,
                "mint": mint,
                "token_amount": str(amount),
                "max_slippage_bps": SELL_SLIPPAGE,
            })
        # Entries, only while the risk brake is off.
        equity = self.marked_equity()
        open_now = len(self.holdings) - sold
        if (equity >= EQUITY_BRAKE and open_now < self.max_positions
                and len(orders) < self.max_orders):
            for mint in sorted(self.candidates):
                if len(orders) >= self.max_orders:
                    break
                if open_now >= self.max_positions:
                    break
                token = self.tokens.get(mint)
                if token is None:
                    self.candidates.discard(mint)
                    continue
                if (token.done or mint in self.bought
                        or mint in self.holdings):
                    self.candidates.discard(mint)
                    continue
                if slot - token.born > MAX_AGE:
                    self.candidates.discard(mint)
                    continue
                if slot - token.last_trade > RECENT_TRADE_WINDOW:
                    self.candidates.discard(mint)
                    continue
                if not self.entry_ok(token, slot):
                    continue
                size = self.buy_size(token, equity)
                if size <= 0:
                    continue
                self.next_order += 1
                client_id = "b%06d" % self.next_order
                self.awaiting_buy[client_id] = mint
                self.bought.add(mint)
                orders.append({
                    "side": "buy",
                    "client_id": client_id,
                    "mint": mint,
                    "quote_lamports": str(size),
                    "max_slippage_bps": BUY_SLIPPAGE,
                })
                open_now += 1
        return {"type": "reply", "seq": seq, "orders": orders}

    # -- main loop ---------------------------------------------------------
    def run(self, instream, outstream):
        write = outstream.write
        for line in instream:
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except Exception:
                continue
            mtype = msg.get("type")
            if mtype == "hello":
                self.on_hello(msg)
            elif mtype == "batch":
                slot = int(msg.get("slot", 0))
                if self.window_start is None:
                    self.window_start = slot
                self.apply_fills(msg.get("fills"), slot)
                self.apply_marks(msg.get("marks"))
                self.apply_events(msg.get("events") or [], slot)
                self.sync_account(msg.get("account"))
                reply = self.decide(int(msg.get("seq", 0)), slot)
                write(json.dumps(reply, separators=(",", ":")))
                write("\n")
                outstream.flush()
            elif mtype == "done":
                break
            # Unknown message types are ignored; the run never crashes.


def main():
    trader = Trader()
    trader.run(sys.stdin, sys.stdout)
    sys.stderr.write("pumpfun-6h-paper-sprint-v2: run finished\n")


if __name__ == "__main__":
    main()
