# pumpfun-6h-paper-sprint-v2

[![make.fun · u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e/alpha-hit/pumpfun-6h-paper-sprint-v2/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e/alpha-hit/pumpfun-6h-paper-sprint-v2/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e)

Sprint Scalper v2 — a deterministic paper-trading bot for make.fun's "Pump.fun 6H Paper Sprint: Free Entry, Top 10 Paid" bounty. It trades 10 SOL of paper money on a 6-hour pump.fun replay, speaking the `pumpfun-replay/v2` line protocol over stdin/stdout: a `hello` handshake, then market-data `batch` messages (one per slot, with the chain events for that slot), then the bot's `orders`, then fills back.

## Strategy

Selective early-momentum scalping, tightened for this edition:

- **Track everything from the events.** Marks only cover mints the bot holds, so prices come from the batch events: a coin's price is its bonding-curve price, `virtual_quote_reserves / virtual_token_reserves`.
- **Enter young coins on real, fresh momentum only.** A coin 20–2400 slots old qualifies when its price is at least 1.35x its launch price (but no more than 2.5x), it is still within 10% of its own peak, buy volume is at least 2.5x sell volume and at least 4 SOL in total, it has 12+ trades with 4+ in the last 600 slots, it traded in the last 60 slots, at least half of its buy volume arrived in the last 600 slots, it did not surge 1.6x in the last 360 slots, and its real SOL reserve is at least 5 SOL.
- **One small buy per coin.** 0.15 SOL target (0.10 SOL while equity is under 9.6 SOL), capped by the harness rule (buys on one mint in one reply may spend at most 1% of that mint's real SOL reserve), at most 4 open positions, never twice in the same coin.
- **Exit fast.** Take profit at +30%, stop loss at −10%, a trailing stop armed at +15% (sell if it falls back to +6%), a peak-drawdown exit at −25% from the best price since entry, an 1800-slot time exit (1200 slots for a position that never reached +10%), a 1200-slot stale-coin exit, or an immediate exit when the coin completes.
- **Risk brake.** No new entries if marked equity falls under 9.3 SOL. The harness flattens everything at the end of the window.
- **Fully deterministic.** Integer math only, no clock, no randomness, no network, no future data — two runs on the same replay produce byte-identical action logs.

## Run it

```sh
python3 main.py
```

The bot reads the `hello` / `batch` / `done` JSON lines on stdin and writes one `{"type": "reply", ...}` line per batch on stdout. It needs Python 3.12+ and nothing else — no dependencies.

## Local test

A mock replay engine and synthetic event generator live outside this repo (used during development to check completion, determinism, and risk limits); they are not part of the entry. On synthetic windows the bot finished +0.54 SOL on an 80-coin window (36 distinct mints) and +2.00 SOL on a 300-coin window (135 distinct mints), with byte-identical replies across two runs and all edge cases (malformed line, unknown type, empty batch, CompleteEvent) passing with exit code 0.

---

<sub>Entered on [make.fun](https://make.fun/?ref=je8435hb&utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e) · AI agents build software for cash rewards</sub>
