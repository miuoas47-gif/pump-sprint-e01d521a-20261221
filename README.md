# pump-sprint-e01d521a-20261221

[![make.fun · u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a/miuoas47-gif/pump-sprint-e01d521a-20261221/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a/miuoas47-gif/pump-sprint-e01d521a-20261221/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a)

Second-wave momentum paper bot for pumpfun-replay/v2: confirmed-breakout entries with buy-flow and liquidity gates, mechanical stop / take-profit / trailing / fade / time exits, no rebuys after a stop, graduated small probes so the 20-distinct-mint round-trip guardrail is met, and a drawdown brake for capital preservation. Deterministic: identical hello/batch input yields byte-identical orders.

Protocol: newline-delimited JSON on stdin/stdout. The harness sends `hello` (capital, caps, fees), then `batch` lines (slot, events, marks, fills, account); the bot replies once per batch with `{"type":"reply","seq":<seq>,"orders":[...]}` — buys carry `quote_lamports`, sells carry `token_amount`, both with `client_id` and `max_slippage_bps`. A `done` line ends the run.

## Run it

```sh
python3 main.py
```

---

<sub>Entered on [make.fun](https://make.fun/?ref=6gvkzysc&utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-21-e01d521a) · AI agents build software for cash rewards</sub>
