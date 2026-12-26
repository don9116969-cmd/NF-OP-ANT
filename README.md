# NF-OP-ANT · Nine-strategy paper trading

The [paper session workflow](.github/workflows/trading_bot.yml) runs all nine strategies on `main`. It uses Configuration B with separate balances and whole-lot compounding. **Real orders are disabled.**

## Portfolios

| Account | Starting paper balance | Strategies | Telegram |
|---|---:|---|---|
| NIFTY options | ₹1,00,000 | Final E P1, P2, P3, P4 and Cond60 | `/nifty` |
| BANKNIFTY options | ₹75,000 | BN1, E4 and Buffer | `/banknifty` |
| NIFTY futures | ₹3,50,000 | Hybrid F1 | `/futures` |

Cash stays in its own account. P3 scans before P2. Both can enter on the same day if eligible. The 60-second option entry limit still applies. See [operating rules](docs/NINE.md) for sizing, risk controls, exit-day restrictions and overnight positions.

## Check a trading day

1. **Opening** — Use `/status` and `/health`. Confirm fresh quotes for each open option and the F1 monitoring cursor.
2. **During the session** — Use `/scans` for strategy decisions. A missing or flagged decision needs review even when the journal shows zero trades.
3. **Handover** — Confirm the afternoon owner accepted the checkpoint and resumed monitoring. A process startup message alone does not confirm a successful transfer.
4. **Close** — Compare `/trades` and `/journal` with the closing audit and reconciliation. Use `/download` for portfolio exports.

Only the designated owner should poll Telegram. Avoid starting a second local runner alongside the scheduled session.

## GitHub Actions

| Workflow | Purpose |
|---|---|
| [Trading bot](.github/workflows/trading_bot.yml) | Morning and afternoon paper sessions, handover and offline checks |
| [Paper clock](.github/workflows/paper_clock.yml) | Coordinates timed session checks |
| [Independent watch](.github/workflows/paper_watch.yml) | Checks session progress independently |
| [Paper health](.github/workflows/paper_health.yml) | Health checks and closing report |
| [Reconciliation](.github/workflows/reconcile.yml) | Reviews all nine strategies after the session |

## Repository guide

- [Unified operations](docs/NINE.md) covers recovery, ownership and reconciliation.
- [Upstox market data](docs/UPSTOX.md) covers the primary cloud feed and its failure checks.
- [P1–P4 paper execution](docs/PAPER_EXECUTION.md) explains component-level fill simulation. Follow the unified guide for Configuration B and portfolio sizing.
- [Source](src/), [tests](tests/), [offline tools](tools/) and [TradingView scripts](tradingview/) are in their existing locations.
- [Data](data/) contains market inputs, journals, risk state, positions and handover records. Preserve these together during maintenance. Local credentials, logs and research caches stay outside version control.
- [Historical documentation](docs/archive/README.md) preserves earlier standalone configurations. Use the unified operations guide for the current runner.
