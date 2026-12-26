# Upstox paper market data

The GitHub sessions and daily reconciliation use `NFOP_DATA_PROVIDER=UPSTOX`, `TRADING_MODE=PAPER` and `ALLOW_REAL_ORDERS=0`. Both require the GitHub Actions secret `UPSTOX_ANALYTICS_TOKEN`. Use the raw read-only Analytics Token without a Bearer prefix. Keep credentials out of logs, journals and repository files.

The cloud runner starts without Angel credentials. It requests full V3 data for NIFTY, BANKNIFTY and held contracts first. The NSE directory supplies remaining subscriptions. Both handover processes use one socket each. Avoid extra connections during the overlap.

The reader uses exchange timestamps, traded volume in units, live depth and completed one-minute history. It rejects stale or crossed quotes. F1 can read the current opening print. Paper options retain the full-quantity and 60-second checks. Historical records cannot provide executable quotes.

## Verification

Run the trading workflow with **verify_only** enabled. This loads the paper account, checks saved subscriptions and reads historical candles. The workflow skips trading, alerts and journal commits. Outside market hours it cannot verify streaming depth or an actual handover.

Check the opening report for held contracts, F1 progress, live book count, flagged scans and reconnects. If the token is rejected, update the secret and restart only after confirming that the previous owner has stopped. Missing market data blocks affected decisions. There is no automatic switch to Angel in this cloud configuration.

[Market Data Feed V3](https://upstox.com/developer/api-documentation/v3/get-market-data-feed/) · [Historical candles](https://upstox.com/developer/api-documentation/v3/get-historical-candle-data/)
