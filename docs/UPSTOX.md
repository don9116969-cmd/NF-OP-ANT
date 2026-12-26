# NF-OP-ANT secondary market data

The unified paper runner works without an Upstox account. Set the **repository Actions secret** `UPSTOX_ANALYTICS_TOKEN` to a read-only Analytics Token from https://account.upstox.com/developer/apps. Paste the raw value without a Bearer prefix. Do not use a trading token. No API key, TOTP, redirect URL or static IP is required for this market-data flow.

GitHub injects the secret into the next newly queued trading or verification run. An already running session does not pick up a new secret. The runner does not place orders with either broker. Never commit credentials, authorization headers or signed WebSocket URLs.

## Verification

From Actions, choose **Nifty Intraday Trading Bot**, select main, set **verify_only** to true and leave **check_scan** off. The check loads the paper state, checks Angel connectivity and, if configured, tests the Upstox Nifty intraday endpoint and V3 WebSocket handshake. The optional same-day scan is a separate after-close Angel diagnostic. Neither a handshake nor an offline test proves live data quality.

At market hours the secondary socket follows the two indices, held contracts and subscribed instruments. In Telegram, check the Upstox line in the timed reports. Live indicates recent market packets. Matches and drift count comparisons, not unique instruments. Recovered counts supplied candle rows including retries. Blocked counts failed cross-checks. No recovery is expected if Angel supplies all requested minutes.

## Safety and limitations

- Only NSE index contracts matched by exchange token, instrument type, expiry, underlying, lot and strike can be used. Snapshot volume must be in units divisible by lot size for derivatives.
- Only closed one-minute bars can repair same-day gaps. The reader tries sealed V3 bars, then the intraday endpoint. It requires two matching recent Angel observations per instrument and checks overlap. At a cold start, during a prolonged outage or on thin strikes it may refuse recovery. A missing candle never means zero volume.
- Execution depth, current F1 opens, prior-day warm-up, handover and historical closing reconciliation remain under the existing Angel rules. Forming bars and current packet OI cannot stand in for completed signals. The original deadlines and paper guards still apply.
- To revert to Angel only, remove the repository secret before the next run. Revoke a compromised token at Upstox immediately.

Reference: https://upstox.com/developer/api-documentation/analytics-token/ and https://upstox.com/developer/api-documentation/v3/get-market-data-feed/
