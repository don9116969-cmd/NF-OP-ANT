# P1–P4 forward paper execution

Run one instance from the repository root with the existing Angel One credentials and dependencies.

    python live_paper_trader.py --strategy portfolio

The normal runner can send configured Telegram notifications and sync its existing journal files. It has no real order route. A non-paper trading mode or enabled real-order flag stops startup. To pause new P1–P4 entries while managing existing positions, create data/STOP_PAPER in the running checkout or set STOP_PAPER=1 before startup. Remove the file or restart with the variable unset to resume. A local file does not pause a cloud runner.

## What is simulated

- Final E uses the P1–P4 signals, strict OI, recent-volume ranking for P1 and 95% budget targeting for P4. P3 gets priority over P2. The selected signal close is a reference only. A BUY requires a fresh ask after submission and a SELL requires a fresh bid. Time is IST. Portfolio replay keeps its historical candle model.
- The runner subscribes to SmartAPI NFO Snap Quote depth near spot and on demand. A rate-limited FULL request can supply missing execution depth. The defaults in config.py assume 200 ms transit, at most 2 seconds of quote age, a 4 second elapsed fill limit and a 60 second limit from the scheduled entry. A network call can take longer, in which case its late result is rejected.
- One contract lot must fit displayed depth, the slot budget and available cash including estimated entry charges. Prices use the quantity-weighted levels consumed. Insufficient depth rejects the paper order. A missed exit remains pending and is retried. Never treat a pending or expired position as flat. Review unresolved positions manually after an outage.
- Stops and targets use the simulated fill price. The runner checks bids between candle polls and retains completed-bar checks for exits and trailing updates. No target on the entry minute. A triggered exit still needs a subsequent executable bid. Candle scans, notifications, network calls and runner handoffs can delay checks. Short-lived quotes can disappear before an actual order reaches the exchange.
- Telegram follows paper execution. The journal measures automated execution timing. It does not measure phone receipt or manual trading latency.

## Audit

- data/paper_orders.jsonl records submissions, fills and rejections by ID. Inspect source, exchange_time, bid, ask, levels, quote_age_ms, signal_to_submit_ms, latency_ms, signal_to_fill_ms and adverse_bps. Positive adverse basis points mean a worse fill than the reference. GitHub Actions archives this file separately for each run when present.
- data/active_positions.json holds open positions and pending exits. After an interrupted write, reconcile filled order IDs against this file and the journal before restarting. These files are separate writes.
- In data/trade_journal.csv filter to forward_paper rows with an order_id. net_pnl and quoted_net_pnl are the same after-fee displayed-depth estimate. model_net_pnl applies configured slippage to the signal close and exit reference for the same trade. It is blank when the reference is unavailable. pessimistic_net_pnl applies an extra 1% adverse price change on each side to the depth fills and recalculates charges. None is a broker confirmation.
- Check the first live session against the broker's instrument, lot, timestamps and bid/ask. Inspect rejections, missing depth and latency before evaluating returns. An offline replay cannot verify the live feed, exchange queue, market impact, order acceptance or settlement.

## Cloud verification

Select Run workflow on main and enable verify_only to run regression tests, offline replay, market data login and a WebSocket handshake. This mode skips the bot loop, Telegram and journal publishing. The handshake does not verify live quotes. Scheduled sessions run the portfolio with real orders disabled and stop on a failed market data login.

## Daily paper monitoring

GitHub allows one morning job and one afternoon job to overlap. Scheduled triggers use 08:49, 09:09, 12:23 and 12:47 IST, backed by the paper clock. The afternoon standby warms its own market data connection from 12:57. It records executable bids for every open contract without processing orders or Telegram commands. A GitHub commit status identifies the standby run, portfolio instrument set and readiness time. Verification uses a separate status and cannot claim the journal.

From 13:02 the morning job checks for a matching, recent status away from P1 decision minutes. It retains responsibility if readiness is missing and retries until its runtime limit. A single fast-forward push of data/paper_shift.json, the positions, journal, alert IDs and spot history transfers responsibility to the identified run. The outgoing runner skips its final journal push. The incoming runner validates order IDs, restores scan times, checks buffered bids and requires fresh depth for any fill. Telegram and the closing audit flag observed quote gaps or recovery after an unexpected exit.

An uncertain ownership push stops the outgoing writer. Review the run IDs, checkpoint and paper order archives before intervening. GitHub delays, lost connections and broker throttling may still interrupt coverage. A fresh readiness check cannot guarantee subsequent data delivery. Never count a buffered bid as an execution price.

The runner samples WebSocket depth every 20 seconds. Telegram reports cover feed freshness, rejected signals, outstanding exits, late starts and the close. The separate health workflow checks for missing runners and reconciles both sessions against the journal at approximately 16:20 IST. Its manual check uses getChat unless send_confirmation is explicitly selected. The bot's optional check_scan input runs only with verify_only after close and times historical spot and option reads. No order is simulated in verification mode.

The paper_scans.jsonl artifact records decision times, skip reasons, data coverage, duration, throttles and cache hits. Warm-up uses quotes only to prioritize historical downloads. All original strike candidates are still considered. An unresolved API request or the 55-second scan deadline prevents entry. The broker separately enforces 60 seconds from the intended entry through fill. No missed trade is backfilled.

## Offline checks

    python -m unittest discover -s tests -v
    python live_paper_trader.py --replay
