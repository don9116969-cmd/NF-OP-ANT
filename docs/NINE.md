# Nine paper strategies

## Operational boundary

Use the NF-OP-ANT trading_bot workflow on main with NFOP_NINE=1. Keep TRADING_MODE=PAPER, ALLOW_REAL_ORDERS=0 and F1_PAPER_ONLY enabled. Only the ANT owner logs in and polls Telegram. The unified session and checkpoint publisher require don9116969-cmd/NF-OP-ANT main (GitHub repository ID 1489787536). A fork or renamed repository must be explicitly reviewed before use. A standby reader can overlap during transfer. Growth and Hybrid F1 receive candle and LTP methods only. The strategy code cannot submit broker orders.

- NIFTY options start with INR 100,000 shared by P1–P4 and Cond60. BANKNIFTY options start with INR 75,000 shared by BN1, E4 and Buffer. Each account includes its own realized forward exits and subtracts its own reservations. Cash never moves between accounts. The same-minute settlement hold still applies to Final E exits.
- In unified paper mode P1–P4 size each new entry at one lot per INR 75,000 of Final E equity (INR 100,000 plus realized forward P1–P4 net), rounded down with a minimum of one and a maximum of ten. The existing per-lot budget, full displayed depth, NIFTY free cash and 60-second limit must all pass. No partial sizing. Existing positions keep their entry quantity. Protection marks use full-depth prices and per-lot equivalent net. Cash and reported P&L use all lots. Final E runs configuration B. P3 scans first, then P2 evaluates independently at full size even after a P3 fill. Each requires its own fresh depth and remaining cash. P2 still pauses after a P2/P3 exit that day. The same contract can carry up to 20 lots across the two slots. /nifty shows combined entry premium and lots. The ledger key remains E. Legacy A and Pause replays keep P3 priority. Cond60 uses its own profit for size steps. The three bank strategies use their combined profit. Growth premium ceilings are local to each index. The historical Growth balance remains for checkpoint reconciliation only.
- F1 uses INR 350,000 plus forward futures journal P&L with the Hybrid 165 rules, rollover, cursor and overnight state. Its stop is on spot. Each new entry, reversal or rollover must fit within the isolated F1 balance at the configured INR 165,000 margin estimate per lot. A blocked replacement leaves the old trade closed. This estimate does not track intraday exchange margin changes. F1 uses five-minute decisions and candle-based paper fills. Same-day reconstruction can differ from executable prices.
- Options entries require valid fresh depth and remain subject to the 60-second limit. Growth and F1 use shared WebSocket packets with a separate candle accumulator and rate-limited history reads for warmup and repair. Monitor BankNIFTY as well as NIFTY. An incomplete scan is unresolved.
- The account owner stores Final E in active_positions.json, final_e.json and trade_journal.csv, Growth in growth.json and F1 in hybrid_position.json, futures_state.json and futures_journal.csv under data. hybrid_spot.csv is the F1 input history. The turnover and original Final E reports retain their component scope. The old shadow ledger cannot initiate entries.

## Daily reconciliation

On trading days the independent reconciliation workflow is scheduled at 15:48 IST. The closing clock also dispatches it. The workflow serializes attempts and checks for a dated Telegram delivery artifact. A manual run after 15:35 IST uses the same checks. A failed push is never forced.

Replay uses the last main-branch snapshot before 09:15 IST, completed broker candles, paper positions and actual recorded exits. It compares 39 option windows and the F1 five-minute decisions. Candle signals are independent candidates. Full depth, manual pauses, protection marks and within-minute ordering may be unavailable. Investigate discrepancies against archived orders before making any correction. Missing rows, contract changes and incomplete opening state require review. Only a matching F1 replay may update its two candle files, cursor and summary mark. Never import replay trades into the forward journals.

## Feed recovery

Each cloud session uses one Upstox full-feed socket. It resubscribes indices and held contracts before the rest of the grid after a disconnect. Execution still requires a fresh executable book. The history worker can fill missing completed NIFTY index minutes from rate-limited broker history. It cannot invent option prices or replay orders. An incomplete transfer needs the original digest, matching WS overlap and continuous coverage before scans can resume. A damaged checkpoint or an unverified position transfer requires investigation. The watchdog and alerts do not guarantee exchange availability.

## Cutover after approval

1. Check both repositories for more recent code, pending journal writes, open trades and active runners. Arrange the switch between sessions. Retire the standalone NF-OP trading schedule and its external triggers with the owner's permission. Stop if any competing writer is active.
2. Fetch both main branches. Incorporate the latest ANT changes without overwriting its state. From this checkout run `python tools/import_nine.py ../NF-OP cloud/main` to inspect the source and repeat with `--stage-local` to copy the final settled snapshot. Confirm the source remote name and hash. This one-time tool rejects local ledger drift from its manifest. Do not repeat the import after unified trading begins.
3. Compare open contracts, quantities, dates, stops, P&L, pending exits and F1 cursor with the source. Check the ANT Telegram and Upstox Analytics credentials are the intended account. Keep the original histories and never seed historical simulation returns into the bot.
4. Run `python -m unittest discover -s tests -v`. The optional real-chain test uses the local scratch research archive. The standalone `python live_paper_trader.py --replay` command is a P1–P4 diagnostic only. Verify GitHub Actions in verify_only mode after publication. Check the deployed commit and confirm a single owner before the next session.
5. Verify opening bids for every held option, F1 cursor, all 26 Final E and 13 Growth decisions, handover hashes, closing positions, alerts and account totals. A stock market holiday, delayed job or feed outage can still cause gaps. Never manufacture missed fills.

## Monitoring and recovery

Use /status, /strategies, /nifty, /banknifty, /futures, /scans, /health, /journal, /trades and /download on the ANT Telegram account. The combined display shows realized equity. Marks are listed separately. Downloads contain one CSV of forward exits for each portfolio. The Growth scan list uses signal minute timestamps. Buffer's 15:14 candle is evaluated at 15:15.

An ambiguous transfer or missing ledger needs reconciliation. Preserve both Actions artifacts and the latest main commit. Identify the last confirmed owner and check the open positions, closed trade IDs and cursors before restarting. STOP_PAPER pauses new options entries. It is not a global futures stop. Never start both scheduled systems for the same positions.

## Telegram performance comparison

Use 🎯 Expected vs Actual or /performance. The first figure is paper performance and the second is the historical reference. /strategies still shows lifetime figures. /status covers open positions.

The report counts scheduled trading days through the last completed 15:30 IST close, including days without trades, starting 28 December 2026 (first session after B deployment). It uses the same realized ledger as the dashboard. An exit counts on its booking date even if the position predates B. F1 roll exits count separately in the paper ledger. Missed scans, missing records and late reconciliation may affect the comparison. Check /health alongside it.

The frozen reference in src/performance.py comes from NF-OP outputs/abcd_study/Metrics.csv (SHA256 3442284436ef38dc2e846e84c7b7b5ff42521ee7188e6a1e5564fb9a99035f70), filtered to B, Compound, Base, window 2025-11-14 through 2026-06-30. All nine share 153 sessions with no missing F1 sessions. Starting pools total INR 525,000. The archive reports INR 300,473.118642 net, 97 wins in 188 trades. Refresh the snapshot and comparison start if the strategy configuration changes.

Historical pace equals historical net times completed paper sessions divided by 153. This linear average smooths a compounded path and cannot predict its sequence of gains or drawdowns. Win rates and counts use the full respective samples. Different sizing paths, rollover grouping, carry-ins and small samples can distort comparisons. Buffer has only two historical trades.

### Execution checks

The paper runner waits for a fresh full-size book. For a scheduled option sale in the first five seconds after 09:15 IST, it retries if the available full-size bid is over 3% below the best ask. It accepts the next valid full-size book after that interval even when the spread stays wide. Protective exits bypass the spread wait. A fill is never guaranteed. A delayed exit can be worse. The 60-second entry deadline is unchanged.

Upstox supplies live depth. After 09:16 a background Angel request checks the first completed candle of carried options when the reserve is available. A confirmed opening stop breach can latch a pending sale, which still needs fresh depth. The opening low is never a fill price. Session artifacts named `held-depth-*` retain accepted depth updates and available trade observations for 30 days. These snapshots cannot reconstruct exchange ticks missed during a disconnect. Check the runner log for incomplete archives. A quiet minute requires turnover evidence. Missing data remains unverified.

At expiry the runner subscribes to the replacement future ahead of time. An isolated P1–P4 history error does not disable F1 after a verified transfer. An unsafe handover, stale F1 cursor, kill switch, missing margin or unavailable replacement book blocks new exposure. Confirm both legs in the journal. A close alone leaves F1 flat.

The after-close report compares option entry prices against signal references on trades closed that day, before fees and with actual size. This includes market movement and spread. F1 compares quoted net P&L with the journal model for exits with paired depth. Positive differences mean better option fills or higher F1 quoted P&L. Missing comparisons are excluded and coverage is shown. These numbers do not restate the ledger.
