# NF-OP-ANT paper session ownership

Use only the main branch of don9116969-cmd/NF-OP-ANT. Both lanes require
TRADING_MODE=PAPER and ALLOW_REAL_ORDERS=0. A manual verification uses
`gh workflow run trading_bot.yml --ref main -f verify_only=true`. Omitting
that input can claim a trading session. Keep deployments outside trading hours.

## Expected sequence in IST

- The 12:23 dispatch starts a separate serialized lane. From 12:30 the reader
  subscribes to held books, warms index histories, and checks five sealed
  futures candles. It cannot run strategy engines or poll Telegram.
- From 13:02 the owner checks readiness between five-minute decisions.
  Readiness expires in 20 seconds and is bound to the commit, owner,
  held tokens and current minute. The owner checks the F1 cursor and
  outstanding work again before stopping writers. A failed readiness
  check leaves the morning owner responsible. A hosted job has a hard
  deadline, so an outage can still interrupt coverage.
- A single fast-forward commit assigns the next owner and publishes journal,
  risk, candle and position checkpoints. A contested push must never be
  forced. During publication the standby records ticks but cannot place
  paper fills. Stops triggered in the buffer require fresh executable prices.
- After release, the outgoing workflow only checks the incoming scanner's
  heartbeat. A verification failure never authorizes the old job to trade.
  Inspect the current marker, run attempt, quote gaps and journal before
  restarting. A recovery following an unexpected owner death conservatively
  suspends new risk while supervising restored positions. Never remove the
  ownership marker to resolve an ambiguous transfer.

## Reading the evidence

The closing checks cover 26 P1–P4 windows, 13 additional options windows
and 75 F1 boundaries. An absent F1 timestamp is unverified. A catch-up can
advance several bars at once. Timestamps measure processing, not fills.
The F1 model journal remains distinct from quoted_net_pnl, which requires
full displayed depth on both observations. The quote comparison cannot
establish exchange execution. Rollover uses fresh full-size depth in the
unified runtime. A stale decision or missing replacement can allow only
the expiry exit. Both broker outages and interrupted Git pushes can still
require manual review. There is no remote transactional database.

The verification workflow replays 29 December 2026 from a pinned archive in
a temporary directory. It checks sealed history recovery independently of
the live WebSocket handshake. Neither check simulates a full market day.
