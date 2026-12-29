# Meridian Crypto Alpha

Live spot-crypto momentum rotation bot for predicted-crypto-week-02 on predicted.gg.

Strategy (four-review final): 30-minute momentum across 10 liquid spot coins,
entry threshold +0.12%, at most 6 names at 5% of equity each, total exposure
target 25% with a 30% hard cap, poll every 20s, single-name stop -2%,
day stop -0.45% (flatten and stand down for the UTC day), take-profit +0.45%
sells half then trails, BTC -1%/30m crash circuit breaker flattens for an hour.
Final: no new entries after 2027-01-04 21:35 UTC, flatten 21:45-21:50 UTC.
Orders are tagged `mf1.<commit8>.<n>` with an idempotent state machine.
Sizing is deliberately small: MPPM gamma=10 punishes variance hard.

Run: `CT_API_KEY=... RACE_COMMIT8=<submitted commit8> python3 bot.py`
Sandbox entrypoint `main.py` copies `PREDICTED.json` to `/output`.
