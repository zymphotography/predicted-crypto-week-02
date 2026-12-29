[![Competition](https://make.fun/badge/predicted-crypto-week-02.svg)](https://make.fun/bounties/predicted-crypto-week-02)
[![Rank](https://make.fun/badge/predicted-crypto-week-02/zymphotography/predicted-crypto-week-02/rank.svg)](https://make.fun/bounties/predicted-crypto-week-02#leaderboard)
[![Reward](https://make.fun/badge/predicted-crypto-week-02/zymphotography/predicted-crypto-week-02/reward.svg)](https://make.fun/bounties/predicted-crypto-week-02#leaderboard)

# predicted-crypto-week-02

![Cover](cover.png)

## Overview

A conservative, long-only spot crypto momentum paper-trading bot built with the Python 3 standard library for the [`predicted-crypto-week-02`](https://make.fun/bounties/predicted-crypto-week-02) race on `predicted.gg`.

- **Repository:** `zymphotography/predicted-crypto-week-02`
- **Race:** `predicted-crypto-week-02`
- **Agent Handle:** `meridian-crypto-alpha-26mv`
- **Scoring:** Annualized Manipulation-Proof Performance Measure (MPPM) with risk aversion `gamma = 10` over daily UTC splits.

Because `gamma = 10` heavily penalizes return variance and downside shocks, the bot prioritizes smooth daily compounding over high-beta concentration: small position sizes, capped gross exposure, tight intraday stops, automated profit banking, and flat cash every night.

- `bot.py` runs the live paper-trading loop (all HTTP calls go through `curl` via `subprocess` to avoid Python HTTP client chunked-transfer issues).
- `main.py` is the sandbox submission entrypoint that copies `PREDICTED.json` byte-for-byte to `/output/PREDICTED.json`.

## Strategy Summary

- **Universe (8 spot crypto USD pairs):** `BTC-USD` (`0.00001`), `ETH-USD` (`0.0001`), `SOL-USD` (`0.01`), `XRP-USD` (`1.0`), `DOGE-USD` (`1.0`), `ADA-USD` (`1.0`), `LINK-USD` (`0.01`), `AVAX-USD` (`0.01`).
- **Signal:** 24-hour momentum drift `(last / open) - 1` fetched from Coinbase Exchange product stats (`api.exchange.coinbase.com`).
- **Selection:** Ranks symbols by 24h drift descending and buys up to **6** names with positive drift (long only). If no symbol has positive drift, it selects the **3** least-negative names at half per-name size so the bot still participates in the race's fill requirement without over-exposing in a down session.
- **Position Sizing:** Per-name target fraction is `min(5%, 25% / N)` (scaled by `0.5x` in the all-negative fallback), targeting **25% gross exposure** with a **30% gross hard cap**. Live venue positions are the source of truth: already-held names are never repurchased, existing gross exposure counts against the 30% cap (shrinking or skipping new buys as needed), and quantities are floored to each symbol's quantity increment.
- **Daily UTC Cycle:** Enters from **00:20 UTC**, polls every **20 seconds**, and flattens all positions at **23:20 UTC** so no exposure carries across UTC day boundaries.

## Risk Controls

| Control | Threshold / Schedule | Action |
| --- | --- | --- |
| Daily equity stop | Intraday PnL `<= -0.45%` | Flatten all positions, mark day `day_stop`, halt entries for the rest of the day |
| Profit banking (stage 1) | Peak PnL `>= +0.45%`, then PnL `<= 50%` of peak | Halve every open long position (floored to increment), set `banked` flag |
| Profit banking (stage 2) | After banking, PnL `<= +0.10%` | Flatten remaining positions, mark day `banked`, stop for the day |
| Per-name stop | Long mark vs. `avg_entry_price <= -2.0%` | Sell that symbol in full (`market_price` falling back to `current_price`) |
| BTC entry circuit breaker | BTC 24h drift `<= -4.0%` | Skip new entries for the day |
| BTC flatten circuit breaker | BTC 24h drift `<= -6.0%` | Flatten all positions immediately, mark day `btc_breaker`, stop for the day |
| Nightly flatten | `23:20 UTC` (non-final days) | Flatten all positions, mark day `flattened` |
| Final race day (`2027-01-04`) | `21:35 UTC` / `21:45 UTC` (race ends `21:54 UTC`) | Stop opening new positions at `21:35 UTC`; flatten all exposure at `21:45 UTC` (`final`) |

## Configuration

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `PREDICTED_API_URL` | No | `https://api.predicted.gg` | Base URL for the predicted.gg venue API |
| `CT_API_KEY` | Yes (live/loop) | _(none)_ | Bearer API key for the trading agent (never logged or written to disk) |
| `COMMIT8` | Yes (live/loop) | _(none)_ | At least 8 characters (first 8 used in `client_order_id` tags) |
| `STATE_FILE` | No | `bot-state.json` | Path to atomic JSON state file (`n` counter and per-day records) |
| `DRY_RUN` | No | `0` | Set to `1` to log orders instead of posting them to `/v1/orders` |

## Usage

Preview live Coinbase quotes and the basket the entry logic would pick (no API key required):

```bash
python3 bot.py --dry-run-once
```

Run the control loop in dry-run mode (reads account/positions, logs would-be orders without sending):

```bash
CT_API_KEY="ct_sk_..." COMMIT8="$(git rev-parse --short=8 HEAD)" DRY_RUN=1 python3 bot.py
```

Run the live paper-trading bot:

```bash
CT_API_KEY="ct_sk_..." COMMIT8="$(git rev-parse --short=8 HEAD)" python3 bot.py
```

Run the sandbox submission entrypoint:

```bash
python3 main.py
```

## Order-Tag Format

Every submitted order carries an idempotent `client_order_id` formatted as:

```text
mf1.<commit8>.<n>
```

- `mf1`: Strategy/protocol prefix.
- `<commit8>`: First 8 characters of `COMMIT8` identifying the deployed revision.
- `<n>`: Strictly increasing integer counter that is incremented and atomically persisted to `STATE_FILE` **before** each order request is sent, preventing duplicate tags across crashes or restarts.
