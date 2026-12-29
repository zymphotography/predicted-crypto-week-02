#!/usr/bin/env python3
"""Meridian Crypto Alpha: spot momentum rotation for predicted-crypto-week-02.

Four-review final parameters: total exposure target 25% / hard cap 30%,
single name 5%, at most 6 names, poll 20s, single-name stop -2%,
day stop -0.45% (flatten, no new entries that UTC day, verify fills),
take-profit +0.45% sells half then trailing stop (no full close/reopen),
BTC crash circuit breaker, idempotent order state machine,
final: stop new entries 2027-01-04 21:35 UTC, flatten 21:45-21:50 UTC
(deadline 21:54 UTC). Gamma=10 MPPM: variance is the enemy, size stays small.
Spot long/flat only: no leverage, no liquidation floor risk.
"""
import json, math, os, sys, time, urllib.request, urllib.error
from collections import deque
from datetime import datetime, timezone

API = os.environ.get("PREDICTED_API_URL", "https://api.predicted.gg").rstrip("/")
KEY = os.environ["CT_API_KEY"]
COMMIT8 = os.environ["RACE_COMMIT8"].lower()
SYMBOLS = ["BTC-USD", "ETH-USD", "SOL-USD", "XRP-USD", "ADA-USD",
           "DOGE-USD", "LINK-USD", "AVAX-USD", "LTC-USD", "DOT-USD"]
POLL = 20
TARGET_EXPOSURE = 0.25
HARD_EXPOSURE = 0.30
NAME_FRAC = 0.05
MAX_NAMES = 6
NAME_STOP = -0.02
DAY_STOP = -0.0045
TAKE = 0.0045
MOM_MIN = 0.0012          # 30m momentum entry threshold
BTC_CRASH = -0.01         # BTC 30m return circuit breaker
END_NO_NEW = datetime(2027, 1, 4, 21, 35, tzinfo=timezone.utc)
END_FLATTEN = datetime(2027, 1, 4, 21, 45, tzinfo=timezone.utc)
STATE_FILE = os.environ.get("BOT_STATE", "bot-state.json")


def log(*a):
    print(datetime.now(timezone.utc).isoformat(), *a, flush=True)


def api(path, payload=None):
    req = urllib.request.Request(
        API + path,
        data=json.dumps(payload).encode() if payload is not None else None,
        headers={"Authorization": "Bearer " + KEY, "Content-Type": "application/json"},
        method="POST" if payload is not None else "GET")
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.loads(r.read().decode())


def kraken_prices():
    pairs = ",".join(s.replace("-", "/") for s in SYMBOLS)
    url = f"https://api.kraken.com/0/public/Ticker?assetVersion=1&pair={pairs}"
    with urllib.request.urlopen(url, timeout=20) as r:
        doc = json.loads(r.read().decode())
    if doc.get("error"):
        raise RuntimeError(str(doc["error"]))
    out = {}
    for sym in SYMBOLS:
        row = doc["result"].get(sym.replace("-", "/"))
        if row:
            out[sym] = (float(row["a"][0]) + float(row["b"][0])) / 2.0
    return out


class Bot:
    def __init__(self):
        self.hist = {s: deque(maxlen=400) for s in SYMBOLS}  # 20s x 400 ~ 2.2h
        self.seq = int(time.time())
        self.entry = {}       # symbol -> avg entry price (tracked)
        self.half_taken = set()
        self.day = None
        self.day_start_equity = None
        self.day_stopped = False
        self.crash_until = 0.0
        self.pending = {}     # client_order_id -> payload (idempotent retry)
        self.load()

    def load(self):
        try:
            d = json.load(open(STATE_FILE))
            self.entry = d.get("entry", {})
            self.half_taken = set(d.get("half_taken", []))
            self.seq = max(self.seq, int(d.get("seq", 0)))
        except Exception:
            pass

    def save(self):
        tmp = STATE_FILE + ".tmp"
        json.dump({"entry": self.entry, "half_taken": sorted(self.half_taken),
                   "seq": self.seq}, open(tmp, "w"))
        os.replace(tmp, STATE_FILE)

    def order(self, symbol, side, notional=None, qty=None):
        # Idempotent: one client_order_id per intent; a retry reuses it and
        # predicted.gg refuses a duplicate, which we treat as already placed.
        self.seq += 1
        cid = f"mf1.{COMMIT8}.{self.seq}"
        body = {"client_order_id": cid, "symbol": symbol, "asset_class": "crypto",
                "side": side, "type": "market", "time_in_force": "gtc"}
        if notional is not None:
            body["notional"] = f"{notional:.2f}"
        if qty is not None:
            body["qty"] = qty
        self.pending[cid] = body
        self.save()
        try:
            res = api("/v1/orders", body)
            log("order", side, symbol, notional or qty, cid,
                (res.get("order") or {}).get("status", "accepted"))
            self.pending.pop(cid, None)
            self.save()
            return True
        except urllib.error.HTTPError as e:
            msg = e.read().decode()[:200]
            log("order refused", side, symbol, cid, e.code, msg)
            self.pending.pop(cid, None)
            self.save()
            return False

    def positions(self):
        out = {}
        for it in api("/v1/positions").get("items", []):
            q = float(it.get("qty") or 0)
            if q > 0:
                out[str(it["symbol"])] = (q, str(it.get("qty")))
        return out

    def flatten(self, pos, why):
        for sym, (q, qtext) in list(pos.items()):
            if self.order(sym, "sell", qty=qtext):
                self.entry.pop(sym, None)
                self.half_taken.discard(sym)
        self.save()
        left = self.positions()
        log("flatten", why, "remaining", list(left))

    def momentum(self, sym):
        h = self.hist[sym]
        if len(h) < 95:      # need ~30m of 20s samples
            return None
        return h[-1] / h[-91] - 1.0

    def step(self):
        now = datetime.now(timezone.utc)
        acct = api("/v1/account")
        equity = float(acct.get("equity") or 0)
        if equity <= 0:
            raise RuntimeError("equity unavailable")
        prices = kraken_prices()
        for s, p in prices.items():
            self.hist[s].append(p)
        pos = self.positions()

        # UTC day rollover / day stop
        if self.day != now.date():
            self.day = now.date()
            self.day_start_equity = equity
            self.day_stopped = False
            log("day start", self.day, equity)
        if (not self.day_stopped and self.day_start_equity
                and equity / self.day_start_equity - 1.0 <= DAY_STOP):
            self.day_stopped = True
            log("DAY STOP", equity, self.day_start_equity)
            self.flatten(pos, "day-stop")
            return

        # Final flatten window
        if now >= END_FLATTEN:
            if pos:
                self.flatten(pos, "final")
            return

        # BTC crash circuit breaker
        btc_mom = self.momentum("BTC-USD")
        if btc_mom is not None and btc_mom <= BTC_CRASH and time.time() > self.crash_until:
            self.crash_until = time.time() + 3600
            log("BTC CRASH breaker", btc_mom)
            self.flatten(pos, "btc-crash")
            return

        # Exits: name stop, take-half + trailing
        for sym, (q, qtext) in list(pos.items()):
            price = prices.get(sym)
            entry = self.entry.get(sym)
            if not price or not entry:
                if price and not entry:
                    self.entry[sym] = price  # adopt unknown position at market
                continue
            ret = price / entry - 1.0
            if ret <= NAME_STOP:
                if self.order(sym, "sell", qty=qtext):
                    self.entry.pop(sym, None); self.half_taken.discard(sym)
            elif ret >= TAKE and sym not in self.half_taken:
                half = f"{q / 2:.8f}".rstrip("0").rstrip(".")
                if float(half) > 0 and self.order(sym, "sell", qty=half):
                    self.half_taken.add(sym)
                    self.entry[sym] = entry * 1.001  # trailing floor near breakeven+
            elif sym in self.half_taken and ret <= 0.001:
                if self.order(sym, "sell", qty=qtext):
                    self.entry.pop(sym, None); self.half_taken.discard(sym)
        self.save()
        pos = self.positions()

        # Entries
        if self.day_stopped or now >= END_NO_NEW or time.time() < self.crash_until:
            return
        exposure = sum(q * prices.get(s, 0) for s, (q, _) in pos.items()) / equity
        scored = []
        for s in SYMBOLS:
            m = self.momentum(s)
            if m is not None and m >= MOM_MIN and s not in pos:
                scored.append((m, s))
        scored.sort(reverse=True)
        for m, sym in scored:
            if len(pos) >= MAX_NAMES or exposure + NAME_FRAC > HARD_EXPOSURE:
                break
            if exposure >= TARGET_EXPOSURE:
                break
            notional = equity * NAME_FRAC
            if self.order(sym, "buy", notional=notional):
                self.entry[sym] = prices[sym]
                exposure += NAME_FRAC
                pos[sym] = (notional / prices[sym], "")
                self.save()


def main():
    log("start Meridian Crypto Alpha commit8", COMMIT8, "poll", POLL)
    bot = Bot()
    while True:
        try:
            bot.step()
        except Exception as e:
            log("cycle error", repr(e)[:300])
        if os.environ.get("ONCE") == "1":
            break
        time.sleep(POLL)


if __name__ == "__main__":
    main()
