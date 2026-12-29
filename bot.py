"""Conservative long-only spot crypto momentum bot for predicted.gg.

Strategy overview
-----------------
This bot paper-trades the ``predicted-crypto-week-02`` make.fun race on
``predicted.gg`` using a long-only spot momentum approach across eight major
USD crypto pairs (BTC, ETH, SOL, XRP, DOGE, ADA, LINK, AVAX). Rather than
betting aggressively on single-name breakouts, it diversifies across at most
six names, caps each position at 5% of equity, and aims for 25% gross exposure
(with a 30% hard ceiling).

Risk philosophy
---------------
Race scoring uses annualized Manipulation-Proof Performance Measure (MPPM)
with risk aversion ``gamma = 10`` evaluated over daily UTC splits. At
``gamma = 10``, return variance and sharp drawdowns are penalized heavily,
meaning steady, low-volatility compounding dominates high-beta swings. Every
risk parameter reflects that objective:
- Modest exposure: 5% max per asset, 25% target gross, 30% hard gross cap.
- Tight downside stops: -0.45% daily equity stop and -2% per-name stop.
- Profit protection: intraday profit banking arms once daily equity reaches
  +0.45% above the day's baseline.
- Market regime breakers: BTC 24h drift below -4% halts new entries; drift
  below -6% triggers an immediate portfolio flatten.

Daily UTC cycle and race close
------------------------------
To avoid overnight gap exposure across daily UTC scoring boundaries, the bot
operates on a strict UTC intraday rhythm, polling every 20 seconds:
- 00:20 UTC: entry window opens for the new UTC trading day.
- 23:20 UTC: nightly flatten closes all open positions back to cash.
- Final day (2027-01-04 UTC): the race concludes at 21:54 UTC, so new entries
  cease at 21:35 UTC and all exposure is flattened between 21:45 and 21:50 UTC.

Transport note
--------------
All HTTP calls are executed via the ``curl`` CLI through ``subprocess`` rather
than Python's built-in HTTP client, avoiding chunked transfer-encoding
mishandling observed on venue responses.
"""

from __future__ import annotations

from datetime import date, datetime, time, timezone
from decimal import Decimal, InvalidOperation, ROUND_DOWN
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time as time_mod
from typing import Any
from urllib.parse import quote


# ---------------------------------------------------------------------------
# Environment configuration
# ---------------------------------------------------------------------------

PREDICTED_API_URL: str = (
    os.environ.get("PREDICTED_API_URL") or "https://api.predicted.gg"
).strip().rstrip("/")

# Agent authentication secret: read from environment only; never log or persist.
CT_API_KEY: str = os.environ.get("CT_API_KEY", "").strip()

COMMIT8: str = os.environ.get("COMMIT8", "").strip()[:8]

STATE_FILE: Path = Path(
    (os.environ.get("STATE_FILE") or "bot-state.json").strip() or "bot-state.json"
)

DRY_RUN: bool = os.environ.get("DRY_RUN", "").strip() == "1"


# ---------------------------------------------------------------------------
# Trading universe: venue symbol -> (Coinbase product id, quantity increment)
# ---------------------------------------------------------------------------

UNIVERSE: dict[str, tuple[str, float]] = {
    "BTC-USD": ("BTC-USD", 0.00001),
    "ETH-USD": ("ETH-USD", 0.0001),
    "SOL-USD": ("SOL-USD", 0.01),
    "XRP-USD": ("XRP-USD", 1.0),
    "DOGE-USD": ("DOGE-USD", 1.0),
    "ADA-USD": ("ADA-USD", 1.0),
    "LINK-USD": ("LINK-USD", 0.01),
    "AVAX-USD": ("AVAX-USD", 0.01),
}


# ---------------------------------------------------------------------------
# Strategy & risk constants
# ---------------------------------------------------------------------------

MAX_PICKS: int = 6
FALLBACK_NEG_PICKS: int = 3
FALLBACK_SIZE_SCALE: float = 0.5
MAX_PER_NAME_PCT: float = 0.05
TARGET_GROSS_PCT: float = 0.25
HARD_GROSS_CAP_PCT: float = 0.30

DAY_STOP_PCT: float = -0.0045
PER_NAME_STOP_PCT: float = -0.02
PROFIT_BANK_ARM_PCT: float = 0.0045
PROFIT_BANK_GIVEBACK_RATIO: float = 0.5
PROFIT_BANK_FLOOR_PCT: float = 0.0010

ENTRY_START_UTC: time = time(0, 20)
NIGHTLY_FLATTEN_UTC: time = time(23, 20)
POLL_INTERVAL_SECONDS: int = 20

BTC_ENTRY_BREAKER_DRIFT: float = -0.04
BTC_FLATTEN_BREAKER_DRIFT: float = -0.06

FINAL_DAY_UTC: date = date(2027, 1, 4)
FINAL_LAST_ENTRY_UTC: time = time(21, 35)
FINAL_FLATTEN_UTC: time = time(21, 45)

RETRY_SLEEP_SECONDS: int = 120
OUTER_SLEEP_SECONDS: int = 300


# ---------------------------------------------------------------------------
# External transport settings
# ---------------------------------------------------------------------------

COINBASE_API_URL: str = "https://api.exchange.coinbase.com"
VENUE_HTTP_TIMEOUT_SECONDS: int = 30
QUOTE_HTTP_TIMEOUT_SECONDS: int = 20
HTTP_USER_AGENT: str = "predicted-crypto-bot/1.0"


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


class HttpTransportError(RuntimeError):
    """Raised when an HTTP request via curl fails or returns an invalid response."""


class VenueAPIError(HttpTransportError):
    """Raised when the predicted.gg venue rejects or fails an API call."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        code: str | None = None,
        payload: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.payload = payload


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------


def log(message: str) -> None:
    """Print a message prefixed with the current UTC ISO-8601 timestamp."""
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"{ts} {message}", flush=True)


# ---------------------------------------------------------------------------
# Curl-based HTTP transport
# ---------------------------------------------------------------------------


def _redact_secret(text: str) -> str:
    """Remove CT_API_KEY from any diagnostic text before raising or logging."""
    if CT_API_KEY and CT_API_KEY in text:
        return text.replace(CT_API_KEY, "[REDACTED]")
    return text


def _curl_request(
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    payload: Any | None = None,
    timeout_seconds: int = VENUE_HTTP_TIMEOUT_SECONDS,
) -> tuple[int, str]:
    """Execute an HTTP request via the curl CLI and return ``(status_code, body)``.

    Uses raw UTF-8 byte streams and passes request bodies on stdin so JSON
    payloads never go through shell quoting or OS command-line length limits.
    """
    http_method = method.upper()
    cmd: list[str] = [
        "curl",
        "-sS",
        "-X",
        http_method,
        "--max-time",
        str(timeout_seconds),
        "--connect-timeout",
        str(min(10, timeout_seconds)),
        "-w",
        "\n%{http_code}",
    ]

    if headers:
        for name, value in headers.items():
            cmd.extend(["-H", f"{name}: {value}"])

    body_bytes: bytes | None = None
    if payload is not None:
        body_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        cmd.extend(["--data-binary", "@-"])

    cmd.append(url)

    try:
        proc = subprocess.run(
            cmd,
            input=body_bytes,
            capture_output=True,
            timeout=timeout_seconds + 5,
            check=False,
        )
    except FileNotFoundError as exc:
        raise HttpTransportError("curl executable not found in PATH") from exc
    except subprocess.TimeoutExpired as exc:
        raise HttpTransportError(
            f"curl timed out after {timeout_seconds}s for {http_method} {url}"
        ) from exc
    except OSError as exc:
        raise HttpTransportError(
            f"failed to invoke curl for {http_method} {url}: {_redact_secret(str(exc))}"
        ) from exc

    if proc.returncode != 0:
        stderr_text = _redact_secret(
            proc.stderr.decode("utf-8", errors="replace").strip()
        )
        detail = stderr_text or "no stderr output"
        raise HttpTransportError(
            f"curl failed (exit {proc.returncode}) for {http_method} {url}: {detail}"
        )

    raw_stdout = proc.stdout.decode("utf-8", errors="replace")
    if "\n" not in raw_stdout:
        raise HttpTransportError(
            f"malformed curl output (missing status code) for {http_method} {url}"
        )

    body_text, status_text = raw_stdout.rsplit("\n", 1)
    try:
        status_code = int(status_text.strip())
    except ValueError as exc:
        raise HttpTransportError(
            f"invalid HTTP status code {status_text!r} for {http_method} {url}"
        ) from exc

    if not (100 <= status_code <= 599):
        raise HttpTransportError(
            f"out-of-range HTTP status code {status_code} for {http_method} {url}"
        )

    return status_code, body_text


def venue_request(
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
) -> Any:
    """Call the predicted.gg venue API over curl with Bearer auth and JSON.

    Raises ``VenueAPIError`` on missing credentials, curl failure, non-JSON
    responses, HTTP error status codes, or venue error payloads (any JSON
    object containing a ``code`` field without an ``order`` field).
    """
    if not CT_API_KEY:
        raise VenueAPIError("CT_API_KEY environment variable is not set")

    http_method = method.upper()
    clean_path = "/" + path.lstrip("/")
    url = f"{PREDICTED_API_URL}{clean_path}"
    headers = {
        "Authorization": f"Bearer {CT_API_KEY}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }

    try:
        status_code, body_text = _curl_request(
            http_method,
            url,
            headers=headers,
            payload=payload,
            timeout_seconds=VENUE_HTTP_TIMEOUT_SECONDS,
        )
    except HttpTransportError as exc:
        raise VenueAPIError(str(exc)) from exc

    stripped = body_text.strip()
    if not stripped:
        raise VenueAPIError(
            f"Venue returned empty body (HTTP {status_code}) on {http_method} {clean_path}",
            status_code=status_code,
        )

    try:
        data = json.loads(stripped)
    except json.JSONDecodeError as exc:
        snippet = _redact_secret(stripped[:200])
        raise VenueAPIError(
            f"Venue returned invalid JSON (HTTP {status_code}) on {http_method} {clean_path}: {snippet}",
            status_code=status_code,
        ) from exc

    if data is None:
        raise VenueAPIError(
            f"Venue returned JSON null (HTTP {status_code}) on {http_method} {clean_path}",
            status_code=status_code,
        )

    if isinstance(data, dict) and "code" in data and "order" not in data:
        code = str(data.get("code"))
        detail = (
            data.get("message")
            or data.get("error")
            or data.get("detail")
            or ""
        )
        suffix = f": {_redact_secret(str(detail))}" if detail else ""
        raise VenueAPIError(
            f"Venue error on {http_method} {clean_path} (HTTP {status_code}, code={code}){suffix}",
            status_code=status_code,
            code=code,
            payload=data,
        )

    if status_code >= 400:
        snippet = _redact_secret(stripped[:200])
        raise VenueAPIError(
            f"Venue HTTP {status_code} on {http_method} {clean_path}: {snippet}",
            status_code=status_code,
            payload=data if isinstance(data, dict) else None,
        )

    return data


def fetch_coinbase_quote(product_id: str) -> tuple[float, float]:
    """Fetch 24h stats from Coinbase Exchange and return ``(last_price, drift_24h)``.

    ``drift_24h`` is computed as ``(last / open) - 1``.
    """
    clean_id = product_id.strip()
    if not clean_id:
        raise ValueError("product_id must be a non-empty string")

    url = f"{COINBASE_API_URL}/products/{quote(clean_id, safe='-')}/stats"
    headers = {
        "Accept": "application/json",
        "User-Agent": HTTP_USER_AGENT,
    }
    status_code, body_text = _curl_request(
        "GET",
        url,
        headers=headers,
        timeout_seconds=QUOTE_HTTP_TIMEOUT_SECONDS,
    )

    if status_code >= 400:
        raise HttpTransportError(
            f"Coinbase stats HTTP {status_code} for {clean_id}: {body_text.strip()[:200]}"
        )

    try:
        data = json.loads(body_text)
    except json.JSONDecodeError as exc:
        raise HttpTransportError(
            f"Coinbase stats returned invalid JSON for {clean_id}: {body_text.strip()[:200]}"
        ) from exc

    if not isinstance(data, dict) or "last" not in data or "open" not in data:
        raise HttpTransportError(
            f"Coinbase stats missing 'last' or 'open' for {clean_id}: {data!r}"
        )

    try:
        last_price = float(data["last"])
        open_price = float(data["open"])
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"Coinbase stats non-numeric prices for {clean_id}: "
            f"last={data.get('last')!r}, open={data.get('open')!r}"
        ) from exc

    if not (math.isfinite(last_price) and math.isfinite(open_price)):
        raise ValueError(
            f"Coinbase stats non-finite prices for {clean_id}: "
            f"last={last_price!r}, open={open_price!r}"
        )
    if last_price <= 0.0 or open_price <= 0.0:
        raise ValueError(
            f"Coinbase stats non-positive prices for {clean_id}: "
            f"last={last_price}, open={open_price}"
        )

    drift_24h = (last_price - open_price) / open_price
    return last_price, drift_24h


# ---------------------------------------------------------------------------
# State persistence
# ---------------------------------------------------------------------------


def default_state() -> dict[str, Any]:
    """Return a fresh persistent state dictionary."""
    return {"n": 0, "days": {}}


def load_state(path: str | Path | None = None) -> dict[str, Any]:
    """Load bot state from JSON, returning the default state if the file is absent."""
    state_path = Path(STATE_FILE if path is None else path)
    if not state_path.exists():
        return default_state()

    try:
        with state_path.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"State file {state_path} contains invalid JSON: {exc}"
        ) from exc

    if not isinstance(data, dict):
        raise ValueError(f"State file {state_path} must contain a JSON object")

    n_val = data.get("n", 0)
    if isinstance(n_val, bool) or not isinstance(n_val, int):
        raise ValueError(f"State field 'n' in {state_path} must be an integer")

    days_val = data.get("days", {})
    if not isinstance(days_val, dict):
        raise ValueError(f"State field 'days' in {state_path} must be a JSON object")

    data["n"] = n_val
    data["days"] = days_val
    return data


def save_state(state: dict[str, Any], path: str | Path | None = None) -> None:
    """Persist bot state atomically by writing a sibling temp file then replacing."""
    state_path = Path(STATE_FILE if path is None else path)
    state_path.parent.mkdir(parents=True, exist_ok=True)

    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=state_path.parent,
            prefix=f".{state_path.name}.",
            suffix=".tmp",
            delete=False,
        ) as tmp:
            tmp_path = Path(tmp.name)
            json.dump(state, tmp, indent=2, sort_keys=True)
            tmp.write("\n")
            tmp.flush()
            os.fsync(tmp.fileno())

        os.replace(tmp_path, state_path)
    except BaseException:
        if tmp_path is not None:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
        raise


# ---------------------------------------------------------------------------
# Quantity arithmetic & formatting
# ---------------------------------------------------------------------------


def _to_decimal(value: float | int | str | Decimal, label: str = "value") -> Decimal:
    """Convert a numeric value to a finite ``Decimal``."""
    if isinstance(value, bool):
        raise ValueError(f"{label} must be numeric, got bool {value!r}")
    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value).strip())
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError(f"Invalid {label}: {value!r}") from exc
    if not dec.is_finite():
        raise ValueError(f"Non-finite {label}: {value!r}")
    return dec


def format_qty(qty: float | int | str | Decimal) -> str:
    """Format a positive quantity as a plain decimal string with trailing zeros trimmed.

    Never emits scientific notation.
    """
    dec = _to_decimal(qty, "quantity")
    if dec <= 0:
        raise ValueError(f"Order quantity must be positive, got {qty!r}")
    text = format(dec.normalize(), "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text


def round_qty_down(
    qty: float | int | str | Decimal,
    increment: float | int | str | Decimal,
) -> Decimal:
    """Round a non-negative quantity down to a whole multiple of ``increment``."""
    dec_qty = _to_decimal(qty, "quantity")
    dec_inc = _to_decimal(increment, "increment")
    if dec_inc <= 0:
        raise ValueError(f"Quantity increment must be positive, got {increment!r}")
    if dec_qty <= 0:
        return Decimal("0")
    steps = (dec_qty / dec_inc).to_integral_value(rounding=ROUND_DOWN)
    return (steps * dec_inc).normalize()


def _position_signed_qty(pos: dict[str, Any]) -> Decimal:
    """Return signed position quantity (> 0 for long, < 0 for short)."""
    if "qty" not in pos or pos["qty"] is None:
        raise ValueError(f"Position record missing 'qty': {pos!r}")
    qty = _to_decimal(pos["qty"], "position qty")
    side = str(pos.get("side", "")).strip().lower()
    if side == "short" and qty > 0:
        return -qty
    if side == "long" and qty < 0:
        return abs(qty)
    return qty


# ---------------------------------------------------------------------------
# Account & order execution
# ---------------------------------------------------------------------------


def get_equity() -> float:
    """Fetch account details from GET /v1/account and return equity as a float."""
    data = venue_request("GET", "/v1/account")
    if not isinstance(data, dict) or "equity" not in data or data["equity"] is None:
        raise VenueAPIError(
            f"Venue /v1/account response missing 'equity' field: {data!r}",
            payload=data if isinstance(data, dict) else None,
        )
    try:
        equity = float(data["equity"])
    except (TypeError, ValueError) as exc:
        raise VenueAPIError(
            f"Venue /v1/account returned non-numeric equity {data.get('equity')!r}",
            payload=data,
        ) from exc
    if not math.isfinite(equity):
        raise VenueAPIError(
            f"Venue /v1/account returned non-finite equity {equity!r}",
            payload=data,
        )
    return equity


def get_positions() -> dict[str, dict[str, Any]]:
    """Fetch GET /v1/positions and return ``symbol -> position`` for non-zero qty."""
    data = venue_request("GET", "/v1/positions")
    if isinstance(data, list):
        items = data
    elif isinstance(data, dict) and isinstance(data.get("positions"), list):
        items = data["positions"]
    elif isinstance(data, dict) and isinstance(data.get("items"), list):
        items = data["items"]
    else:
        raise VenueAPIError(
            f"Venue /v1/positions returned unexpected shape: {type(data).__name__}",
            payload=data if isinstance(data, dict) else None,
        )

    positions: dict[str, dict[str, Any]] = {}
    for item in items:
        if not isinstance(item, dict):
            raise VenueAPIError(
                f"Venue /v1/positions contains non-object entry: {item!r}"
            )
        symbol = str(item.get("symbol", "")).strip().upper()
        if not symbol:
            raise VenueAPIError(
                f"Venue /v1/positions entry missing 'symbol': {item!r}"
            )
        try:
            qty = _to_decimal(item.get("qty"), f"{symbol} qty")
        except ValueError as exc:
            raise VenueAPIError(
                f"Venue /v1/positions entry for {symbol} has invalid qty: {item!r}"
            ) from exc
        if qty != 0:
            positions[symbol] = item
    return positions


def send_order(
    state: dict[str, Any],
    side: str,
    symbol: str,
    quantity: float | int | str | Decimal,
) -> dict[str, Any]:
    """Submit a market GTC crypto order with crash-safe idempotent client tagging.

    Increments and atomically persists ``state["n"]`` *before* submitting to
    ``POST /v1/orders`` so a process crash cannot reuse a ``client_order_id``.
    """
    order_side = side.strip().lower()
    if order_side not in ("buy", "sell"):
        raise ValueError(f"Order side must be 'buy' or 'sell', got {side!r}")

    order_symbol = symbol.strip().upper()
    if not order_symbol:
        raise ValueError("Order symbol must be a non-empty string")

    qty_str = format_qty(quantity)

    # Bump and persist the monotonic counter before transmitting any order.
    next_n = int(state.get("n", 0)) + 1
    state["n"] = next_n
    save_state(state)

    client_order_id = f"mf1.{COMMIT8}.{next_n}"
    order_body: dict[str, Any] = {
        "client_order_id": client_order_id,
        "symbol": order_symbol,
        "asset_class": "crypto",
        "side": order_side,
        "type": "market",
        "qty": qty_str,
        "time_in_force": "gtc",
    }

    if DRY_RUN:
        log(
            f"DRY_RUN ORDER tag={client_order_id} side={order_side} "
            f"symbol={order_symbol} qty={qty_str}"
        )
        return {
            "dry_run": True,
            "client_order_id": client_order_id,
            "symbol": order_symbol,
            "side": order_side,
            "qty": qty_str,
        }

    response = venue_request("POST", "/v1/orders", order_body)
    if not isinstance(response, dict) or not isinstance(response.get("order"), dict):
        raise VenueAPIError(
            f"Venue POST /v1/orders response missing 'order' object: {response!r}",
            payload=response if isinstance(response, dict) else None,
        )

    order = response["order"]
    status = order.get("status", "unknown")
    filled_qty = (
        order.get("filled_qty")
        if order.get("filled_qty") is not None
        else order.get("filledQty", order.get("filled_quantity", "0"))
    )
    log(
        f"ORDER tag={client_order_id} side={order_side} symbol={order_symbol} "
        f"qty={qty_str} status={status} filled_qty={filled_qty}"
    )
    return order


def flatten_positions(
    state: dict[str, Any],
    reason: str,
) -> dict[str, dict[str, Any]]:
    """Close every open position for its full quantity, then verify flat state.

    Errors on individual symbols are logged without aborting remaining closes.
    Returns any positions still open upon verification.
    """
    log(f"FLATTEN start reason={reason}")
    positions = get_positions()
    if not positions:
        log(f"FLATTEN complete (already flat) reason={reason}")
        return {}

    for symbol, pos in positions.items():
        try:
            signed_qty = _position_signed_qty(pos)
            if signed_qty == 0:
                continue
            close_side = "sell" if signed_qty > 0 else "buy"
            close_qty = abs(signed_qty)
            send_order(state, close_side, symbol, close_qty)
        except Exception as exc:
            log(f"FLATTEN ERROR symbol={symbol}: {exc}")

    try:
        remaining = get_positions()
    except Exception as exc:
        log(f"FLATTEN VERIFY ERROR failed to re-read positions: {exc}")
        return {}

    if remaining:
        for symbol, pos in remaining.items():
            log(
                f"FLATTEN VERIFY STILL OPEN symbol={symbol} "
                f"qty={pos.get('qty')} side={pos.get('side', 'unknown')}"
            )
    else:
        log(f"FLATTEN VERIFY OK all positions closed reason={reason}")
    return remaining


def halve_positions(state: dict[str, Any], reason: str) -> None:
    """Sell half of each open long position (floored to increment, skipping dust)."""
    log(f"HALVE start reason={reason}")
    positions = get_positions()
    if not positions:
        log(f"HALVE complete (no open positions) reason={reason}")
        return

    for symbol, pos in positions.items():
        try:
            signed_qty = _position_signed_qty(pos)
            if signed_qty <= 0:
                continue
            spec = UNIVERSE.get(symbol)
            if spec is None:
                log(f"HALVE SKIP symbol={symbol}: not in UNIVERSE")
                continue
            _, increment = spec
            sell_qty = round_qty_down(signed_qty / Decimal("2"), increment)
            if sell_qty <= 0:
                log(
                    f"HALVE SKIP symbol={symbol}: half of qty={format_qty(signed_qty)} "
                    f"is below increment={format_qty(increment)}"
                )
                continue
            send_order(state, "sell", symbol, sell_qty)
        except Exception as exc:
            log(f"HALVE ERROR symbol={symbol}: {exc}")


# ---------------------------------------------------------------------------
# Daily entry selection & sizing
# ---------------------------------------------------------------------------


def _position_market_value(
    symbol: str,
    pos: dict[str, Any],
    quotes: dict[str, tuple[float, float]],
    equity: float,
) -> float:
    """Conservatively estimate gross dollar notional for an open position.

    Takes the larger of venue ``market_value`` and live ``abs(qty) * quote``
    when both exist so stale valuations cannot undercount exposure. Fails
    closed by reserving ``MAX_PER_NAME_PCT * equity`` if unpriceable.
    """
    estimates: list[float] = []

    raw_mv = pos.get("market_value")
    if raw_mv is not None:
        try:
            mv = abs(float(raw_mv))
            if math.isfinite(mv) and mv > 0.0:
                estimates.append(mv)
        except (TypeError, ValueError):
            pass

    try:
        abs_qty = float(abs(_position_signed_qty(pos)))
    except ValueError:
        abs_qty = 0.0

    if abs_qty > 0.0:
        if symbol in quotes:
            estimates.append(abs_qty * quotes[symbol][0])
        else:
            for field in (
                "market_price",
                "current_price",
                "mark_price",
                "last_price",
                "avg_entry_price",
            ):
                raw_px = pos.get(field)
                if raw_px is not None:
                    try:
                        px = float(raw_px)
                        if math.isfinite(px) and px > 0.0:
                            estimates.append(abs_qty * px)
                            break
                    except (TypeError, ValueError):
                        continue

    if estimates:
        return max(estimates)

    raw_cost = pos.get("cost_basis")
    if raw_cost is not None:
        try:
            cost = abs(float(raw_cost))
            if math.isfinite(cost) and cost > 0.0:
                return cost
        except (TypeError, ValueError):
            pass

    fallback_reserve = max(0.0, equity * MAX_PER_NAME_PCT)
    log(
        f"ENTER WARN unable to value open position symbol={symbol}; "
        f"conservatively reserving {fallback_reserve:.2f}"
    )
    return fallback_reserve


def _entry_cutoff_active(now: datetime | None = None) -> bool:
    """Return True if current UTC time is past final-day entry cutoff or race end."""
    ts = _utc_now() if now is None else now
    today = ts.date()
    if today > FINAL_DAY_UTC:
        return True
    if today == FINAL_DAY_UTC and ts.time() >= FINAL_LAST_ENTRY_UTC:
        return True
    return False


def enter_positions(state: dict[str, Any], equity: float) -> list[str]:
    """Quote universe, check BTC breaker, rank, size under hard cap, and buy.

    Returns the list of chosen symbols for the day (or an empty list if the
    BTC entry circuit breaker or final-day cutoff blocks entry).
    """
    if not math.isfinite(equity) or equity <= 0.0:
        log(f"ENTER skipped: invalid equity={equity!r}")
        return []

    if _entry_cutoff_active():
        log(
            f"ENTER BLOCKED final_day_cutoff utc={_utc_now().strftime('%Y-%m-%dT%H:%M:%SZ')}"
        )
        return []

    # 1. Quote every symbol in UNIVERSE; individual quote failures are non-fatal.
    quotes: dict[str, tuple[float, float]] = {}
    for symbol, (product_id, _increment) in UNIVERSE.items():
        try:
            price, drift = fetch_coinbase_quote(product_id)
        except Exception as exc:
            log(f"QUOTE ERROR symbol={symbol} product={product_id}: {exc}")
            continue
        quotes[symbol] = (price, drift)
        log(f"QUOTE {symbol} price={price:.4f} drift_24h={drift:+.2%}")

    if not quotes:
        raise HttpTransportError(
            "ENTER aborted: all Coinbase quotes failed; will retry"
        )

    # 2. BTC entry circuit breaker (-4% or worse halts entries for the day).
    btc_quote = quotes.get("BTC-USD")
    if btc_quote is None:
        log("ENTER WARN BTC-USD quote unavailable for entry breaker check")
    elif btc_quote[1] <= BTC_ENTRY_BREAKER_DRIFT:
        log(
            f"ENTER BLOCKED btc_circuit_breaker btc_drift={btc_quote[1]:+.2%} "
            f"threshold={BTC_ENTRY_BREAKER_DRIFT:+.2%}"
        )
        return []

    # 3. Rank by 24h drift descending; pick up to 6 positive, else 3 least-negative at half size.
    ranked = sorted(quotes.items(), key=lambda item: item[1][1], reverse=True)
    positive_symbols = [sym for sym, (_px, drift) in ranked if drift > 0.0]

    if positive_symbols:
        chosen = positive_symbols[:MAX_PICKS]
        size_scale = 1.0
        regime = "positive"
    else:
        chosen = [sym for sym, _ in ranked[:FALLBACK_NEG_PICKS]]
        size_scale = FALLBACK_SIZE_SCALE
        regime = "fallback_least_negative"

    if not chosen:
        log("ENTER skipped: no candidate symbols selected")
        return []

    # Re-check final-day cutoff in case quoting crossed 21:35 UTC.
    if _entry_cutoff_active():
        log(
            f"ENTER BLOCKED final_day_cutoff after quotes "
            f"utc={_utc_now().strftime('%Y-%m-%dT%H:%M:%SZ')}"
        )
        return []

    # 4. Sizing math: per-name fraction = min(5%, 25% / N) * size_scale.
    base_per_name_pct = min(MAX_PER_NAME_PCT, TARGET_GROSS_PCT / len(chosen))
    per_name_pct = base_per_name_pct * size_scale
    target_per_name_dollars = equity * per_name_pct

    # 5. Live positions are the source of truth for idempotence and the 30% hard gross cap.
    open_positions = get_positions()
    existing_gross = sum(
        _position_market_value(sym, pos, quotes, equity)
        for sym, pos in open_positions.items()
    )
    hard_cap_dollars = equity * HARD_GROSS_CAP_PCT
    remaining_cap = max(0.0, hard_cap_dollars - existing_gross)

    to_buy: list[str] = []
    for sym in chosen:
        if sym in open_positions:
            log(
                f"ENTER SKIP {sym}: already held "
                f"(qty={open_positions[sym].get('qty')})"
            )
        else:
            to_buy.append(sym)

    log(
        f"ENTER plan regime={regime} chosen={chosen} to_buy={to_buy} "
        f"equity={equity:.2f} per_name_pct={per_name_pct:.4%} "
        f"existing_gross={existing_gross:.2f} hard_cap={hard_cap_dollars:.2f} "
        f"remaining_cap={remaining_cap:.2f}"
    )

    # 6. Execute new buys, scaling down pro-rata and reserving notional before each order.
    attempted_buys = 0
    succeeded_buys = 0
    if to_buy and remaining_cap <= 0.0:
        log(
            f"ENTER SKIP all new buys: existing gross {existing_gross:.2f} "
            f"already at/above 30% hard cap {hard_cap_dollars:.2f}"
        )
    elif to_buy:
        alloc_per_name = min(target_per_name_dollars, remaining_cap / len(to_buy))
        remaining_budget = remaining_cap

        for symbol in to_buy:
            if _entry_cutoff_active():
                log(f"ENTER STOP {symbol}: final-day entry cutoff reached mid-loop")
                break

            price, _drift = quotes[symbol]
            _product_id, increment = UNIVERSE[symbol]

            symbol_dollars = min(alloc_per_name, remaining_budget)
            if symbol_dollars <= 0.0:
                log(f"ENTER SKIP {symbol}: hard gross cap headroom exhausted")
                continue

            raw_qty = _to_decimal(symbol_dollars, "dollar size") / _to_decimal(
                price, "quote price"
            )
            order_qty = round_qty_down(raw_qty, increment)
            if order_qty <= 0:
                log(
                    f"ENTER SKIP {symbol}: dollars={symbol_dollars:.2f} at "
                    f"price={price:.4f} rounds down to 0 "
                    f"(increment={format_qty(increment)})"
                )
                continue

            # Reserve notional before submitting so an ambiguous timeout still counts against cap.
            reserved = float(order_qty) * price
            remaining_budget = max(0.0, remaining_budget - reserved)
            attempted_buys += 1
            try:
                send_order(state, "buy", symbol, order_qty)
            except Exception as exc:
                log(f"ENTER BUY ERROR symbol={symbol}: {exc}")
                continue
            succeeded_buys += 1

    if attempted_buys > 0 and succeeded_buys == 0 and not open_positions:
        raise VenueAPIError(
            f"ENTER failed: all {attempted_buys} buy orders errored with no open positions"
        )

    # 7. Verify fills by re-reading live positions and log which chosen names are held.
    try:
        verified_positions = get_positions()
    except Exception as exc:
        log(f"ENTER VERIFY ERROR failed to re-read positions: {exc}")
        return chosen

    held_chosen = [sym for sym in chosen if sym in verified_positions]
    missing_chosen = [sym for sym in chosen if sym not in verified_positions]
    log(
        f"ENTER VERIFY chosen={chosen} held={held_chosen} "
        f"missing={missing_chosen}"
    )
    return chosen


# ---------------------------------------------------------------------------
# Per-day control loop
# ---------------------------------------------------------------------------


def _utc_now() -> datetime:
    """Return the current timezone-aware UTC datetime."""
    return datetime.now(timezone.utc)


def _extract_positive_float(pos: dict[str, Any], *fields: str) -> float | None:
    """Return the first finite positive float found among ``fields`` in ``pos``."""
    for field in fields:
        raw = pos.get(field)
        if raw is None or raw == "":
            continue
        try:
            value = float(raw)
        except (TypeError, ValueError):
            continue
        if math.isfinite(value) and value > 0.0:
            return value
    return None


def _check_per_name_stops(state: dict[str, Any]) -> None:
    """Sell in full any open long position down at or below PER_NAME_STOP_PCT."""
    try:
        positions = get_positions()
    except Exception as exc:
        log(f"PER_NAME_STOP ERROR failed to read positions: {exc}")
        return

    for symbol, pos in positions.items():
        try:
            signed_qty = _position_signed_qty(pos)
            if signed_qty <= 0:
                continue

            mark_price = _extract_positive_float(
                pos, "market_price", "current_price"
            )
            entry_price = _extract_positive_float(pos, "avg_entry_price")
            if mark_price is None or entry_price is None:
                continue

            name_pnl = (mark_price - entry_price) / entry_price
            if name_pnl <= PER_NAME_STOP_PCT:
                log(
                    f"PER_NAME_STOP TRIGGER symbol={symbol} "
                    f"mark={mark_price:.4f} avg_entry={entry_price:.4f} "
                    f"pnl={name_pnl:+.2%} qty={format_qty(signed_qty)}"
                )
                send_order(state, "sell", symbol, signed_qty)
        except Exception as exc:
            log(f"PER_NAME_STOP ERROR symbol={symbol}: {exc}")


def _sleep_poll(tick_start: float) -> None:
    """Sleep the remainder of the 20s poll window without drifting or busy-spinning."""
    elapsed = max(0.0, time_mod.monotonic() - tick_start)
    sleep_for = max(1.0, POLL_INTERVAL_SECONDS - elapsed)
    time_mod.sleep(sleep_for)


def _flatten_and_mark_done(
    state: dict[str, Any],
    day_rec: dict[str, Any],
    marker: str,
    reason: str,
) -> bool:
    """Block future entries, flatten all positions, and persist ``done`` marker.

    Returns True once flatten completes; returns False on transient flatten
    failure so the loop can retry on the next poll without falling through to
    entry.
    """
    if not day_rec.get("entered"):
        day_rec["entered"] = True
        save_state(state)
    try:
        flatten_positions(state, reason)
    except Exception as exc:
        log(f"FLATTEN RETRY NEEDED marker={marker} reason={reason}: {exc}")
        return False
    day_rec["done"] = marker
    save_state(state)
    return True


def run_day(state: dict[str, Any], day_str: str) -> dict[str, Any]:
    """Run the intraday control loop for a single UTC date (``YYYY-MM-DD``).

    Tracks and persists per-day state under ``state["days"][day_str]`` so a
    mid-day restart resumes seamlessly without re-entering or clearing stops.
    """
    days = state.setdefault("days", {})
    is_final_day = day_str == FINAL_DAY_UTC.isoformat()

    now_init = _utc_now()
    flatten_already_due = now_init.strftime("%Y-%m-%d") == day_str and (
        (is_final_day and now_init.time() >= FINAL_FLATTEN_UTC)
        or (not is_final_day and now_init.time() >= NIGHTLY_FLATTEN_UTC)
    )

    day_rec = days.get(day_str)
    if not isinstance(day_rec, dict):
        start_equity_opt: float | None = None
        try:
            start_equity_opt = get_equity()
        except Exception as exc:
            if not flatten_already_due:
                raise
            log(
                f"DAY START WARN day={day_str} flatten already due and "
                f"get_equity failed ({exc}); proceeding to flatten"
            )
        day_rec = {
            "start_equity": start_equity_opt,
            "peak_pnl": 0.0,
            "entered": False,
            "basket": [],
            "banked": False,
            "done": None,
            "end_equity": None,
        }
        days[day_str] = day_rec
        save_state(state)
        eq_disp = f"{start_equity_opt:.2f}" if start_equity_opt is not None else "unknown"
        log(f"DAY START day={day_str} start_equity={eq_disp}")
    else:
        changed = False
        if day_rec.get("start_equity") is None:
            try:
                day_rec["start_equity"] = get_equity()
                changed = True
            except Exception as exc:
                if not flatten_already_due and not day_rec.get("done"):
                    raise
                log(
                    f"DAY RESUME WARN day={day_str} get_equity failed ({exc}); "
                    f"continuing with existing record"
                )
        for key, default_val in (
            ("peak_pnl", 0.0),
            ("entered", False),
            ("basket", []),
            ("banked", False),
            ("done", None),
            ("end_equity", None),
        ):
            if key not in day_rec:
                day_rec[key] = default_val
                changed = True
        if changed:
            save_state(state)
        se_val = day_rec.get("start_equity")
        eq_disp = f"{float(se_val):.2f}" if se_val is not None else "unknown"
        log(
            f"DAY RESUME day={day_str} "
            f"start_equity={eq_disp} "
            f"peak_pnl={float(day_rec['peak_pnl']):+.4%} "
            f"entered={day_rec['entered']} banked={day_rec['banked']} "
            f"done={day_rec['done']}"
        )

    start_equity: float | None = (
        float(day_rec["start_equity"])
        if day_rec.get("start_equity") is not None
        else None
    )
    last_equity: float | None = start_equity
    ran_loop = False

    while not day_rec.get("done"):
        tick_start = time_mod.monotonic()
        now = _utc_now()
        if now.strftime("%Y-%m-%d") != day_str:
            break
        ran_loop = True
        now_time = now.time()

        # 1. Read current equity, compute intraday PnL, update recorded peak.
        equity: float | None = None
        pnl: float | None = None
        try:
            equity = get_equity()
            last_equity = equity
            if start_equity is None:
                start_equity = equity
                day_rec["start_equity"] = start_equity
                save_state(state)
            if start_equity > 0.0:
                pnl = (equity - start_equity) / start_equity
                if pnl > float(day_rec["peak_pnl"]):
                    day_rec["peak_pnl"] = pnl
                    save_state(state)
        except Exception as exc:
            log(f"DAY POLL ERROR day={day_str} failed to read equity: {exc}")

        # 2. Risk stops (always checked before any entry).
        if pnl is not None:
            # 2a. Hard daily equity stop (-0.45%).
            if pnl <= DAY_STOP_PCT:
                log(
                    f"DAY STOP TRIGGER day={day_str} pnl={pnl:+.4%} "
                    f"threshold={DAY_STOP_PCT:+.4%} equity={equity:.2f}"
                )
                if _flatten_and_mark_done(
                    state, day_rec, "day_stop", f"day_stop pnl={pnl:+.4%}"
                ):
                    break
                _sleep_poll(tick_start)
                continue

            # 2b. Profit banking with trailing give-back.
            peak_pnl = float(day_rec["peak_pnl"])
            if not day_rec["banked"]:
                if (
                    peak_pnl >= PROFIT_BANK_ARM_PCT
                    and pnl <= peak_pnl * PROFIT_BANK_GIVEBACK_RATIO
                ):
                    log(
                        f"PROFIT BANK HALVE day={day_str} pnl={pnl:+.4%} "
                        f"peak_pnl={peak_pnl:+.4%}"
                    )
                    try:
                        halve_positions(
                            state,
                            f"profit_bank_halve pnl={pnl:+.4%} peak={peak_pnl:+.4%}",
                        )
                    except Exception as exc:
                        log(f"PROFIT BANK HALVE ERROR day={day_str}: {exc}")
                    else:
                        day_rec["banked"] = True
                        save_state(state)
            else:
                if pnl <= PROFIT_BANK_FLOOR_PCT:
                    log(
                        f"PROFIT BANK FLATTEN day={day_str} pnl={pnl:+.4%} "
                        f"floor={PROFIT_BANK_FLOOR_PCT:+.4%}"
                    )
                    if _flatten_and_mark_done(
                        state, day_rec, "banked", f"banked_floor pnl={pnl:+.4%}"
                    ):
                        break
                    _sleep_poll(tick_start)
                    continue

        # 2c. Per-name stop (-2% on each long position).
        _check_per_name_stops(state)

        # 2d. Intraday BTC circuit breaker (-6% 24h drift).
        try:
            _btc_px, btc_drift = fetch_coinbase_quote(UNIVERSE["BTC-USD"][0])
        except Exception as exc:
            log(f"BTC BREAKER QUOTE ERROR day={day_str}: {exc}")
        else:
            if btc_drift <= BTC_FLATTEN_BREAKER_DRIFT:
                log(
                    f"BTC BREAKER FLATTEN day={day_str} "
                    f"btc_drift={btc_drift:+.2%} "
                    f"threshold={BTC_FLATTEN_BREAKER_DRIFT:+.2%}"
                )
                if _flatten_and_mark_done(
                    state,
                    day_rec,
                    "btc_breaker",
                    f"btc_breaker btc_drift={btc_drift:+.2%}",
                ):
                    break
                _sleep_poll(tick_start)
                continue

        # 3. End-of-day / final-day flatten (always checked before late entry).
        if is_final_day and now_time >= FINAL_FLATTEN_UTC:
            log(f"FINAL DAY FLATTEN day={day_str} utc={now_time.strftime('%H:%M:%S')}")
            if _flatten_and_mark_done(
                state, day_rec, "final", "final_day_flatten"
            ):
                break
            _sleep_poll(tick_start)
            continue

        if not is_final_day and now_time >= NIGHTLY_FLATTEN_UTC:
            log(f"NIGHTLY FLATTEN day={day_str} utc={now_time.strftime('%H:%M:%S')}")
            if _flatten_and_mark_done(
                state, day_rec, "flattened", "nightly_flatten"
            ):
                break
            _sleep_poll(tick_start)
            continue

        # 4. Daily entry (at or after 00:20 UTC; on final day strictly before 21:35 UTC).
        can_enter_time = now_time >= ENTRY_START_UTC and (
            not is_final_day or now_time < FINAL_LAST_ENTRY_UTC
        )
        if not day_rec["entered"] and can_enter_time and equity is not None:
            try:
                basket = enter_positions(state, equity)
            except Exception as exc:
                log(f"DAY ENTRY ERROR day={day_str}: {exc}")
            else:
                day_rec["basket"] = list(basket)
                day_rec["entered"] = True
                save_state(state)
                log(
                    f"DAY ENTERED day={day_str} basket={day_rec['basket']} "
                    f"count={len(day_rec['basket'])}"
                )

        _sleep_poll(tick_start)

    # Record end equity, persist, and log day summary.
    end_equity: float | None
    if ran_loop or day_rec.get("end_equity") is None:
        try:
            end_equity = get_equity()
        except Exception as exc:
            fallback_disp = f"{last_equity:.2f}" if last_equity is not None else "unknown"
            log(
                f"DAY SUMMARY WARN day={day_str} failed to read end equity "
                f"(using last known {fallback_disp}): {exc}"
            )
            end_equity = last_equity
        day_rec["end_equity"] = end_equity
        save_state(state)
    else:
        end_equity = float(day_rec["end_equity"])

    day_pnl = (
        ((end_equity - start_equity) / start_equity)
        if (start_equity is not None and start_equity > 0.0 and end_equity is not None)
        else 0.0
    )
    se_disp = f"{start_equity:.2f}" if start_equity is not None else "unknown"
    ee_disp = f"{end_equity:.2f}" if end_equity is not None else "unknown"
    log(
        f"DAY SUMMARY day={day_str} done={day_rec.get('done') or 'rollover'} "
        f"start_equity={se_disp} end_equity={ee_disp} "
        f"pnl={day_pnl:+.4%} peak_pnl={float(day_rec.get('peak_pnl', 0.0)):+.4%} "
        f"entered={day_rec.get('entered')} banked={day_rec.get('banked')} "
        f"basket={day_rec.get('basket')}"
    )
    return day_rec


# ---------------------------------------------------------------------------
# Dry-run preview & main daemon loop
# ---------------------------------------------------------------------------


def dry_run_once() -> int:
    """Quote the universe, print prices/drifts and the would-be basket, exit 0.

    Does not require CT_API_KEY or touch venue endpoints or state files.
    """
    quotes: dict[str, tuple[float, float]] = {}
    for symbol, (product_id, _increment) in UNIVERSE.items():
        try:
            price, drift = fetch_coinbase_quote(product_id)
        except Exception as exc:
            log(f"QUOTE ERROR symbol={symbol} product={product_id}: {exc}")
            continue
        quotes[symbol] = (price, drift)
        log(f"QUOTE {symbol} price={price:.4f} drift_24h={drift:+.2%}")

    if not quotes:
        log("DRY_RUN_ONCE basket=[] (no quotes retrieved)")
        return 0

    ranked = sorted(quotes.items(), key=lambda item: item[1][1], reverse=True)
    positive_symbols = [sym for sym, (_px, drift) in ranked if drift > 0.0]
    if positive_symbols:
        basket = positive_symbols[:MAX_PICKS]
        regime = "positive"
    else:
        basket = [sym for sym, _ in ranked[:FALLBACK_NEG_PICKS]]
        regime = "fallback_least_negative"

    btc_quote = quotes.get("BTC-USD")
    if btc_quote is not None and btc_quote[1] <= BTC_ENTRY_BREAKER_DRIFT:
        log(
            f"DRY_RUN_ONCE BTC entry breaker active "
            f"(btc_drift={btc_quote[1]:+.2%} <= {BTC_ENTRY_BREAKER_DRIFT:+.2%}); "
            f"live entry would skip today (unblocked {regime} basket={basket})"
        )
    else:
        log(f"DRY_RUN_ONCE regime={regime} basket={basket}")

    return 0


def main(argv: list[str] | None = None) -> int:
    """Process CLI entrypoint for dry-run-once preview or live multi-day loop."""
    args = sys.argv[1:] if argv is None else argv
    if "--dry-run-once" in args:
        return dry_run_once()

    errors: list[str] = []
    if not CT_API_KEY:
        errors.append("CT_API_KEY environment variable is required")
    if len(COMMIT8) < 8:
        errors.append("COMMIT8 environment variable must be at least 8 characters")
    if errors:
        for msg in errors:
            print(f"Error: {msg}", file=sys.stderr)
        return 2

    state = load_state()
    counter = int(state.get("n", 0))
    log(
        f"BOT START n={counter} dry_run={DRY_RUN} "
        f"tag=mf1.{COMMIT8}.{counter} state_file={STATE_FILE}"
    )

    while True:
        now = _utc_now()
        today_date = now.date()
        today_str = today_date.isoformat()

        if today_date > FINAL_DAY_UTC:
            log(
                f"POST_RACE today={today_str} is past final day "
                f"{FINAL_DAY_UTC.isoformat()}; flattening and exiting"
            )
            try:
                flatten_positions(state, "post_race_flatten")
            except Exception as exc:
                log(f"POST_RACE FLATTEN ERROR: {exc}")
            try:
                final_equity = get_equity()
                log(f"POST_RACE FINAL EQUITY equity={final_equity:.2f}")
            except Exception as exc:
                log(f"POST_RACE EQUITY ERROR: {exc}")
            return 0

        day_rec = state.get("days", {}).get(today_str)
        is_done = isinstance(day_rec, dict) and bool(day_rec.get("done"))

        if not is_done:
            try:
                run_day(state, today_str)
            except Exception as exc:
                log(
                    f"MAIN ERROR day={today_str}: {exc}; "
                    f"retrying in {RETRY_SLEEP_SECONDS}s"
                )
                time_mod.sleep(RETRY_SLEEP_SECONDS)
                continue

        time_mod.sleep(OUTER_SLEEP_SECONDS)


if __name__ == "__main__":
    raise SystemExit(main())
