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

from datetime import date, datetime, time, timedelta, timezone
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
# Execution-layer top-up & fill-verification constants
# ---------------------------------------------------------------------------

TOPUP_INTERVAL_SECONDS: int = 90
TOPUP_MAX_ORDERS_PER_DAY: int = 60
TOPUP_FLATTEN_BUFFER_MINUTES: int = 30
TOPUP_SYMBOL_TARGET_RATIO: float = 0.85
TOPUP_GROSS_STOP_PCT: float = 0.23
TOPUP_CAPPED_MIN_ATTEMPTS: int = 4
TOPUP_CAPPED_FILL_RATIO: float = 0.40
TOPUP_REALLOC_CAP_STOP_RATIO: float = 0.97

ENTRY_VERIFY_WAIT_SECONDS: float = 3.0
FLATTEN_VERIFY_WAIT_SECONDS: float = 2.0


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
    *,
    verify_wait_seconds: float | None = None,
) -> dict[str, dict[str, Any]]:
    """Close every open position for its full quantity, then verify flat state.

    Errors on individual symbols are logged without aborting remaining closes.
    Returns any positions still open upon verification; raises if verification
    itself cannot read live positions so callers do not falsely assume flat.
    """
    log(f"FLATTEN start reason={reason}")
    positions = get_positions()
    if not positions:
        log(f"FLATTEN complete (already flat) reason={reason}")
        return {}

    attempted_closes = 0
    for symbol, pos in positions.items():
        try:
            signed_qty = _position_signed_qty(pos)
            if signed_qty == 0:
                continue
            close_side = "sell" if signed_qty > 0 else "buy"
            close_qty = abs(signed_qty)
            attempted_closes += 1
            send_order(state, close_side, symbol, close_qty)
        except Exception as exc:
            log(f"FLATTEN ERROR symbol={symbol}: {exc}")

    wait_s = (
        (0.0 if DRY_RUN else FLATTEN_VERIFY_WAIT_SECONDS)
        if verify_wait_seconds is None
        else verify_wait_seconds
    )
    if attempted_closes > 0 and wait_s > 0.0:
        time_mod.sleep(wait_s)

    try:
        remaining = get_positions()
    except Exception as exc:
        log(f"FLATTEN VERIFY ERROR failed to re-read positions: {exc}")
        raise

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


def enter_positions(
    state: dict[str, Any],
    equity: float,
    day_rec: dict[str, Any] | None = None,
    *,
    verify_wait_seconds: float | None = None,
) -> list[str]:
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

    if day_rec is not None:
        day_rec["per_name_pct"] = per_name_pct

    # 7. Wait briefly for asynchronous fill settlement, then verify and log per-symbol fills.
    wait_s = (
        (0.0 if DRY_RUN else ENTRY_VERIFY_WAIT_SECONDS)
        if verify_wait_seconds is None
        else verify_wait_seconds
    )
    if attempted_buys > 0 and wait_s > 0.0:
        time_mod.sleep(wait_s)

    try:
        verified_positions = get_positions()
    except Exception as exc:
        log(f"ENTER VERIFY ERROR failed to re-read positions: {exc}")
        return chosen

    held_chosen = [sym for sym in chosen if sym in verified_positions]
    missing_chosen = [sym for sym in chosen if sym not in verified_positions]
    verified_gross = sum(
        _position_market_value(sym, pos, quotes, equity)
        for sym, pos in verified_positions.items()
    )
    for sym in chosen:
        pos = verified_positions.get(sym)
        if pos is not None:
            try:
                filled_qty = abs(_position_signed_qty(pos))
            except ValueError:
                filled_qty = Decimal("0")
            filled_dollars = float(filled_qty) * quotes[sym][0]
            qty_disp = format_qty(filled_qty) if filled_qty > 0 else "0"
        else:
            filled_dollars = 0.0
            qty_disp = "0"
        fill_pct = (
            filled_dollars / target_per_name_dollars
            if target_per_name_dollars > 0.0
            else 0.0
        )
        log(
            f"ENTER VERIFY FILL symbol={sym} qty={qty_disp} "
            f"filled=${filled_dollars:.2f} target=${target_per_name_dollars:.2f} "
            f"fill_pct={fill_pct:.1%}"
        )

    log(
        f"ENTER VERIFY chosen={chosen} held={held_chosen} "
        f"missing={missing_chosen} gross=${verified_gross:.2f} "
        f"({verified_gross / equity:.2%})"
    )
    return chosen


# ---------------------------------------------------------------------------
# Intraday top-up & volume-capped reallocation
# ---------------------------------------------------------------------------


def resolve_per_name_pct(day_rec: dict[str, Any], basket: list[str]) -> float:
    """Return the per-name target fraction for the day.

    Uses ``day_rec["per_name_pct"]`` when stored at entry, otherwise derives
    ``min(MAX_PER_NAME_PCT, TARGET_GROSS_PCT / len(basket))`` so a mid-day
    restart of an already-entered day still tops up cleanly.
    """
    stored = day_rec.get("per_name_pct")
    if stored is not None and not isinstance(stored, bool):
        try:
            val = float(stored)
            if math.isfinite(val) and 0.0 < val <= MAX_PER_NAME_PCT:
                return val
        except (TypeError, ValueError):
            pass
    if not basket:
        return 0.0
    return min(MAX_PER_NAME_PCT, TARGET_GROSS_PCT / len(basket))


def _topup_cutoff_active(now: datetime, is_final_day: bool) -> bool:
    """Return True if within 30 minutes of nightly/final flatten or past race end."""
    if now.date() > FINAL_DAY_UTC:
        return True
    flatten_time = FINAL_FLATTEN_UTC if is_final_day else NIGHTLY_FLATTEN_UTC
    flatten_dt = datetime.combine(now.date(), flatten_time, tzinfo=timezone.utc)
    cutoff_dt = flatten_dt - timedelta(minutes=TOPUP_FLATTEN_BUFFER_MINUTES)
    return now >= cutoff_dt


def compute_topup_buy_dollars(
    current_value: float,
    target_value: float,
    equity: float,
    projected_gross: float,
    *,
    gross_limit_pct: float = HARD_GROSS_CAP_PCT,
    max_per_name_pct: float = MAX_PER_NAME_PCT,
) -> float:
    """Compute bounded dollar size for a top-up order.

    Never lets the single name exceed ``max_per_name_pct * equity`` or projected
    gross exceed ``min(gross_limit_pct, HARD_GROSS_CAP_PCT) * equity``.
    """
    if (
        not math.isfinite(equity)
        or equity <= 0.0
        or not math.isfinite(current_value)
        or not math.isfinite(target_value)
        or not math.isfinite(projected_gross)
    ):
        return 0.0

    raw_shortfall = max(0.0, target_value - current_value)
    if raw_shortfall <= 0.0:
        return 0.0

    name_cap_dollars = equity * min(max_per_name_pct, MAX_PER_NAME_PCT)
    name_headroom = max(0.0, name_cap_dollars - current_value)

    effective_gross_pct = min(gross_limit_pct, HARD_GROSS_CAP_PCT)
    gross_headroom = max(0.0, equity * effective_gross_pct - projected_gross)
    hard_cap_headroom = max(0.0, equity * HARD_GROSS_CAP_PCT - projected_gross)

    return max(0.0, min(raw_shortfall, name_headroom, gross_headroom, hard_cap_headroom))


def is_symbol_volume_capped(
    attempts: int,
    current_value: float,
    target_value: float,
) -> bool:
    """Return True if a symbol has >= 4 top-up attempts and remains < 40% of target."""
    if target_value <= 0.0 or not math.isfinite(current_value) or not math.isfinite(target_value):
        return False
    return (
        attempts >= TOPUP_CAPPED_MIN_ATTEMPTS
        and current_value < TOPUP_CAPPED_FILL_RATIO * target_value
    )


def _symbol_live_dollar_value(
    pos: dict[str, Any] | None,
    quote_price: float,
) -> float:
    """Return current dollar value of a single position using a fresh quote."""
    if pos is None:
        return 0.0
    try:
        abs_qty = float(abs(_position_signed_qty(pos)))
    except ValueError:
        return 0.0
    if not math.isfinite(abs_qty) or abs_qty <= 0.0:
        return 0.0
    return abs_qty * quote_price


def top_up_positions(
    state: dict[str, Any],
    day_rec: dict[str, Any],
    equity: float,
    *,
    now: datetime | None = None,
    is_final_day: bool | None = None,
) -> int:
    """Periodically top up partially filled basket names and reallocate capped ones.

    Returns the number of top-up orders submitted in this call.
    """
    if not math.isfinite(equity) or equity <= 0.0:
        return 0
    if (
        not day_rec.get("entered")
        or day_rec.get("banked")
        or day_rec.get("done")
        or day_rec.get("pending_flatten")
    ):
        return 0

    basket = [str(sym).strip().upper() for sym in (day_rec.get("basket") or []) if str(sym).strip()]
    if not basket:
        return 0

    ts = _utc_now() if now is None else now
    final_day = (ts.date() == FINAL_DAY_UTC) if is_final_day is None else is_final_day
    if _topup_cutoff_active(ts, final_day):
        return 0

    topup_orders = int(day_rec.get("topup_orders", 0))
    if topup_orders >= TOPUP_MAX_ORDERS_PER_DAY:
        return 0

    # Persisted 90-second throttle so restarts respect pacing.
    now_ts = ts.timestamp()
    last_ts = day_rec.get("last_topup_ts")
    if last_ts is not None and not isinstance(last_ts, bool):
        try:
            elapsed = now_ts - float(last_ts)
            if 0.0 <= elapsed < TOPUP_INTERVAL_SECONDS:
                return 0
            if elapsed < 0.0 and abs(elapsed) <= TOPUP_INTERVAL_SECONDS:
                return 0
        except (TypeError, ValueError):
            pass

    day_rec["last_topup_ts"] = now_ts
    attempts_by_sym: dict[str, int] = day_rec.setdefault("topup_attempts_by_symbol", {})
    capped_list: list[str] = day_rec.setdefault("capped_symbols", [])
    stopped_set: set[str] = set(day_rec.get("stopped_symbols") or [])
    save_state(state)

    per_name_pct = resolve_per_name_pct(day_rec, basket)
    if per_name_pct <= 0.0:
        return 0

    target_dollars = equity * per_name_pct
    max_name_dollars = equity * MAX_PER_NAME_PCT
    target_gross_dollars = equity * TARGET_GROSS_PCT
    gross_stop_dollars = equity * TOPUP_GROSS_STOP_PCT
    hard_cap_dollars = equity * HARD_GROSS_CAP_PCT

    open_positions = get_positions()

    # Fetch fresh quotes for basket symbols and any other open universe symbols.
    quote_targets: list[str] = []
    seen_targets: set[str] = set()
    for sym in list(basket) + list(open_positions.keys()):
        if sym in UNIVERSE and sym not in seen_targets:
            quote_targets.append(sym)
            seen_targets.add(sym)

    quotes: dict[str, tuple[float, float]] = {}
    for sym in quote_targets:
        product_id, _increment = UNIVERSE[sym]
        try:
            price, drift = fetch_coinbase_quote(product_id)
        except Exception as exc:
            log(f"TOPUP QUOTE ERROR symbol={sym} product={product_id}: {exc}")
            continue
        quotes[sym] = (price, drift)

    if not quotes:
        log("TOPUP SKIP all Coinbase quotes failed; will retry on next interval")
        return 0

    current_gross = sum(
        _position_market_value(sym, pos, quotes, equity)
        for sym, pos in open_positions.items()
    )

    if current_gross >= gross_stop_dollars:
        return 0

    # Evaluate each active basket symbol and detect newly volume-capped names.
    capped_set: set[str] = set(capped_list)
    sym_values: dict[str, float] = {}
    underfilled: list[str] = []
    capped_underfilled: list[str] = []
    liquid: list[str] = []
    capped_changed = False

    for sym in basket:
        if sym in stopped_set:
            continue
        if sym not in UNIVERSE or sym not in quotes:
            continue
        price = quotes[sym][0]
        cur_val = _symbol_live_dollar_value(open_positions.get(sym), price)
        sym_values[sym] = cur_val

        sym_attempts = int(attempts_by_sym.get(sym, 0))
        if sym not in capped_set and is_symbol_volume_capped(
            sym_attempts, cur_val, target_dollars
        ):
            capped_set.add(sym)
            capped_list.append(sym)
            capped_changed = True
            ratio = cur_val / target_dollars if target_dollars > 0.0 else 0.0
            log(
                f"TOPUP CAPPED symbol={sym} attempts={sym_attempts} "
                f"current=${cur_val:.2f} target=${target_dollars:.2f} "
                f"ratio={ratio:.1%} (< {TOPUP_CAPPED_FILL_RATIO:.0%}); "
                f"continuing shortfall top-ups alongside reallocation to liquid names"
            )

        if sym in capped_set:
            if cur_val < TOPUP_SYMBOL_TARGET_RATIO * target_dollars:
                capped_underfilled.append(sym)
        elif cur_val < TOPUP_SYMBOL_TARGET_RATIO * target_dollars:
            underfilled.append(sym)
        else:
            liquid.append(sym)

    if capped_changed:
        save_state(state)

    # Stop if every active basket name is >= 85% of target.
    if not underfilled and not capped_underfilled:
        return 0

    projected_gross = current_gross
    orders_sent = 0

    def _submit_shortfall_topups(
        symbols: list[str],
        *,
        gross_limit_pct: float,
        capped_mode: bool,
    ) -> None:
        nonlocal projected_gross, topup_orders, orders_sent
        for sym in symbols:
            if topup_orders >= TOPUP_MAX_ORDERS_PER_DAY:
                log(
                    f"TOPUP CAP REACHED orders={topup_orders}/{TOPUP_MAX_ORDERS_PER_DAY}; "
                    f"stopping further top-ups today"
                )
                break
            if projected_gross >= target_gross_dollars or projected_gross >= hard_cap_dollars:
                log(
                    f"TOPUP STOP symbol={sym} current=${sym_values[sym]:.2f} "
                    f"target=${target_dollars:.2f} shortfall=${max(0.0, target_dollars - sym_values[sym]):.2f} "
                    f"resulting_gross=${projected_gross:.2f} ({projected_gross / equity:.2%}) "
                    f"reason=gross_target_reached"
                )
                break

            cur_val = sym_values[sym]
            price = quotes[sym][0]
            _product_id, increment = UNIVERSE[sym]
            raw_shortfall = max(0.0, target_dollars - cur_val)
            buy_dollars = compute_topup_buy_dollars(
                cur_val,
                target_dollars,
                equity,
                projected_gross,
                gross_limit_pct=gross_limit_pct,
                max_per_name_pct=MAX_PER_NAME_PCT,
            )
            if buy_dollars <= 0.0:
                log(
                    f"TOPUP SKIP symbol={sym} current=${cur_val:.2f} "
                    f"target=${target_dollars:.2f} shortfall=${raw_shortfall:.2f} "
                    f"resulting_gross=${projected_gross:.2f} ({projected_gross / equity:.2%}) "
                    f"reason=cap_headroom_exhausted"
                )
                continue

            raw_qty = _to_decimal(buy_dollars, "topup dollar size") / _to_decimal(
                price, "quote price"
            )
            order_qty = round_qty_down(raw_qty, increment)
            if order_qty <= 0:
                log(
                    f"TOPUP SKIP symbol={sym} current=${cur_val:.2f} "
                    f"target=${target_dollars:.2f} shortfall=${raw_shortfall:.2f} "
                    f"resulting_gross=${projected_gross:.2f} ({projected_gross / equity:.2%}) "
                    f"reason=rounds_to_zero increment={format_qty(increment)}"
                )
                continue

            order_dollars = float(order_qty) * price
            new_gross = projected_gross + order_dollars
            topup_orders += 1
            day_rec["topup_orders"] = topup_orders
            attempts_by_sym[sym] = int(attempts_by_sym.get(sym, 0)) + 1
            save_state(state)

            capped_tag = " capped=True" if capped_mode else ""
            log(
                f"TOPUP BUY symbol={sym} current=${cur_val:.2f} "
                f"target=${target_dollars:.2f} shortfall=${raw_shortfall:.2f} "
                f"buy=${order_dollars:.2f} qty={format_qty(order_qty)} "
                f"resulting_gross=${new_gross:.2f} ({new_gross / equity:.2%}) "
                f"attempt={attempts_by_sym[sym]} daily_orders={topup_orders}/{TOPUP_MAX_ORDERS_PER_DAY}"
                f"{capped_tag}"
            )
            # Reserve notional before submitting so an ambiguous timeout still counts against caps.
            projected_gross = new_gross
            try:
                send_order(state, "buy", sym, order_qty)
            except Exception as exc:
                log(f"TOPUP BUY ERROR symbol={sym}: {exc}")
                continue
            orders_sent += 1

    # Phase 1: normal top-ups for underfilled non-capped basket symbols.
    _submit_shortfall_topups(
        underfilled,
        gross_limit_pct=HARD_GROSS_CAP_PCT,
        capped_mode=False,
    )

    # Phase 2: reallocation to liquid basket names when one or more names are volume-capped.
    # Runs before Phase 3 so large unfilled shortfalls on capped names cannot starve reallocation.
    if (
        capped_set
        and liquid
        and topup_orders < TOPUP_MAX_ORDERS_PER_DAY
        and projected_gross < gross_stop_dollars
        and projected_gross < target_gross_dollars
    ):
        for sym in liquid:
            if topup_orders >= TOPUP_MAX_ORDERS_PER_DAY:
                log(
                    f"TOPUP CAP REACHED orders={topup_orders}/{TOPUP_MAX_ORDERS_PER_DAY}; "
                    f"stopping further reallocations today"
                )
                break
            if projected_gross >= target_gross_dollars or projected_gross >= hard_cap_dollars:
                log(
                    f"TOPUP REALLOC STOP symbol={sym} current=${sym_values[sym]:.2f} "
                    f"target=${max_name_dollars:.2f} shortfall=${max(0.0, max_name_dollars - sym_values[sym]):.2f} "
                    f"resulting_gross=${projected_gross:.2f} ({projected_gross / equity:.2%}) "
                    f"reason=gross_target_reached"
                )
                break

            cur_val = sym_values[sym]
            if cur_val >= TOPUP_REALLOC_CAP_STOP_RATIO * max_name_dollars:
                continue

            price = quotes[sym][0]
            _product_id, increment = UNIVERSE[sym]
            raw_shortfall = max(0.0, max_name_dollars - cur_val)
            buy_dollars = compute_topup_buy_dollars(
                cur_val,
                max_name_dollars,
                equity,
                projected_gross,
                gross_limit_pct=TARGET_GROSS_PCT,
                max_per_name_pct=MAX_PER_NAME_PCT,
            )
            if buy_dollars <= 0.0:
                continue

            raw_qty = _to_decimal(buy_dollars, "realloc dollar size") / _to_decimal(
                price, "quote price"
            )
            order_qty = round_qty_down(raw_qty, increment)
            if order_qty <= 0:
                log(
                    f"TOPUP REALLOC SKIP symbol={sym} current=${cur_val:.2f} "
                    f"target=${max_name_dollars:.2f} shortfall=${raw_shortfall:.2f} "
                    f"resulting_gross=${projected_gross:.2f} ({projected_gross / equity:.2%}) "
                    f"reason=rounds_to_zero increment={format_qty(increment)}"
                )
                continue

            order_dollars = float(order_qty) * price
            new_gross = projected_gross + order_dollars
            topup_orders += 1
            day_rec["topup_orders"] = topup_orders
            attempts_by_sym[sym] = int(attempts_by_sym.get(sym, 0)) + 1
            save_state(state)

            log(
                f"TOPUP REALLOC BUY symbol={sym} current=${cur_val:.2f} "
                f"target=${max_name_dollars:.2f} shortfall=${raw_shortfall:.2f} "
                f"buy=${order_dollars:.2f} qty={format_qty(order_qty)} "
                f"resulting_gross=${new_gross:.2f} ({new_gross / equity:.2%}) "
                f"capped={sorted(capped_set)} daily_orders={topup_orders}/{TOPUP_MAX_ORDERS_PER_DAY}"
            )
            projected_gross = new_gross
            try:
                send_order(state, "buy", sym, order_qty)
            except Exception as exc:
                log(f"TOPUP REALLOC ERROR symbol={sym}: {exc}")
                continue
            orders_sent += 1

    # Phase 3: continued shortfall top-ups for volume-capped names in parallel,
    # bound strictly by the 25% gross target, 30% hard cap, 5% per-name cap, and daily order cap.
    if capped_underfilled and topup_orders < TOPUP_MAX_ORDERS_PER_DAY:
        _submit_shortfall_topups(
            capped_underfilled,
            gross_limit_pct=TARGET_GROSS_PCT,
            capped_mode=True,
        )

    return orders_sent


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


def _check_per_name_stops(
    state: dict[str, Any],
    day_rec: dict[str, Any] | None = None,
) -> None:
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
                if day_rec is not None:
                    stopped = day_rec.setdefault("stopped_symbols", [])
                    if symbol not in stopped:
                        stopped.append(symbol)
                        save_state(state)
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

    Only marks ``day_rec["done"]`` when verification confirms no remaining
    positions. Returns False on transient flatten errors or when positions
    remain open so the caller can retry on later polls.
    """
    state_changed = False
    if not day_rec.get("entered"):
        day_rec["entered"] = True
        state_changed = True
    pending = day_rec.get("pending_flatten")
    if not isinstance(pending, dict) or pending.get("marker") != marker:
        day_rec["pending_flatten"] = {"marker": marker, "reason": reason}
        state_changed = True
    if state_changed:
        save_state(state)

    try:
        remaining = flatten_positions(state, reason)
    except Exception as exc:
        log(f"FLATTEN RETRY NEEDED marker={marker} reason={reason}: {exc}")
        return False

    if remaining:
        rem_summary = ", ".join(
            f"{sym}={pos.get('qty')}" for sym, pos in sorted(remaining.items())
        )
        log(
            f"FLATTEN INCOMPLETE marker={marker} reason={reason} "
            f"remaining=[{rem_summary}]; day not marked done, will retry"
        )
        return False

    day_rec["done"] = marker
    day_rec["pending_flatten"] = None
    save_state(state)
    return True


def _ensure_day_record_defaults(day_rec: dict[str, Any]) -> bool:
    """Populate any missing per-day record fields; return True if modified."""
    changed = False
    defaults: list[tuple[str, Any]] = [
        ("peak_pnl", 0.0),
        ("entered", False),
        ("basket", []),
        ("banked", False),
        ("done", None),
        ("end_equity", None),
        ("per_name_pct", None),
        ("last_topup_ts", None),
        ("topup_orders", 0),
        ("topup_attempts_by_symbol", {}),
        ("capped_symbols", []),
        ("stopped_symbols", []),
        ("pending_flatten", None),
    ]
    for key, default_val in defaults:
        if key not in day_rec:
            day_rec[key] = default_val
            changed = True
    return changed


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
        }
        _ensure_day_record_defaults(day_rec)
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
        if _ensure_day_record_defaults(day_rec):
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

        # 0. Resume any incomplete flatten before doing anything else.
        pending_flatten = day_rec.get("pending_flatten")
        if isinstance(pending_flatten, dict) and pending_flatten.get("marker"):
            if _flatten_and_mark_done(
                state,
                day_rec,
                str(pending_flatten["marker"]),
                str(pending_flatten.get("reason") or pending_flatten["marker"]),
            ):
                break
            _sleep_poll(tick_start)
            continue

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
        _check_per_name_stops(state, day_rec)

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
                basket = enter_positions(state, equity, day_rec=day_rec)
            except Exception as exc:
                log(f"DAY ENTRY ERROR day={day_str}: {exc}")
            else:
                day_rec["basket"] = list(basket)
                day_rec["entered"] = True
                if basket:
                    day_rec["last_topup_ts"] = _utc_now().timestamp()
                save_state(state)
                log(
                    f"DAY ENTERED day={day_str} basket={day_rec['basket']} "
                    f"count={len(day_rec['basket'])}"
                )
        # 5. Periodic top-up & capped-symbol reallocation while entered, unbanked, and open.
        elif (
            day_rec["entered"]
            and not day_rec["banked"]
            and not day_rec.get("done")
            and not day_rec.get("pending_flatten")
            and day_rec.get("basket")
            and equity is not None
            and not _topup_cutoff_active(now, is_final_day)
        ):
            try:
                top_up_positions(
                    state, day_rec, equity, now=now, is_final_day=is_final_day
                )
            except Exception as exc:
                log(f"DAY TOPUP ERROR day={day_str}: {exc}")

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


# ---------------------------------------------------------------------------
# Offline regression self-tests (no network, no real orders)
# ---------------------------------------------------------------------------


def _test_shortfall_computation() -> None:
    """Verify per-name target derivation, shortfall sizing, and stop thresholds."""
    equity = 100_000.0
    basket6 = ["BTC-USD", "ETH-USD", "SOL-USD", "LINK-USD", "AVAX-USD", "ADA-USD"]

    # Stored per_name_pct is respected; missing per_name_pct derives from basket size.
    assert math.isclose(
        resolve_per_name_pct({"per_name_pct": 0.025}, basket6), 0.025, rel_tol=1e-9
    )
    assert math.isclose(
        resolve_per_name_pct({}, basket6), TARGET_GROSS_PCT / 6.0, rel_tol=1e-9
    )
    assert math.isclose(
        resolve_per_name_pct({}, basket6[:4]), MAX_PER_NAME_PCT, rel_tol=1e-9
    )

    # Shortfall for partially filled name on $100k equity (target ~$4,166.67).
    target = equity * (TARGET_GROSS_PCT / 6.0)
    shortfall = compute_topup_buy_dollars(
        current_value=200.0,
        target_value=target,
        equity=equity,
        projected_gross=13_100.0,
    )
    assert math.isclose(shortfall, target - 200.0, rel_tol=1e-9)

    # Rounding down to symbol increment never overshoots dollar shortfall.
    ada_qty = round_qty_down(_to_decimal(shortfall) / _to_decimal(0.50), UNIVERSE["ADA-USD"][1])
    assert ada_qty == Decimal("7933")
    assert float(ada_qty) * 0.50 <= shortfall

    # Cutoff check: 30 minutes before nightly (23:20) and final-day (21:45) flattens.
    assert not _topup_cutoff_active(datetime(2026, 12, 30, 22, 49, 59, tzinfo=timezone.utc), False)
    assert _topup_cutoff_active(datetime(2026, 12, 30, 22, 50, 0, tzinfo=timezone.utc), False)
    assert not _topup_cutoff_active(datetime(2027, 1, 4, 21, 14, 59, tzinfo=timezone.utc), True)
    assert _topup_cutoff_active(datetime(2027, 1, 4, 21, 15, 0, tzinfo=timezone.utc), True)


def _test_hard_cap_clamping() -> None:
    """Verify 30% hard gross cap and 5% single-name cap clamping, plus throttling."""
    equity = 100_000.0

    # Projected gross near 30% hard cap clamps shortfall down to remaining headroom.
    clamped_hard = compute_topup_buy_dollars(
        current_value=200.0,
        target_value=4_166.67,
        equity=equity,
        projected_gross=28_500.0,
        gross_limit_pct=HARD_GROSS_CAP_PCT,
    )
    assert math.isclose(clamped_hard, 1_500.0, rel_tol=1e-9)

    # At or above 30% hard cap -> zero buy.
    assert compute_topup_buy_dollars(200.0, 4_166.67, equity, 30_000.0) == 0.0
    assert compute_topup_buy_dollars(200.0, 4_166.67, equity, 31_000.0) == 0.0

    # Single-name 5% cap clamping.
    clamped_name = compute_topup_buy_dollars(
        current_value=4_600.0,
        target_value=6_000.0,
        equity=equity,
        projected_gross=10_000.0,
    )
    assert math.isclose(clamped_name, 400.0, rel_tol=1e-9)

    # End-to-end top_up_positions: throttle, counter persistence, gross stop >= 23%, daily cap.
    orig_state_file = STATE_FILE
    orig_dry_run = DRY_RUN
    orig_commit8 = COMMIT8
    orig_get_positions = get_positions
    orig_fetch_quote = fetch_coinbase_quote
    orig_venue_request = venue_request

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_state = Path(tmpdir) / "state.json"
        posted_orders: list[dict[str, Any]] = []
        mock_positions: dict[str, dict[str, Any]] = {
            "BTC-USD": {"symbol": "BTC-USD", "qty": "0.04166", "side": "long"},
            "ETH-USD": {"symbol": "ETH-USD", "qty": "1.3888", "side": "long"},
            "SOL-USD": {"symbol": "SOL-USD", "qty": "20.83", "side": "long"},
            "LINK-USD": {"symbol": "LINK-USD", "qty": "10", "side": "long"},
            "AVAX-USD": {"symbol": "AVAX-USD", "qty": "5", "side": "long"},
            "ADA-USD": {"symbol": "ADA-USD", "qty": "400", "side": "long"},
        }
        mock_prices = {
            "BTC-USD": (100_000.0, 0.02),
            "ETH-USD": (3_000.0, 0.02),
            "SOL-USD": (200.0, 0.02),
            "LINK-USD": (20.0, 0.01),
            "AVAX-USD": (40.0, 0.01),
            "ADA-USD": (0.50, 0.01),
        }

        def fake_venue_request(method: str, path: str, payload: dict[str, Any] | None = None) -> Any:
            assert method == "POST" and path == "/v1/orders" and payload is not None
            posted_orders.append(payload)
            return {"order": {"status": "filled", "filled_qty": payload["qty"]}}

        try:
            globals()["STATE_FILE"] = tmp_state
            globals()["DRY_RUN"] = False
            globals()["COMMIT8"] = "test1234"
            globals()["get_positions"] = lambda: dict(mock_positions)
            globals()["fetch_coinbase_quote"] = lambda pid: mock_prices[pid]
            globals()["venue_request"] = fake_venue_request

            state = default_state()
            day_rec: dict[str, Any] = {
                "start_equity": equity,
                "entered": True,
                "basket": ["BTC-USD", "ETH-USD", "SOL-USD", "LINK-USD", "AVAX-USD", "ADA-USD"],
                "banked": False,
                "done": None,
            }
            _ensure_day_record_defaults(day_rec)
            state["days"]["2026-12-30"] = day_rec

            t0 = datetime(2026, 12, 30, 1, 0, 0, tzinfo=timezone.utc)
            sent = top_up_positions(state, day_rec, equity, now=t0, is_final_day=False)
            assert sent == 3, f"expected 3 underfilled orders, got {sent}"
            assert [o["symbol"] for o in posted_orders] == ["LINK-USD", "AVAX-USD", "ADA-USD"]
            assert posted_orders[0]["client_order_id"] == "mf1.test1234.1"
            assert posted_orders[2]["client_order_id"] == "mf1.test1234.3"
            assert day_rec["topup_orders"] == 3

            # Reload from disk to verify persisted 90s throttle survives restart.
            reloaded = load_state(tmp_state)
            reloaded_day = reloaded["days"]["2026-12-30"]
            sent_too_soon = top_up_positions(
                reloaded,
                reloaded_day,
                equity,
                now=t0 + timedelta(seconds=89),
                is_final_day=False,
            )
            assert sent_too_soon == 0, "expected 90s throttle to block call at +89s"

            # When gross >= 23% of equity, stop topping up completely.
            mock_positions["LINK-USD"] = {"symbol": "LINK-USD", "qty": "200", "side": "long"}
            mock_positions["AVAX-USD"] = {"symbol": "AVAX-USD", "qty": "100", "side": "long"}
            mock_positions["ADA-USD"] = {"symbol": "ADA-USD", "qty": "6000", "side": "long"}
            # Gross is now ~$12,500 + $4,000 + $4,000 + $3,000 = $23,500 (23.5% >= 23%).
            sent_after_gross = top_up_positions(
                reloaded,
                reloaded_day,
                equity,
                now=t0 + timedelta(seconds=95),
                is_final_day=False,
            )
            assert sent_after_gross == 0, "expected gross >= 23% to stop top-ups"

            # Daily order cap prevents further orders even when gross is low.
            mock_positions["LINK-USD"] = {"symbol": "LINK-USD", "qty": "10", "side": "long"}
            mock_positions["AVAX-USD"] = {"symbol": "AVAX-USD", "qty": "5", "side": "long"}
            mock_positions["ADA-USD"] = {"symbol": "ADA-USD", "qty": "400", "side": "long"}
            reloaded_day["topup_orders"] = TOPUP_MAX_ORDERS_PER_DAY
            sent_at_cap = top_up_positions(
                reloaded,
                reloaded_day,
                equity,
                now=t0 + timedelta(seconds=200),
                is_final_day=False,
            )
            assert sent_at_cap == 0, "expected daily order cap to block top-ups"
        finally:
            globals()["STATE_FILE"] = orig_state_file
            globals()["DRY_RUN"] = orig_dry_run
            globals()["COMMIT8"] = orig_commit8
            globals()["get_positions"] = orig_get_positions
            globals()["fetch_coinbase_quote"] = orig_fetch_quote
            globals()["venue_request"] = orig_venue_request


def _test_capped_symbol_reallocation() -> None:
    """Verify capped names continue shortfall orders alongside parallel liquid reallocation."""
    equity = 100_000.0
    target = equity * (TARGET_GROSS_PCT / 6.0)

    # Pure eligibility checks.
    assert not is_symbol_volume_capped(3, 200.0, target)
    assert not is_symbol_volume_capped(4, 0.45 * target, target)
    assert is_symbol_volume_capped(4, 0.39 * target, target)

    orig_state_file = STATE_FILE
    orig_dry_run = DRY_RUN
    orig_commit8 = COMMIT8
    orig_get_positions = get_positions
    orig_fetch_quote = fetch_coinbase_quote
    orig_venue_request = venue_request

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_state = Path(tmpdir) / "state.json"
        posted_orders: list[dict[str, Any]] = []
        mock_prices = {
            "BTC-USD": (100_000.0, 0.02),
            "ETH-USD": (3_000.0, 0.02),
            "SOL-USD": (200.0, 0.02),
            "XRP-USD": (2.0, 0.02),
            "DOGE-USD": (0.20, 0.02),
            "LINK-USD": (20.0, 0.01),
            "AVAX-USD": (40.0, 0.01),
            "ADA-USD": (0.50, 0.01),
        }

        def fake_venue_request(method: str, path: str, payload: dict[str, Any] | None = None) -> Any:
            assert payload is not None
            posted_orders.append(payload)
            return {"order": {"status": "filled", "filled_qty": payload["qty"]}}

        try:
            globals()["STATE_FILE"] = tmp_state
            globals()["DRY_RUN"] = False
            globals()["COMMIT8"] = "abcd5678"
            globals()["fetch_coinbase_quote"] = lambda pid: mock_prices[pid]
            globals()["venue_request"] = fake_venue_request

            t0 = datetime(2026, 12, 30, 2, 0, 0, tzinfo=timezone.utc)
            state = default_state()

            # 1. Live-like 3 liquid + 3 capped basket: liquid names reallocate toward 5%
            #    AND capped names keep receiving shortfall orders in the same cycle,
            #    with total projected gross never exceeding the 25% target.
            positions_3x3: dict[str, dict[str, Any]] = {
                "BTC-USD": {"symbol": "BTC-USD", "qty": "0.04167", "side": "long"},
                "ETH-USD": {"symbol": "ETH-USD", "qty": "1.389", "side": "long"},
                "SOL-USD": {"symbol": "SOL-USD", "qty": "20.83", "side": "long"},
                "LINK-USD": {"symbol": "LINK-USD", "qty": "20", "side": "long"},   # $400
                "AVAX-USD": {"symbol": "AVAX-USD", "qty": "10", "side": "long"},   # $400
                "ADA-USD": {"symbol": "ADA-USD", "qty": "800", "side": "long"},    # $400
            }
            globals()["get_positions"] = lambda: dict(positions_3x3)

            day_rec_3x3: dict[str, Any] = {
                "start_equity": equity,
                "entered": True,
                "basket": ["BTC-USD", "ETH-USD", "SOL-USD", "LINK-USD", "AVAX-USD", "ADA-USD"],
                "banked": False,
                "done": None,
                "per_name_pct": TARGET_GROSS_PCT / 6.0,
                "topup_attempts_by_symbol": {"LINK-USD": 4, "AVAX-USD": 4, "ADA-USD": 4},
            }
            _ensure_day_record_defaults(day_rec_3x3)
            state["days"]["2026-12-29"] = day_rec_3x3

            sent_3x3 = top_up_positions(state, day_rec_3x3, equity, now=t0, is_final_day=False)
            assert set(day_rec_3x3["capped_symbols"]) == {"LINK-USD", "AVAX-USD", "ADA-USD"}
            syms_3x3 = [o["symbol"] for o in posted_orders]
            assert syms_3x3 == ["BTC-USD", "ETH-USD", "SOL-USD", "LINK-USD", "AVAX-USD", "ADA-USD"]
            assert sent_3x3 == 6
            assert day_rec_3x3["topup_attempts_by_symbol"]["LINK-USD"] == 5
            assert day_rec_3x3["topup_attempts_by_symbol"]["ADA-USD"] == 5

            start_gross_3x3 = sum(
                float(pos["qty"]) * mock_prices[sym][0] for sym, pos in positions_3x3.items()
            )
            added_3x3 = sum(
                float(o["qty"]) * mock_prices[o["symbol"]][0] for o in posted_orders
            )
            assert start_gross_3x3 + added_3x3 <= equity * TARGET_GROSS_PCT + 1e-6
            for o in posted_orders:
                sym = o["symbol"]
                final_val = (
                    float(positions_3x3[sym]["qty"]) + float(o["qty"])
                ) * mock_prices[sym][0]
                assert final_val <= equity * MAX_PER_NAME_PCT + 1e-6

            # 2. 4 liquid + 1 stopped + 1 capped ADA: stopped SOL is excluded, liquid names
            #    reallocate, and capped ADA keeps being ordered while gross <= 25% target.
            posted_orders.clear()
            positions_4_1: dict[str, dict[str, Any]] = {
                "BTC-USD": {"symbol": "BTC-USD", "qty": "0.04167", "side": "long"},
                "ETH-USD": {"symbol": "ETH-USD", "qty": "1.389", "side": "long"},
                "XRP-USD": {"symbol": "XRP-USD", "qty": "2083", "side": "long"},
                "DOGE-USD": {"symbol": "DOGE-USD", "qty": "20835", "side": "long"},
                "ADA-USD": {"symbol": "ADA-USD", "qty": "400", "side": "long"},
            }
            globals()["get_positions"] = lambda: dict(positions_4_1)

            day_rec: dict[str, Any] = {
                "start_equity": equity,
                "entered": True,
                "basket": ["BTC-USD", "ETH-USD", "SOL-USD", "XRP-USD", "DOGE-USD", "ADA-USD"],
                "banked": False,
                "done": None,
                "per_name_pct": TARGET_GROSS_PCT / 6.0,
                "topup_attempts_by_symbol": {"ADA-USD": 4},
                "stopped_symbols": ["SOL-USD"],  # SOL stopped out: must NOT be ordered/reallocated.
            }
            _ensure_day_record_defaults(day_rec)
            state["days"]["2026-12-30"] = day_rec

            sent = top_up_positions(state, day_rec, equity, now=t0, is_final_day=False)
            assert "ADA-USD" in day_rec["capped_symbols"], "ADA-USD should be declared capped"
            ordered_syms = [o["symbol"] for o in posted_orders]
            assert "SOL-USD" not in ordered_syms, "stopped symbol must not be ordered or reallocated"
            assert ordered_syms == ["BTC-USD", "ETH-USD", "XRP-USD", "DOGE-USD", "ADA-USD"]
            assert sent == 5
            assert day_rec["topup_attempts_by_symbol"]["ADA-USD"] == 5

            added_dollars = sum(
                float(o["qty"]) * mock_prices[o["symbol"]][0] for o in posted_orders
            )
            start_gross = sum(
                float(pos["qty"]) * mock_prices[sym][0] for sym, pos in positions_4_1.items()
            )
            assert start_gross + added_dollars <= equity * TARGET_GROSS_PCT + 1e-6
            for o in posted_orders:
                sym = o["symbol"]
                final_sym_val = (
                    float(positions_4_1[sym]["qty"]) + float(o["qty"])
                ) * mock_prices[sym][0]
                assert final_sym_val <= equity * MAX_PER_NAME_PCT + 1e-6

            # 3. 5 liquid names + 1 capped ADA: 5th liquid name clamps to 25% gross target
            #    and total projected gross never exceeds the 25% target.
            posted_orders.clear()
            positions_5_1 = dict(positions_4_1)
            positions_5_1["SOL-USD"] = {"symbol": "SOL-USD", "qty": "20.83", "side": "long"}
            globals()["get_positions"] = lambda: dict(positions_5_1)

            day_rec_5: dict[str, Any] = {
                "start_equity": equity,
                "entered": True,
                "basket": ["BTC-USD", "ETH-USD", "SOL-USD", "XRP-USD", "DOGE-USD", "ADA-USD"],
                "banked": False,
                "done": None,
                "per_name_pct": TARGET_GROSS_PCT / 6.0,
                "topup_attempts_by_symbol": {"ADA-USD": 4},
            }
            _ensure_day_record_defaults(day_rec_5)
            state["days"]["2026-12-31"] = day_rec_5
            sent_5 = top_up_positions(state, day_rec_5, equity, now=t0, is_final_day=False)
            assert sent_5 == 5
            start_gross_5 = sum(
                float(pos["qty"]) * mock_prices[sym][0] for sym, pos in positions_5_1.items()
            )
            added_5 = sum(
                float(o["qty"]) * mock_prices[o["symbol"]][0] for o in posted_orders
            )
            assert start_gross_5 + added_5 <= equity * TARGET_GROSS_PCT + 1e-6
            doge_order = [o for o in posted_orders if o["symbol"] == "DOGE-USD"][0]
            doge_added = float(doge_order["qty"]) * mock_prices["DOGE-USD"][0]
            assert doge_added < 833.0, "expected 5th liquid name to clamp to 25% gross target"

            # 4. Once liquid names are near 5% cap, subsequent cycle does not churn liquid
            #    names while the capped symbol still accumulates until >= 85% of target.
            positions_follow: dict[str, dict[str, Any]] = {
                "BTC-USD": {
                    "symbol": "BTC-USD",
                    "qty": format_qty(round_qty_down(4_950.0 / mock_prices["BTC-USD"][0], UNIVERSE["BTC-USD"][1])),
                    "side": "long",
                },
                "ETH-USD": {
                    "symbol": "ETH-USD",
                    "qty": format_qty(round_qty_down(4_950.0 / mock_prices["ETH-USD"][0], UNIVERSE["ETH-USD"][1])),
                    "side": "long",
                },
                "SOL-USD": {
                    "symbol": "SOL-USD",
                    "qty": format_qty(round_qty_down(4_950.0 / mock_prices["SOL-USD"][0], UNIVERSE["SOL-USD"][1])),
                    "side": "long",
                },
                "ADA-USD": {"symbol": "ADA-USD", "qty": "800", "side": "long"},  # $400 (< 85%)
            }
            globals()["get_positions"] = lambda: dict(positions_follow)
            posted_orders.clear()
            day_rec_follow: dict[str, Any] = {
                "start_equity": equity,
                "entered": True,
                "basket": ["BTC-USD", "ETH-USD", "SOL-USD", "ADA-USD"],
                "banked": False,
                "done": None,
                "per_name_pct": TARGET_GROSS_PCT / 6.0,
                "capped_symbols": ["ADA-USD"],
                "topup_attempts_by_symbol": {"ADA-USD": 5},
            }
            _ensure_day_record_defaults(day_rec_follow)
            state["days"]["2027-01-01"] = day_rec_follow
            sent_follow = top_up_positions(state, day_rec_follow, equity, now=t0, is_final_day=False)
            assert sent_follow == 1
            assert [o["symbol"] for o in posted_orders] == ["ADA-USD"]

            # Once capped ADA reaches >= 85% of target, no further orders are placed.
            positions_follow["ADA-USD"] = {"symbol": "ADA-USD", "qty": "7200", "side": "long"}  # $3,600
            posted_orders.clear()
            sent_done = top_up_positions(
                state,
                day_rec_follow,
                equity,
                now=t0 + timedelta(seconds=95),
                is_final_day=False,
            )
            assert sent_done == 0, "expected no orders once capped symbol reaches >= 85% of target"

            # 5. Guards still block capped top-ups (banked, done, pending_flatten, pre-flatten cutoff, order cap).
            positions_follow["ADA-USD"] = {"symbol": "ADA-USD", "qty": "800", "side": "long"}
            t_later = t0 + timedelta(seconds=200)
            for override in (
                {"banked": True},
                {"done": "flattened"},
                {"pending_flatten": {"marker": "flattened", "reason": "nightly_flatten"}},
                {"topup_orders": TOPUP_MAX_ORDERS_PER_DAY},
            ):
                guarded = dict(day_rec_follow)
                guarded.update(override)
                guarded["last_topup_ts"] = None
                assert top_up_positions(state, guarded, equity, now=t_later, is_final_day=False) == 0
            assert (
                top_up_positions(
                    state,
                    day_rec_follow,
                    equity,
                    now=datetime(2027, 1, 1, 22, 50, 0, tzinfo=timezone.utc),
                    is_final_day=False,
                )
                == 0
            )
        finally:
            globals()["STATE_FILE"] = orig_state_file
            globals()["DRY_RUN"] = orig_dry_run
            globals()["COMMIT8"] = orig_commit8
            globals()["get_positions"] = orig_get_positions
            globals()["fetch_coinbase_quote"] = orig_fetch_quote
            globals()["venue_request"] = orig_venue_request


def _test_flatten_not_done_when_positions_remain() -> None:
    """Verify flatten marks done only when flat and retries cleanly when residual remains."""
    orig_state_file = STATE_FILE
    orig_dry_run = DRY_RUN
    orig_commit8 = COMMIT8
    orig_get_positions = get_positions
    orig_venue_request = venue_request
    orig_sleep = time_mod.sleep

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_state = Path(tmpdir) / "state.json"
        sleep_calls: list[float] = []
        orders_sent: list[dict[str, Any]] = []
        position_reads: list[dict[str, dict[str, Any]] | Exception] = []

        def fake_get_positions() -> dict[str, dict[str, Any]]:
            nxt = position_reads.pop(0)
            if isinstance(nxt, Exception):
                raise nxt
            return nxt

        def fake_venue_request(method: str, path: str, payload: dict[str, Any] | None = None) -> Any:
            assert payload is not None
            orders_sent.append(payload)
            return {"order": {"status": "partially_filled", "filled_qty": "100"}}

        try:
            globals()["STATE_FILE"] = tmp_state
            globals()["DRY_RUN"] = False
            globals()["COMMIT8"] = "flat1234"
            globals()["get_positions"] = fake_get_positions
            globals()["venue_request"] = fake_venue_request
            time_mod.sleep = lambda s: sleep_calls.append(s)

            # 1. Capped sell leaves ADA-USD open -> must NOT mark done.
            state = default_state()
            day_rec: dict[str, Any] = {"entered": True, "done": None}
            _ensure_day_record_defaults(day_rec)
            state["days"]["2026-12-30"] = day_rec

            position_reads.extend([
                {"ADA-USD": {"symbol": "ADA-USD", "qty": "500", "side": "long"}},
                {"ADA-USD": {"symbol": "ADA-USD", "qty": "250", "side": "long"}},
            ])
            ok = _flatten_and_mark_done(state, day_rec, "flattened", "nightly_flatten")
            assert ok is False, "flatten must return False when positions remain"
            assert day_rec["done"] is None, "day must NOT be marked done with residual exposure"
            assert day_rec["pending_flatten"] == {"marker": "flattened", "reason": "nightly_flatten"}
            assert len(orders_sent) == 1 and orders_sent[0]["side"] == "sell"

            # 2. Verification read failure -> must NOT falsely mark done.
            position_reads.extend([
                {"ADA-USD": {"symbol": "ADA-USD", "qty": "250", "side": "long"}},
                VenueAPIError("transient read failure"),
            ])
            ok2 = _flatten_and_mark_done(state, day_rec, "flattened", "nightly_flatten")
            assert ok2 is False
            assert day_rec["done"] is None

            # 3. Subsequent retry closes remaining position -> marks done and clears pending.
            position_reads.extend([
                {"ADA-USD": {"symbol": "ADA-USD", "qty": "250", "side": "long"}},
                {},
            ])
            ok3 = _flatten_and_mark_done(state, day_rec, "flattened", "nightly_flatten")
            assert ok3 is True
            assert day_rec["done"] == "flattened"
            assert day_rec["pending_flatten"] is None

            # 4. Already-flat day completes immediately with zero orders and zero sleep.
            sleep_calls.clear()
            orders_sent.clear()
            day_flat: dict[str, Any] = {"entered": True, "done": None}
            _ensure_day_record_defaults(day_flat)
            state["days"]["2026-12-31"] = day_flat
            position_reads.append({})
            ok_flat = _flatten_and_mark_done(state, day_flat, "flattened", "nightly_flatten")
            assert ok_flat is True
            assert day_flat["done"] == "flattened"
            assert len(orders_sent) == 0
            assert len(sleep_calls) == 0

            # 5. End-to-end run_day nightly flatten retry sleeps between polls (cannot spin).
            orig_utc_now = _utc_now
            orig_get_equity = get_equity
            orig_fetch_quote = fetch_coinbase_quote
            try:
                sleep_calls.clear()
                orders_sent.clear()
                poll_sleeps: list[float] = []
                globals()["_utc_now"] = lambda: datetime(
                    2026, 12, 30, 23, 21, 0, tzinfo=timezone.utc
                )
                globals()["get_equity"] = lambda: 100_000.0
                globals()["fetch_coinbase_quote"] = lambda pid: (100_000.0, 0.0)
                time_mod.sleep = lambda s: poll_sleeps.append(s)

                position_reads.clear()
                position_reads.extend([
                    {},  # _check_per_name_stops on poll 1
                    {"ADA-USD": {"symbol": "ADA-USD", "qty": "500", "side": "long"}},  # flatten 1 read
                    {"ADA-USD": {"symbol": "ADA-USD", "qty": "250", "side": "long"}},  # flatten 1 verify (still open)
                    {"ADA-USD": {"symbol": "ADA-USD", "qty": "250", "side": "long"}},  # pending_flatten retry read
                    {},  # pending_flatten retry verify (flat!)
                ])
                loop_state = default_state()
                loop_day = run_day(loop_state, "2026-12-30")
                assert loop_day["done"] == "flattened"
                assert loop_day["pending_flatten"] is None
                # Must have slept at least one poll interval between poll 1 and poll 2.
                assert any(s >= 1.0 for s in poll_sleeps), f"expected poll sleep, got {poll_sleeps}"
                assert len(orders_sent) == 2
            finally:
                globals()["_utc_now"] = orig_utc_now
                globals()["get_equity"] = orig_get_equity
                globals()["fetch_coinbase_quote"] = orig_fetch_quote
        finally:
            globals()["STATE_FILE"] = orig_state_file
            globals()["DRY_RUN"] = orig_dry_run
            globals()["COMMIT8"] = orig_commit8
            globals()["get_positions"] = orig_get_positions
            globals()["venue_request"] = orig_venue_request
            time_mod.sleep = orig_sleep


def _test_entry_verification_honesty() -> None:
    """Verify entry waits briefly before reading fills, logs partial fills, and completes."""
    orig_state_file = STATE_FILE
    orig_dry_run = DRY_RUN
    orig_commit8 = COMMIT8
    orig_get_positions = get_positions
    orig_fetch_quote = fetch_coinbase_quote
    orig_venue_request = venue_request
    orig_sleep = time_mod.sleep

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_state = Path(tmpdir) / "state.json"
        sleep_calls: list[float] = []
        mock_quotes = {
            "BTC-USD": (100_000.0, 0.03),
            "ETH-USD": (3_000.0, 0.02),
            "ADA-USD": (0.50, 0.01),
            "SOL-USD": (200.0, -0.01),
            "XRP-USD": (2.0, -0.01),
            "DOGE-USD": (0.20, -0.01),
            "LINK-USD": (20.0, -0.01),
            "AVAX-USD": (40.0, -0.01),
        }
        reads = [
            {},
            {
                "BTC-USD": {"symbol": "BTC-USD", "qty": "0.05", "side": "long"},
                "ETH-USD": {"symbol": "ETH-USD", "qty": "1.6666", "side": "long"},
                "ADA-USD": {"symbol": "ADA-USD", "qty": "400", "side": "long"},  # $200 partial fill
            },
        ]

        try:
            globals()["STATE_FILE"] = tmp_state
            globals()["DRY_RUN"] = False
            globals()["COMMIT8"] = "entr1234"
            globals()["get_positions"] = lambda: reads.pop(0)
            globals()["fetch_coinbase_quote"] = lambda pid: mock_quotes[pid]
            globals()["venue_request"] = lambda m, p, body=None: {
                "order": {"status": "filled", "filled_qty": body["qty"]}
            }
            time_mod.sleep = lambda s: sleep_calls.append(s)

            state = default_state()
            day_rec: dict[str, Any] = {}
            chosen = enter_positions(state, 100_000.0, day_rec=day_rec)
            assert chosen == ["BTC-USD", "ETH-USD", "ADA-USD"]
            assert math.isclose(day_rec["per_name_pct"], MAX_PER_NAME_PCT, rel_tol=1e-9)
            assert sleep_calls == [ENTRY_VERIFY_WAIT_SECONDS]
        finally:
            globals()["STATE_FILE"] = orig_state_file
            globals()["DRY_RUN"] = orig_dry_run
            globals()["COMMIT8"] = orig_commit8
            globals()["get_positions"] = orig_get_positions
            globals()["fetch_coinbase_quote"] = orig_fetch_quote
            globals()["venue_request"] = orig_venue_request
            time_mod.sleep = orig_sleep


def run_self_tests() -> int:
    """Run all offline execution-layer regression tests (no network, no real orders)."""
    tests = [
        ("shortfall_computation", _test_shortfall_computation),
        ("hard_cap_clamping", _test_hard_cap_clamping),
        ("capped_symbol_reallocation", _test_capped_symbol_reallocation),
        ("flatten_not_done_when_positions_remain", _test_flatten_not_done_when_positions_remain),
        ("entry_verification_honesty", _test_entry_verification_honesty),
    ]
    for name, fn in tests:
        fn()
        log(f"SELF_TEST PASS {name}")
    log(f"SELF_TEST ALL PASSED ({len(tests)}/{len(tests)})")
    return 0


def main(argv: list[str] | None = None) -> int:
    """Process CLI entrypoint for dry-run-once preview, self-test, or live loop."""
    args = sys.argv[1:] if argv is None else argv
    if "--self-test" in args:
        return run_self_tests()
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
