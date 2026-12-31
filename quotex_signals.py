"""
Quotex signal engine for the M15 Sniper dashboard.

Signals only. This module never places a trade, never touches an account
balance and never sends a buy/sell order to the broker.

It logs in to Quotex with pyquotex, pulls 1M candles for a shortlist of
assets, runs the same indicator/scoring rules the desktop bot ("AI DYABLE")
uses, keeps the newest signals in memory for the web page and posts each
signal (and its result) to Telegram.

Everything that identifies the account or the Telegram bot comes from
environment variables. Nothing secret lives in this file or in the repo.

Environment:
  QUOTEX_EMAIL, QUOTEX_PASSWORD        broker login (required to run)
  QUOTEX_HOST                          optional broker host override
  QUOTEX_PROXY                         optional proxy url, e.g. http://user:pass@host:port
  QUOTEX_ENABLED                       "0" disables the loop entirely
  QUOTEX_STRATEGY                      EMA_RSI (default) | Trend | Bollinger |
                                       Support_Resistance | Trend_Reverse |
                                       Price_Action | Supertrend | FVG_Strategy
  QUOTEX_MIN_SCORE                     minimum signal score (default 4)
  QUOTEX_MIN_PAYOUT                    minimum payout % to consider an asset (default 70)
  QUOTEX_MAX_PAIRS                     how many assets to scan per cycle (default 12)
  QUOTEX_ASSETS                        optional comma list, skips discovery
  QUOTEX_TIMEFRAME                     candle seconds (default 60)
  QUOTEX_INTERVAL_MIN / _MAX           seconds between cycles (default 180/300)
  TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID Telegram delivery (optional)
  QUOTEX_POST_RESULTS                  "0" stops result messages (default 1)
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

LOG = logging.getLogger("quotex_signals")
if not LOG.handlers:
    _h = logging.StreamHandler()
    _h.setFormatter(logging.Formatter("%(asctime)s [quotex] %(levelname)s %(message)s"))
    LOG.addHandler(_h)
LOG.setLevel(logging.INFO)

# Display timezone for the page and Telegram (Gaza, same as the dashboard).
try:
    from zoneinfo import ZoneInfo

    _DISPLAY_TZ_NAME = (os.environ.get("QUOTEX_DISPLAY_TZ") or "Asia/Hebron").strip()
    DISPLAY_TZ = ZoneInfo(_DISPLAY_TZ_NAME)
except Exception:  # pragma: no cover - zoneinfo always present on 3.9+
    _DISPLAY_TZ_NAME = "Asia/Hebron"
    DISPLAY_TZ = timezone(timedelta(hours=2))
UTC_TZ = timezone.utc

MAX_KEPT_SIGNALS = 40
CANDLE_HISTORY_FOR_CHART = 30


# ---------------------------------------------------------------------------
# configuration
# ---------------------------------------------------------------------------


def _env(name: str, default: str = "") -> str:
    value = os.environ.get(name)
    if value is None:
        return default
    return value.strip()


def _env_int(name: str, default: int) -> int:
    try:
        return int(float(_env(name, str(default))))
    except Exception:
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return float(_env(name, str(default)))
    except Exception:
        return default


def _env_bool(name: str, default: bool = True) -> bool:
    raw = _env(name, "")
    if not raw:
        return default
    return raw.lower() not in ("0", "false", "no", "off")


def normalize_proxy(raw: str) -> str:
    """Accepts the proxy line in the shapes providers hand out.

    host:port:user:pass | user:pass@host:port | host:port | full URL
    Returns a normal http:// URL, or "" when there is nothing usable.
    """
    raw = (raw or "").strip()
    if not raw:
        return ""
    if "://" in raw:
        return raw
    from urllib.parse import quote

    # providers often show it as "host, port, user, password"
    if "," in raw:
        bits = [b.strip() for b in raw.split(",") if b.strip()]
        if len(bits) >= 4 and bits[1].isdigit():
            return (f"http://{quote(bits[2], safe='')}:{quote(':'.join(bits[3:]), safe='')}"
                    f"@{bits[0]}:{bits[1]}")
        if len(bits) == 2 and bits[1].isdigit():
            return f"http://{bits[0]}:{bits[1]}"

    if "@" in raw:
        creds, host = raw.split("@", 1)
        if ":" in creds:
            user, _, pwd = creds.partition(":")
            return f"http://{quote(user, safe='')}:{quote(pwd, safe='')}@{host}"

    parts = raw.split(":")
    if len(parts) >= 4 and parts[1].isdigit():
        host, port = parts[0], parts[1]
        user = parts[2]
        pwd = ":".join(parts[3:])
        return f"http://{quote(user, safe='')}:{quote(pwd, safe='')}@{host}:{port}"

    if len(parts) == 2 and parts[1].isdigit():
        return f"http://{raw}"

    return raw


def load_config() -> Dict[str, Any]:
    assets = [a.strip() for a in _env("QUOTEX_ASSETS", "").split(",") if a.strip()]
    # ENABLE_QUOTEX_FEED is the switch the earlier attempt left in Render; it
    # still works as an off-switch next to QUOTEX_ENABLED.
    enabled = _env_bool("QUOTEX_ENABLED", True) and _env_bool("ENABLE_QUOTEX_FEED", True)
    return {
        "enabled": enabled,
        "email": _env("QUOTEX_EMAIL"),
        "password": _env("QUOTEX_PASSWORD"),
        "host": _env("QUOTEX_HOST") or None,
        "proxy": normalize_proxy(_env("QUOTEX_PROXY")) or None,
        "lang": _env("QUOTEX_LANG", "en") or "en",
        "strategy": _env("QUOTEX_STRATEGY", "EMA_RSI") or "EMA_RSI",
        "min_score": _env_int("QUOTEX_MIN_SCORE", 4),
        "min_payout": _env_float("QUOTEX_MIN_PAYOUT", 70.0),
        "max_pairs": _env_int("QUOTEX_MAX_PAIRS", 40),
        "assets": assets,
        "timeframe": _env_int("QUOTEX_TIMEFRAME", 60),
        "interval_min": max(60, _env_int("QUOTEX_INTERVAL_MIN", 180)),
        "interval_max": max(60, _env_int("QUOTEX_INTERVAL_MAX", 300)),
        "telegram_token": _env("TELEGRAM_BOT_TOKEN"),
        "telegram_chat_id": _env("TELEGRAM_CHAT_ID", "-1005898344796") or "-1005898344796",
        "post_results": _env_bool("QUOTEX_POST_RESULTS", True),
        "data_file": _env("QUOTEX_DATA_FILE", "/tmp/quotex_signals.json"),
        "push_url": _env("QUOTEX_PUSH_URL"),
        "push_token": _env("QUOTEX_PUSH_TOKEN"),
        # --- prepared, not enabled unless asked for ---
        # full-list push: send the newest signals on every push so the page
        # rebuilds itself after a server restart (its store lives in /tmp)
        "push_full_list": _env_bool("QUOTEX_PUSH_FULL_LIST", False),
        # sort eligible pairs by payout instead of alphabetically
        "sort_by_payout": _env_bool("QUOTEX_SORT_BY_PAYOUT", False),
        # False = skip OTC pairs entirely; unset keeps the desktop bot rule
        "include_otc": None if not _env("QUOTEX_INCLUDE_OTC") else _env_bool("QUOTEX_INCLUDE_OTC", True),
        # fixed seconds between cycles instead of a random 180-300
        "cycle_seconds": _env_int("QUOTEX_CYCLE_SECONDS", 0) or None,
        # a pair's candle fetch can wait forever in pyquotex (no timeout there),
        # so every fetch is capped and the whole cycle has a time budget
        "pair_timeout": _env_float("QUOTEX_PAIR_TIMEOUT", 20.0),
        "cycle_budget": _env_float("QUOTEX_CYCLE_BUDGET", 240.0),
    }


# ---------------------------------------------------------------------------
# TLS
#
# The desktop bot ran every request with certificate verification disabled
# (`session.verify = False` and a custom adapter with CERT_NONE). That is not
# carried over: this build uses the normal, verifying TLS stack everywhere.
# ---------------------------------------------------------------------------


def _patch_curl_cffi_reason_phrase() -> None:
    """pyquotex 1.1.0 reads `.reason_phrase` on curl_cffi responses, which does
    not define it; every login raised AttributeError before this shim."""
    try:
        from curl_cffi.requests import Response as CurlResponse

        if not hasattr(CurlResponse, "reason_phrase"):
            CurlResponse.reason_phrase = property(  # type: ignore[attr-defined]
                lambda self: getattr(self, "reason", "") or ""
            )
    except Exception:  # pragma: no cover - curl_cffi optional at import time
        pass


_patch_curl_cffi_reason_phrase()


# ---------------------------------------------------------------------------
# indicators - ported from the desktop bot, unchanged in behaviour
# ---------------------------------------------------------------------------

USER_EXCLUDE_LIST = [
    "EURUSD_otc", "EURGBP_otc", "GBPJPY_otc", "CADJPY_otc", "USDJPY_otc",
    "CADCHF_otc", "USDCHF_otc", "EURAUD_otc", "AUDCAD_otc", "GBPCAD_otc",
    "USDCAD_otc", "AUDJPY_otc", "GBPAUD_otc", "EURCHF_otc", "GBPCHF_otc",
    "AUDCHF_otc", "AUDUSD_otc", "EURJPY_otc",
]

OTC_PAIRS_TO_EXCLUDE = set()
for _p in USER_EXCLUDE_LIST:
    OTC_PAIRS_TO_EXCLUDE.add(_p.lower())
    OTC_PAIRS_TO_EXCLUDE.add(_p.upper().replace("_OTC", "-OTC").replace("_otc", "-OTC"))
    OTC_PAIRS_TO_EXCLUDE.add(_p.upper().replace("-OTC", "_OTC"))

PAIR_NAMES = {
    "BRLUSD_otc": "BRL/USD", "USDPKR_otc": "USD/PKR", "USDMXN_otc": "USD/MXN",
    "USDARS_otc": "USD/ARS", "USDBDT_otc": "USD/BDT", "USDCOP_otc": "USD/COP",
    "USDINR_otc": "USD/INR", "USDPHP_otc": "USD/PHP", "USDDZD_otc": "USD/DZD",
    "USDIDR_otc": "USD/IDR", "USDNGN_otc": "USD/NGN", "USDTRY_otc": "USD/TRY",
    "USDZAR_otc": "USD/ZAR", "USDEGP_otc": "USD/EGP", "CADCHF_otc": "CAD/CHF",
    "EURUSD_otc": "EUR/USD", "GBPUSD_otc": "GBP/USD", "USDJPY_otc": "USD/JPY",
    "AUDUSD_otc": "AUD/USD",
}

EMA_PERIOD = 10
RSI_PERIOD = 14


def ema(values: List[float], period: int) -> Optional[float]:
    if len(values) < period:
        return None
    alpha = 2.0 / (period + 1.0)
    ema_val = sum(values[-period:]) / period
    for i in range(-period + 1, 0):
        ema_val = values[i] * alpha + ema_val * (1 - alpha)
    return ema_val


def calculate_rsi(prices: List[float], period: int = 14) -> float:
    if len(prices) < period + 1:
        return 50.0
    gains, losses = [], []
    for i in range(len(prices) - period, len(prices) - 1):
        change = prices[i + 1] - prices[i]
        if change > 0:
            gains.append(change)
            losses.append(0)
        else:
            gains.append(0)
            losses.append(abs(change))
    if not gains or not losses:
        return 50.0
    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def calculate_bollinger(prices: List[float], period: int = 20, std_dev: float = 2.0):
    if len(prices) < period:
        return None, None, None
    window = prices[-period:]
    ma = sum(window) / period
    variance = sum((p - ma) ** 2 for p in window) / period
    std = variance ** 0.5
    return ma, ma + std * std_dev, ma - std * std_dev


def calculate_support_resistance_levels(prices: List[float], lookback: int = 20):
    if len(prices) < lookback:
        return None, None
    recent = prices[-lookback:]
    return min(recent), max(recent)


def calculate_supertrend(candles: List[Dict[str, Any]], period: int = 10, multiplier: float = 3.0):
    if len(candles) < period:
        return [], []
    highs = [c["high"] for c in candles]
    lows = [c["low"] for c in candles]
    closes = [c["close"] for c in candles]

    trs = []
    for i in range(1, len(candles)):
        tr = max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
        trs.append(tr)

    atr_values: List[Optional[float]] = [None] * len(candles)
    for i in range(period, len(candles)):
        atr_values[i] = sum(trs[i - period:i]) / period

    supertrend: List[Optional[float]] = [None] * len(candles)
    trend: List[int] = [0] * len(candles)
    for i in range(period, len(candles)):
        atr = atr_values[i]
        if atr is None:
            continue
        mid = (highs[i] + lows[i]) / 2
        upper = mid + multiplier * atr
        lower = mid - multiplier * atr
        prev = supertrend[i - 1]
        prev_trend = trend[i - 1]
        if prev is None:
            supertrend[i] = lower
            trend[i] = 1
            continue
        if prev_trend == 1:
            supertrend[i] = max(lower, prev) if closes[i] > prev else upper
        else:
            supertrend[i] = min(upper, prev) if closes[i] < prev else lower
        trend[i] = 1 if closes[i] > (supertrend[i] or closes[i]) else -1
    return supertrend, trend


def detect_fvg_gaps(candles: List[Dict[str, Any]], threshold: float = 0.001) -> List[Dict[str, Any]]:
    gaps = []
    for i in range(2, len(candles)):
        a, c = candles[i - 2], candles[i]
        if c["low"] > a["high"]:
            size = c["low"] - a["high"]
            if size / max(a["high"], 1e-9) >= threshold:
                gaps.append({"type": "BULLISH_FVG", "candle_index": i,
                             "start_price": a["high"], "end_price": c["low"]})
        elif c["high"] < a["low"]:
            size = a["low"] - c["high"]
            if size / max(a["low"], 1e-9) >= threshold:
                gaps.append({"type": "BEARISH_FVG", "candle_index": i,
                             "start_price": a["low"], "end_price": c["high"]})
    return gaps


def detect_price_action_patterns(candles: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    patterns = []
    for i in range(1, len(candles)):
        prev, cur = candles[i - 1], candles[i]
        body = abs(cur["close"] - cur["open"])
        upper_wick = cur["high"] - max(cur["open"], cur["close"])
        lower_wick = min(cur["open"], cur["close"]) - cur["low"]
        prev_body = abs(prev["close"] - prev["open"])

        if (cur["close"] > cur["open"] and prev["close"] < prev["open"]
                and cur["close"] >= prev["open"] and cur["open"] <= prev["close"]):
            patterns.append({"type": "BULLISH_ENGULFING", "candle_index": i})
        elif (cur["close"] < cur["open"] and prev["close"] > prev["open"]
              and cur["open"] >= prev["close"] and cur["close"] <= prev["open"]):
            patterns.append({"type": "BEARISH_ENGULFING", "candle_index": i})
        elif body > 0 and lower_wick > body * 2 and upper_wick < body:
            patterns.append({"type": "HAMMER", "candle_index": i})
        elif body > 0 and upper_wick > body * 2 and lower_wick < body:
            patterns.append({"type": "SHOOTING_STAR", "candle_index": i})
        elif prev_body > 0 and body < prev_body * 0.5:
            patterns.append({"type": "DOJI", "candle_index": i})
    return patterns


def analyze_trend_reversal(candles: List[Dict[str, Any]]):
    closes = [c["close"] for c in candles]
    if len(closes) < 20:
        return "SIDEWAYS", None, None, None, "Not enough candles"
    ma20 = ema(closes, 20)
    ma50 = ema(closes, 50)
    rsi = calculate_rsi(closes, 14)
    support, resistance = calculate_support_resistance_levels(closes, lookback=20)
    price = closes[-1]
    if ma20 is None or ma50 is None:
        return "SIDEWAYS", None, support, resistance, "Moving averages unavailable"
    if price > ma20 and ma20 > ma50:
        trend = "UP_TREND"
        if rsi > 70 and resistance and abs(price - resistance) / resistance < 0.005:
            return trend, "POTENTIAL_DOWN_REVERSAL", support, resistance, "Reversal at resistance"
        return trend, None, support, resistance, "Trend follow"
    if price < ma20 and ma20 < ma50:
        trend = "DOWN_TREND"
        if rsi < 30 and support and abs(price - support) / support < 0.005:
            return trend, "POTENTIAL_UP_REVERSAL", support, resistance, "Reversal at support"
        return trend, None, support, resistance, "Trend follow"
    return "SIDEWAYS", None, support, resistance, "Range"


def analyze_market(candles: List[Dict[str, Any]], strategy: str, min_score: int) -> Tuple[Optional[str], float, str]:
    """Returns (direction, score, strategy_used). Mirrors the desktop bot rules."""
    if not candles or len(candles) < max(EMA_PERIOD, RSI_PERIOD):
        return None, 0.0, strategy
    closes = [c["close"] for c in candles]

    if strategy == "EMA_RSI":
        rsi = calculate_rsi(closes, RSI_PERIOD)
        ema_val = ema(closes, EMA_PERIOD)
        if ema_val is None:
            return None, 0.0, strategy
        price = closes[-1]
        direction, score = None, 0
        if price > ema_val and 50 < rsi < 70:
            direction, score = "call", 5
        elif price < ema_val and 30 < rsi < 50:
            direction, score = "put", 5
        elif rsi > 80:
            direction, score = "put", 4
        elif rsi < 20:
            direction, score = "call", 4
        if score < min_score:
            return None, 0.0, strategy
        if len(closes) >= 3:
            recent_up = sum(1 for i in range(-3, 0) if closes[i] > closes[i - 1])
            if direction == "call" and recent_up < 2:
                score -= 1
            elif direction == "put" and recent_up > 1:
                score -= 1
        if score >= min_score:
            return direction, score, strategy
        return None, 0.0, strategy

    if strategy == "Trend":
        if len(closes) < 10:
            return None, 0.0, strategy
        trend_score = sum(1 if closes[i] > closes[i - 1] else -1 for i in range(-5, 0))
        if trend_score >= 3:
            return "call", 4, strategy
        if trend_score <= -3:
            return "put", 4, strategy
        return None, 0.0, strategy

    if strategy == "Bollinger":
        if len(closes) < 20:
            return None, 0.0, strategy
        ma, upper, lower = calculate_bollinger(closes)
        if ma is None:
            return None, 0.0, strategy
        price, prev = closes[-1], closes[-2]
        if price < lower and prev >= lower:
            return "call", 5, strategy
        if price > upper and prev <= upper:
            return "put", 5, strategy
        return None, 0.0, strategy

    if strategy == "Support_Resistance":
        if len(closes) < 20:
            return None, 0.0, strategy
        support, resistance = calculate_support_resistance_levels(closes)
        price, prev = closes[-1], closes[-2]
        if support and resistance:
            if price > resistance and prev <= resistance:
                return "call", 5, strategy
            if price < support and prev >= support:
                return "put", 5, strategy
            if abs(price - resistance) / resistance < 0.001 and price < prev:
                return "put", 4, strategy
            if abs(price - support) / support < 0.001 and price > prev:
                return "call", 4, strategy
        return None, 0.0, strategy

    if strategy == "Trend_Reverse":
        if len(closes) < 30:
            return None, 0.0, strategy
        ma20, ma50 = ema(closes, 20), ema(closes, 50)
        rsi = calculate_rsi(closes, 14)
        support, resistance = calculate_support_resistance_levels(closes, lookback=20)
        price = closes[-1]
        direction, score = None, 0
        if ma20 and ma50:
            if price > ma20 and ma20 > ma50:
                if rsi > 70 and resistance and abs(price - resistance) / resistance < 0.005:
                    direction, score = "put", 5
                else:
                    direction, score = "call", 4
            elif price < ma20 and ma20 < ma50:
                if rsi < 30 and support and abs(price - support) / support < 0.005:
                    direction, score = "call", 5
                else:
                    direction, score = "put", 4
            elif resistance and support:
                mid = (resistance + support) / 2
                if price > mid and rsi < 60:
                    direction, score = "call", 3
                elif price < mid and rsi > 40:
                    direction, score = "put", 3
        if direction and len(candles) > 1:
            if candles[-1].get("volume", 0) > candles[-2].get("volume", 0) * 1.2:
                score += 1
        if direction and score >= min_score:
            return direction, score, strategy
        return None, 0.0, strategy

    if strategy == "Price_Action":
        if len(candles) < 5:
            return None, 0.0, strategy
        patterns = detect_price_action_patterns(candles)
        direction, score = None, 0
        recent = [p for p in patterns if p["candle_index"] >= len(candles) - 3]
        for pattern in recent:
            if pattern["type"] in ("BULLISH_ENGULFING", "HAMMER"):
                direction, score = "call", 5
                break
            if pattern["type"] in ("BEARISH_ENGULFING", "SHOOTING_STAR"):
                direction, score = "put", 5
                break
        if not direction and len(closes) >= 3:
            if closes[-1] > closes[-2] > closes[-3]:
                direction, score = "call", 4
            elif closes[-1] < closes[-2] < closes[-3]:
                direction, score = "put", 4
        if direction and score >= min_score:
            return direction, score, strategy
        return None, 0.0, strategy

    if strategy == "Supertrend":
        if len(candles) < 20:
            return None, 0.0, strategy
        supertrend, trend = calculate_supertrend(candles, period=10, multiplier=3)
        if supertrend and trend and supertrend[-1] is not None:
            price = closes[-1]
            st = supertrend[-1]
            tr = trend[-1]
            if tr == 1 and price > st:
                return "call", 5, strategy
            if tr == -1 and price < st:
                return "put", 5, strategy
            if tr == 1 and price > st * 1.001:
                return "call", 4, strategy
            if tr == -1 and price < st * 0.999:
                return "put", 4, strategy
        return None, 0.0, strategy

    if strategy == "FVG_Strategy":
        if len(candles) < 10:
            return None, 0.0, strategy
        gaps = detect_fvg_gaps(candles)
        price = closes[-1]
        recent = [g for g in gaps if g["candle_index"] >= len(candles) - 5]
        for gap in recent:
            if gap["type"] == "BULLISH_FVG" and price > gap["end_price"]:
                return "call", 5, strategy
            if gap["type"] == "BEARISH_FVG" and price < gap["end_price"]:
                return "put", 5, strategy
        return None, 0.0, strategy

    return None, 0.0, strategy


# ---------------------------------------------------------------------------
# candle handling
# ---------------------------------------------------------------------------


def _ts_seconds(value: Any) -> Optional[int]:
    try:
        ts = int(float(value))
        while ts > 10_000_000_000:
            ts //= 1000
        return ts
    except (TypeError, ValueError):
        return None


def normalize_candles(resp: Any) -> List[Dict[str, Any]]:
    if resp is None:
        return []
    items: List[Any] = []
    if isinstance(resp, dict):
        for key in ("candles", "data", "result", "values", "items"):
            val = resp.get(key)
            if isinstance(val, (list, tuple)):
                items = list(val)
                break
    elif isinstance(resp, (list, tuple)):
        items = list(resp)

    out: List[Dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        ts = _ts_seconds(item.get("timestamp") or item.get("time") or item.get("t") or item.get("at"))
        o = item.get("open", item.get("o"))
        h = item.get("high", item.get("h"))
        l = item.get("low", item.get("l"))
        c = item.get("close", item.get("c"))
        if None in (o, h, l, c):
            continue
        try:
            out.append({
                "timestamp": ts,
                "open": float(o), "high": float(h), "low": float(l), "close": float(c),
                "volume": float(item.get("volume", item.get("v", 0)) or 0),
            })
        except (TypeError, ValueError):
            continue
    return out


def pair_candidates(pair: str) -> List[str]:
    raw = pair.strip()
    upper = raw.upper().replace("-", "_")
    base = upper.replace("_OTC", "")
    seen: List[str] = []
    for c in (raw, f"{base}_otc", f"{base}_OTC", f"{base}-OTC", base):
        if c and c not in seen:
            seen.append(c)
    return seen


def display_name(pair: str) -> str:
    if pair in PAIR_NAMES:
        return PAIR_NAMES[pair]
    return pair.replace("_", "/").replace("-OTC", "/OTC").replace("_otc", "/OTC").upper()


# ---------------------------------------------------------------------------
# Telegram
# ---------------------------------------------------------------------------


def send_telegram(text: str, token: str, chat_id: str) -> Tuple[bool, str]:
    """Posts to Telegram with normal certificate verification."""
    if not token or not chat_id:
        return False, "telegram not configured"
    try:
        import requests

        resp = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            data={"chat_id": chat_id, "text": text, "parse_mode": "HTML",
                  "disable_web_page_preview": True},
            timeout=15,
        )
        if resp.status_code == 200:
            return True, ""
        return False, f"telegram {resp.status_code}: {resp.text[:200]}"
    except Exception as exc:
        return False, f"telegram error: {exc}"


def format_signal_message(sig: Dict[str, Any]) -> str:
    arrow = "🟢 CALL" if sig["direction"] == "call" else "🔴 PUT"
    entry = sig.get("entry_time_display", "")
    expiry = sig.get("expiry_time_display", "")
    utc = sig.get("entry_time_utc", "")
    return (
        f"<b>🎯 {sig['asset_label']}</b>\n"
        f"{arrow}\n"
        f"⏰ <b>دخول عند {entry}</b> — ينتهي {expiry} (دقيقة واحدة)\n"
        f"🕒 غزة {entry} · UTC {utc}\n"
        f"💰 السعر: {sig['price']:.5f}\n"
        f"📊 الثقة: {sig['score']}/5 ({sig['strategy']})\n"
        f"🔗 {sig.get('page_url', '')}"
    )


def format_result_message(sig: Dict[str, Any]) -> str:
    status = sig.get("status")
    if status == "win":
        head = "✅ WIN"
    elif status == "loss":
        head = "❌ LOSS"
    else:
        head = "⚖️ BREAK EVEN"
    return (
        f"<b>{head}</b> — {sig['asset_label']}\n"
        f"إشارة {sig.get('entry_time_display', '')} "
        f"({'CALL' if sig['direction'] == 'call' else 'PUT'})\n"
        f"النتيجة: {sig.get('settle_price', 0):.5f} "
        f"(دخول {sig.get('entry_price', 0):.5f})"
    )


# ---------------------------------------------------------------------------
# the bot
# ---------------------------------------------------------------------------


def _fill_entry_times(sig: Dict[str, Any]) -> None:
    """Adds the timed-entry fields when a signal arrives without them.

    Older runners send only entry_ts; the page and Telegram still need the
    entry minute, the expiry minute and the UTC line.
    """
    try:
        entry_ts = int(sig.get("entry_ts") or 0)
    except (TypeError, ValueError):
        entry_ts = 0
    if not entry_ts:
        return
    entry = datetime.fromtimestamp(entry_ts, tz=DISPLAY_TZ)
    expiry = entry + timedelta(minutes=1)
    sig.setdefault("entry_time", entry.isoformat(timespec="seconds"))
    sig.setdefault("entry_time_display", entry.strftime("%H:%M"))
    sig.setdefault("entry_time_utc", entry.astimezone(UTC_TZ).strftime("%H:%M"))
    sig.setdefault("expiry_minutes", 1)
    sig.setdefault("expiry_time_display", expiry.strftime("%H:%M"))
    sig.setdefault("expiry_time_utc", expiry.astimezone(UTC_TZ).strftime("%H:%M"))
    sig.setdefault("expiry_ts", entry_ts + 60)
    sig.setdefault("timezone_label", _DISPLAY_TZ_NAME)


class QuotexSignalBot:
    def __init__(self, config: Optional[Dict[str, Any]] = None) -> None:
        self.config = config or load_config()
        self.client: Any = None
        self.signals: deque = deque(maxlen=MAX_KEPT_SIGNALS)
        self.lock = threading.RLock()
        self.running = False
        self.thread: Optional[threading.Thread] = None
        self.loop: Optional[asyncio.AbstractEventLoop] = None
        self.status: Dict[str, Any] = {
            "state": "idle",
            "connected": False,
            "last_error": "",
            "last_cycle_at": None,
            "last_cycle_seconds": None,
            "cycles": 0,
            "pairs_scanned": 0,
            "signals_total": 0,
            "telegram_ok": 0,
            "telegram_error": "",
            "started_at": None,
        }
        self._signal_seq = 0
        # Optional callable that returns a login code when the broker asks for
        # one. The PC runner sets it to an interactive prompt; on the server it
        # stays None because there is nobody to type into a console.
        self.otp_provider = None
        self._load_from_disk()

    # -- persistence ------------------------------------------------------
    def _data_file(self) -> str:
        return self.config.get("data_file") or "/tmp/quotex_signals.json"

    def _load_from_disk(self) -> None:
        path = self._data_file()
        try:
            with open(path, "r", encoding="utf-8") as fh:
                payload = json.load(fh)
            for sig in payload.get("signals", [])[-MAX_KEPT_SIGNALS:]:
                if isinstance(sig, dict) and sig.get("id"):
                    self.signals.append(sig)
            self._signal_seq = max([int(s.get("seq", 0)) for s in self.signals] + [0])
        except FileNotFoundError:
            pass
        except Exception as exc:
            LOG.warning("could not read %s: %s", path, exc)

    def _save_to_disk(self) -> None:
        path = self._data_file()
        try:
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump({"signals": list(self.signals)}, fh, ensure_ascii=False)
            os.replace(tmp, path)
        except Exception as exc:
            LOG.warning("could not write %s: %s", path, exc)

    # -- state for the page ----------------------------------------------
    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            signals = list(self.signals)
            status = dict(self.status)
        cfg = self.config
        return {
            "ok": True,
            "enabled": cfg.get("enabled", True),
            "configured": bool(cfg.get("email") and cfg.get("password")),
            "running": self.running,
            "strategy": cfg.get("strategy"),
            "timeframe": cfg.get("timeframe"),
            "interval": [cfg.get("interval_min"), cfg.get("interval_max")],
            "min_score": cfg.get("min_score"),
            "telegram_configured": bool(cfg.get("telegram_token") and cfg.get("telegram_chat_id")),
            "push_configured": bool(cfg.get("push_url")),
            "status": status,
            "signals": list(reversed(signals)),
            "server_time": datetime.now(DISPLAY_TZ).isoformat(timespec="seconds"),
        }

    def _add_signal(self, sig: Dict[str, Any]) -> None:
        with self.lock:
            self._signal_seq += 1
            sig["seq"] = self._signal_seq
            self.signals.append(sig)
            self.status["signals_total"] = int(self.status.get("signals_total", 0)) + 1
            self._save_to_disk()

    def _update_signal(self, sig_id: str, **fields: Any) -> Optional[Dict[str, Any]]:
        with self.lock:
            for sig in self.signals:
                if sig.get("id") == sig_id:
                    sig.update(fields)
                    self._save_to_disk()
                    return dict(sig)
        return None

    # -- quotex plumbing --------------------------------------------------
    async def _maybe_await(self, value: Any) -> Any:
        if asyncio.iscoroutine(value) or isinstance(value, asyncio.Future):
            return await value
        return value

    async def force_reconnect(self, reason: str = "") -> bool:
        """Drops the current session and connects again.

        A websocket can stay up while its candle channel silently stops
        delivering, which looks exactly like every pair timing out.
        """
        LOG.warning("reconnecting%s", (": " + reason) if reason else "")
        old = self.client
        self.client = None
        self.status["connected"] = False
        if old is not None:
            try:
                await asyncio.wait_for(self._maybe_await(old.close()), timeout=10)
            except Exception:
                pass
        return await self.ensure_connected()

    async def ensure_connected(self) -> bool:
        if self.client is not None:
            try:
                if await self._maybe_await(self.client.check_connect()):
                    self.status["connected"] = True
                    if self.status.get("state") in ("idle", "starting", "disconnected", "error"):
                        self.status["state"] = "running"
                    return True
            except Exception:
                pass

        if self.client is None:
            try:
                from pyquotex.stable_api import Quotex
            except Exception as exc:
                self.status["last_error"] = f"pyquotex import failed: {exc}"
                self.status["state"] = "error"
                return False

            kwargs: Dict[str, Any] = {
                "email": self.config["email"],
                "password": self.config["password"],
                "lang": self.config.get("lang") or "en",
                "on_otp_callback": self._on_otp,
            }
            if self.config.get("host"):
                kwargs["host"] = self.config["host"]
            if self.config.get("proxy"):
                kwargs["proxies"] = {"http": self.config["proxy"], "https": self.config["proxy"]}
            self.client = Quotex(**kwargs)

        for attempt in range(3):
            try:
                ok, msg = await self._maybe_await(self.client.connect())
                if ok:
                    self.status["connected"] = True
                    self.status["last_error"] = ""
                    self.status["state"] = "running"
                    return True
                self.status["last_error"] = str(msg)[:300]
            except Exception as exc:
                self.status["last_error"] = f"{type(exc).__name__}: {exc}"[:300]
            await asyncio.sleep(2 + attempt * 2)

        self.status["connected"] = False
        self.status["state"] = "disconnected"
        return False

    def _on_otp(self, *args: Any, **kwargs: Any) -> Any:
        """Hands the login code back to pyquotex.

        With a provider set (the PC runner) the user types the code. Without
        one (the server) there is no console, so it reports and returns None.
        """
        message = ""
        for arg in args:
            if isinstance(arg, str):
                message = arg
                break
        if self.otp_provider is not None:
            try:
                code = self.otp_provider(message)
            except Exception as exc:
                LOG.warning("otp provider failed: %s", exc)
                code = None
            if code:
                with self.lock:
                    self.status["last_error"] = ""
                    self.status["otp_used"] = int(self.status.get("otp_used", 0)) + 1
                return code
            return None
        LOG.warning("Quotex asked for an email/2FA code; this build cannot answer it.")
        self.status["last_error"] = (
            "Quotex asked for an email verification code (2FA). Run the runner on a "
            "PC and type the code when it asks, or log in once from a normal browser "
            "for this account so the device is trusted."
        )
        return None

    async def _payout_map(self) -> Dict[str, float]:
        try:
            data = await self._maybe_await(self.client.get_payment())
        except Exception as exc:
            LOG.warning("get_payment failed: %s", exc)
            return {}
        out: Dict[str, float] = {}
        if not isinstance(data, dict):
            return out
        for asset, raw in data.items():
            payout = 0.0
            if isinstance(raw, dict):
                for key in ("payment", "turbo_payment", "payout", "profit", "yield"):
                    if key in raw and raw[key] is not None:
                        try:
                            payout = float(raw[key])
                            break
                        except (TypeError, ValueError):
                            continue
            else:
                try:
                    payout = float(raw)
                except (TypeError, ValueError):
                    payout = 0.0
            if payout >= 300:
                payout -= 300
            elif 0 < payout <= 1:
                payout *= 100.0
            out[asset] = payout
        return out

    async def pick_pairs(self) -> List[str]:
        if self.config.get("assets"):
            return list(self.config["assets"])[: self.config["max_pairs"]]

        payouts = await self._payout_map()
        chosen: List[str] = []
        for asset, payout in payouts.items():
            if not asset:
                continue
            if payout < self.config["min_payout"]:
                continue
            # same exclusion rule as the desktop bot: only the pairs on its
            # block list are skipped, other OTC pairs stay eligible.
            check = asset.lower().replace("-otc", "_otc")
            if check in OTC_PAIRS_TO_EXCLUDE:
                continue
            if self.config.get("include_otc") is False and "_otc" in check:
                continue
            chosen.append(asset)

        if not chosen:
            chosen = [a for a in PAIR_NAMES if a.lower() not in OTC_PAIRS_TO_EXCLUDE]

        if self.config.get("sort_by_payout"):
            chosen.sort(key=lambda a: (-payouts.get(a, 0), a))
        # no alphabetical sort: the desktop bot keeps the broker's asset order
        return chosen[: self.config["max_pairs"]]

    async def fetch_candles(self, asset: str) -> List[Dict[str, Any]]:
        period = int(self.config["timeframe"])
        limit = CANDLE_HISTORY_FOR_CHART
        for candidate in pair_candidates(asset):
            for fn_name, args in (
                ("get_candles", (candidate, None, limit, period)),
                ("get_candle_v2", (candidate, period)),
                ("get_realtime_candles", (candidate,)),
            ):
                fn = getattr(self.client, fn_name, None)
                if not callable(fn):
                    continue
                try:
                    resp = await self._maybe_await(fn(*args))
                    candles = normalize_candles(resp)
                    if len(candles) >= 15:
                        candles.sort(key=lambda c: c["timestamp"] or 0)
                        return candles[-limit:]
                except Exception as exc:
                    LOG.debug("candles %s %s failed: %s", fn_name, candidate, exc)
                    continue
        return []

    async def analyze_pair(self, asset: str) -> Optional[Dict[str, Any]]:
        candles = await self.fetch_candles(asset)
        if len(candles) < 20:
            return None
        closes = [c["close"] for c in candles]
        price_range = max(closes) - min(closes)
        avg_price = sum(closes) / len(closes) or 1e-9
        if price_range / avg_price > 0.1:  # same spike filter as the desktop bot
            return None
        # score with no threshold so a near miss can be logged, then filter
        direction, score, strategy = analyze_market(candles, self.config["strategy"], 0)
        if not direction:
            return None
        if score < self.config["min_score"]:
            return {"below": True, "direction": direction, "score": score,
                    "strategy": strategy, "candles": candles, "price": closes[-1]}
        return {"direction": direction, "score": score, "strategy": strategy,
                "candles": candles, "price": closes[-1]}

    async def run_cycle(self) -> None:
        started = time.time()
        if not await self.ensure_connected():
            self.status["state"] = "disconnected"
            return

        pairs = await self.pick_pairs()
        self.status["pairs_scanned"] = len(pairs)

        # One pair at a time: pyquotex stores the candles of every request in a
        # single shared slot on the client, so parallel fetches overwrite each
        # other and can wait forever. Rotate the start pair each cycle instead,
        # so all pairs still get covered within a few cycles.
        offset = int(self.status.get("pair_offset") or 0) % len(pairs)
        ordered = pairs[offset:] + pairs[:offset]

        per_pair = float(self.config.get("pair_timeout") or 20.0)
        deadline = time.time() + float(self.config.get("cycle_budget") or 240.0)

        best: Optional[Dict[str, Any]] = None
        best_asset = ""
        near: List[Tuple[str, float, str]] = []
        failed: List[str] = []
        done = 0
        consecutive_fail = 0
        reconnects = 0
        for asset in ordered:
            if time.time() > deadline:
                LOG.info("cycle budget reached after %s pairs", done)
                break
            pair_started = time.time()
            try:
                result = await asyncio.wait_for(self.analyze_pair(asset), timeout=per_pair)
            except asyncio.TimeoutError:
                failed.append(asset)
                LOG.warning("analyze %s timed out after %.0fs", asset, time.time() - pair_started)
                continue
            except Exception as exc:
                failed.append(asset)
                LOG.warning("analyze %s failed after %.0fs: %s", asset, time.time() - pair_started, exc)
                continue
            if result is None:
                failed.append(asset)
                consecutive_fail += 1
                if done == 0 and consecutive_fail >= 6 and reconnects < 1:
                    reconnects += 1
                    if await self.force_reconnect("%s pairs with no candles" % consecutive_fail):
                        consecutive_fail = 0
                continue
            done += 1
            consecutive_fail = 0
            if result.get("below"):
                near.append((asset, result["score"], result["direction"]))
                continue
            if best is None or result["score"] > best["score"]:
                best, best_asset = result, asset

        self.status["cycles"] = int(self.status.get("cycles", 0)) + 1
        self.status["last_cycle_at"] = datetime.now(DISPLAY_TZ).isoformat(timespec="seconds")
        self.status["last_cycle_seconds"] = round(time.time() - started, 1)

        # continue where this cycle stopped, so the budget covers every pair
        # over the next few cycles instead of always rescanning the first ones
        self.status["pair_offset"] = (offset + max(1, done)) % len(pairs)

        LOG.info(
            "cycle %s done: %s of %s pairs in %.0fs, best=%s",
            self.status.get("cycles"), done, len(ordered), time.time() - started,
            ("%s score %s" % (best_asset, best.get("score"))) if best else "none",
        )
        if near:
            near.sort(key=lambda x: -x[1])
            LOG.info("near misses: %s",
                     ", ".join("%s %s %s" % (a, d.upper(), s) for a, s, d in near[:6]))
        if failed:
            LOG.info("no candles for %s pair(s): %s",
                     len(failed), ", ".join(failed[:8]))

        if best:
            await self._emit_signal(best_asset, best)

    def _post_push(self, sig: Dict[str, Any]) -> bool:
        """Sends one signal to the web page when push mode is configured.

        Used by the PC runner: the engine runs on the user's machine and the
        page only stores what arrives here.
        """
        url = self.config.get("push_url")
        if not url:
            return False
        try:
            import requests

            if self.config.get("push_full_list"):
                batch = list(self.signals)
                if sig not in batch:
                    batch.append(sig)
                payload = {"signals": batch[-20:]}
            else:
                payload = {"signals": [sig]}
            resp = requests.post(
                url,
                json=payload,
                headers={"X-Quotex-Token": self.config.get("push_token", "")},
                timeout=20,
            )
            ok = resp.status_code == 200
            with self.lock:
                if ok:
                    self.status["push_ok"] = int(self.status.get("push_ok", 0)) + 1
                    self.status["push_error"] = ""
                else:
                    self.status["push_error"] = f"HTTP {resp.status_code}: {resp.text[:120]}"
            if not ok:
                LOG.warning("push failed: %s", self.status.get("push_error"))
            return ok
        except Exception as exc:
            with self.lock:
                self.status["push_error"] = f"{type(exc).__name__}: {exc}"[:200]
            LOG.warning("push failed: %s", self.status.get("push_error"))
            return False

    def ingest_signals(self, items: List[Dict[str, Any]]) -> int:
        """Merges signals pushed from another machine into the store.

        New signals and settled results are also mirrored to Telegram when the
        bot token is configured on this server, so the runner on the user's PC
        never has to hold the Telegram token.
        """
        stored = 0
        fresh: List[Dict[str, Any]] = []
        settled: List[Dict[str, Any]] = []
        with self.lock:
            by_id = {s.get("id"): s for s in self.signals}
            for item in items:
                if not isinstance(item, dict):
                    continue
                sid = item.get("id")
                if not sid:
                    continue
                if sid in by_id:
                    before = by_id[sid].get("status")
                    # an update may carry only the fields that changed
                    by_id[sid].update(item)
                    after = by_id[sid].get("status")
                    if before == "pending" and after in ("win", "loss", "even"):
                        settled.append(dict(by_id[sid]))
                elif item.get("asset") and item.get("direction"):
                    _fill_entry_times(item)
                    self._signal_seq += 1
                    item.setdefault("seq", self._signal_seq)
                    self.signals.append(item)
                    self.status["signals_total"] = int(self.status.get("signals_total", 0)) + 1
                    fresh.append(dict(item))
                else:
                    continue
                stored += 1
            if stored:
                self._save_to_disk()
        for sig in fresh:
            self._post_telegram(format_signal_message(sig))
        for sig in settled:
            if self.config.get("post_results"):
                self._post_telegram(format_result_message(sig))
        return stored

    def _post_telegram(self, text: str) -> Tuple[bool, str]:
        """Posts only when a bot token is configured; silent otherwise."""
        if not (self.config.get("telegram_token") and self.config.get("telegram_chat_id")):
            return False, ""
        ok, err = send_telegram(text, self.config["telegram_token"], self.config["telegram_chat_id"])
        with self.lock:
            if ok:
                self.status["telegram_ok"] = int(self.status.get("telegram_ok", 0)) + 1
                self.status["telegram_error"] = ""
            else:
                self.status["telegram_error"] = err[:200]
        return ok, err

    async def _emit_signal(self, asset: str, result: Dict[str, Any]) -> None:
        now = datetime.now(DISPLAY_TZ)
        entry = (now + timedelta(minutes=1)).replace(second=0, microsecond=0)
        sig_id = f"{int(time.time())}-{asset}"
        sig = {
            "id": sig_id,
            "asset": asset,
            "asset_label": display_name(asset),
            "direction": result["direction"],
            "score": result["score"],
            "strategy": result["strategy"],
            "price": round(float(result["price"]), 6),
            "created_at": now.isoformat(timespec="seconds"),
            "entry_time": entry.isoformat(timespec="seconds"),
            "entry_time_display": entry.strftime("%H:%M"),
            "entry_time_utc": entry.astimezone(UTC_TZ).strftime("%H:%M"),
            "entry_ts": int(entry.timestamp()),
            # a Quotex binary trade on this signal runs for exactly one candle
            "expiry_minutes": 1,
            "expiry_time_display": (entry + timedelta(minutes=1)).strftime("%H:%M"),
            "expiry_time_utc": (entry + timedelta(minutes=1)).astimezone(UTC_TZ).strftime("%H:%M"),
            "expiry_ts": int(entry.timestamp()) + 60,
            "timezone_label": _DISPLAY_TZ_NAME,
            "status": "pending",
            "settle_price": None,
            "entry_price": None,
            "telegram": False,
            "page_url": _env("QUOTEX_PAGE_URL", "https://m15-sniper-web.onrender.com"),
            "closes": [round(c["close"], 6) for c in result["candles"][-CANDLE_HISTORY_FOR_CHART:]],
        }
        self._add_signal(sig)
        LOG.info("signal %s %s score=%s", asset, sig["direction"], sig["score"])

        ok, err = self._post_telegram(format_signal_message(sig))
        self._update_signal(sig_id, telegram=ok)
        self._post_push(sig)

    async def settle_pending(self) -> None:
        """Checks each pending signal against the candle of its entry minute."""
        now_ts = int(time.time())
        with self.lock:
            pending = [dict(s) for s in self.signals if s.get("status") == "pending"]
        for sig in pending:
            entry_ts = int(sig.get("entry_ts") or 0)
            if not entry_ts or now_ts < entry_ts + int(self.config["timeframe"]) + 5:
                continue
            if not await self.ensure_connected():
                return
            candles = await self.fetch_candles(sig["asset"])
            target = None
            for candle in candles:
                ts = candle.get("timestamp") or 0
                if entry_ts <= ts < entry_ts + int(self.config["timeframe"]):
                    target = candle
            if target is None:
                if now_ts > entry_ts + 900:
                    self._update_signal(sig["id"], status="unknown")
                continue
            entry_price = float(target["open"])
            settle_price = float(target["close"])
            if abs(settle_price - entry_price) < 1e-9:
                status = "even"
            elif sig["direction"] == "call":
                status = "win" if settle_price > entry_price else "loss"
            else:
                status = "win" if settle_price < entry_price else "loss"
            updated = self._update_signal(sig["id"], status=status,
                                          entry_price=entry_price, settle_price=settle_price)
            if updated:
                self._post_push(updated)
                if self.config.get("post_results"):
                    self._post_telegram(format_result_message(updated))

    async def _loop(self) -> None:
        self.running = True
        self.status["state"] = "starting"
        self.status["started_at"] = datetime.now(DISPLAY_TZ).isoformat(timespec="seconds")
        LOG.info("quotex signal loop starting (strategy=%s)", self.config["strategy"])
        while self.running:
            try:
                await self.run_cycle()
            except Exception as exc:
                LOG.exception("cycle failed: %s", exc)
                self.status["last_error"] = f"{type(exc).__name__}: {exc}"[:300]
            try:
                await self.settle_pending()
            except Exception as exc:
                LOG.warning("settle failed: %s", exc)
            if self.config.get("cycle_seconds"):
                delay = max(5, int(self.config["cycle_seconds"]))
            else:
                delay = random.randint(self.config["interval_min"], self.config["interval_max"])
            self.status["next_cycle_in"] = delay
            for _ in range(delay):
                if not self.running:
                    break
                await asyncio.sleep(1)

    # -- lifecycle --------------------------------------------------------
    def start(self) -> bool:
        if self.thread and self.thread.is_alive():
            return True
        if not self.config.get("enabled"):
            self.status["state"] = "disabled"
            return False
        if not (self.config.get("email") and self.config.get("password")):
            self.status["state"] = "not_configured"
            self.status["last_error"] = "QUOTEX_EMAIL / QUOTEX_PASSWORD are not set"
            return False

        def runner() -> None:
            loop = asyncio.new_event_loop()
            self.loop = loop
            asyncio.set_event_loop(loop)
            try:
                loop.run_until_complete(self._loop())
            except Exception as exc:  # pragma: no cover
                LOG.exception("loop died: %s", exc)
                self.status["state"] = "error"
                self.status["last_error"] = f"{type(exc).__name__}: {exc}"[:300]
            finally:
                try:
                    loop.close()
                except Exception:
                    pass

        self.thread = threading.Thread(target=runner, name="quotex-signals", daemon=True)
        self.thread.start()
        return True

    def force_cycle(self) -> bool:
        """Runs one scan immediately (used by the page's manual button)."""
        if not self.running:
            return self.start()
        if not self.loop:
            return False
        try:
            asyncio.run_coroutine_threadsafe(self.run_cycle(), self.loop)
            return True
        except Exception as exc:
            LOG.warning("force cycle failed: %s", exc)
            return False

    def stop(self) -> None:
        self.running = False


# ---------------------------------------------------------------------------
# module level singleton used by the web server
# ---------------------------------------------------------------------------

_bot: Optional[QuotexSignalBot] = None
_bot_lock = threading.Lock()


def get_bot() -> QuotexSignalBot:
    global _bot
    with _bot_lock:
        if _bot is None:
            _bot = QuotexSignalBot()
        return _bot


def start_background() -> bool:
    bot = get_bot()
    return bot.start()


def get_state() -> Dict[str, Any]:
    return get_bot().snapshot()
