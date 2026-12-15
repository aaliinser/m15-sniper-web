import os
import math
import logging
import re
import time
import datetime
import threading
from email.utils import parsedate_to_datetime
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
import requests
from requests.adapters import HTTPAdapter
import numpy as np
import pandas as pd
from fastapi import FastAPI, Query
from fastapi.responses import FileResponse, JSONResponse

# Save as an importable Python file (for example main.py); start with uvicorn main:app.
# Dependencies: fastapi, uvicorn, requests, numpy, pandas, tzdata.
# Protect deployments exposed to the internet at the hosting layer. This file
# preserves the original routes, including process-local Autopilot status only.
# Use one instance and one worker: separate processes do not share the cache,
# request limits, Autopilot status or protective cooldowns. They reset on restart.
# Start command example: uvicorn main:app --host 0.0.0.0 --port "$PORT" --workers 1.
app = FastAPI(title="M15 Sniper PRO | Multi-Strategy Engine")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
logger = logging.getLogger(__name__)

# ==========================================
# 1. API Keys & Core Configuration
#    يُفضّل وضع المفاتيح في Environment Variables على Render:
#    TWELVE_DATA_KEYS="key1,key2,key3"
#    FINNHUB_API_KEY="your_finnhub_key"
# ==========================================
_DEFAULT_TD_KEYS = [
    "",  # PLACEHOLDER: TWELVE_DATA_KEY_1
    "",  # PLACEHOLDER: TWELVE_DATA_KEY_2
    "",  # PLACEHOLDER: TWELVE_DATA_KEY_3
]
_env_td_keys = [
    k.strip() for k in os.environ.get("TWELVE_DATA_KEYS", "").split(",") if k.strip()
]
TWELVE_DATA_KEYS = _env_td_keys if _env_td_keys else _DEFAULT_TD_KEYS

FINNHUB_API_KEY = (
    os.environ.get("FINNHUB_API_KEY", "").strip()
    or ""  # PLACEHOLDER: FINNHUB_API_KEY
)

UTC_TZ = datetime.timezone.utc
try:
    DISPLAY_TZ = ZoneInfo("Asia/Gaza")
except ZoneInfoNotFoundError as exc:
    raise RuntimeError("Gaza timezone data is missing; install the tzdata package.") from exc

# ساعات العمل المعتمدة لجميع الاستراتيجيات بتوقيت غزة: من 10:00 صباحاً حتى 10:00 مساءً (10:00 -> 21:59)
TRADING_START_HOUR = 10
TRADING_END_HOUR = 22

key_lock = threading.Lock()
cache_lock = threading.Lock()
autopilot_lock = threading.Lock()
cooldown_lock = threading.Lock()

current_key_index = 0
provider_retry_at = 0.0
key_cooldowns = {i: 0.0 for i in range(len(TWELVE_DATA_KEYS))}

# تجميد الزوج 15 دقيقة بعد الإشارة في الوضع الدفاعي v5.3 (لكل زوج وفريم، مع السماح بإعادة قراءة نفس الشمعة)
PAIR_SIGNAL_COOLDOWN = {}
PAIR_COOLDOWN_SECONDS = 900
PAIR_COOLDOWN_CANDLE_GRACE_SECONDS = 60

AUTO_PILOT_DURATION_SECONDS = 6 * 3600
AUTO_PILOT_STATE = {
    "active": False,
    "expires_at": 0.0,
}

# كاش ذكي يتحقق من اكتمال إغلاق الشمعة الأخيرة قبل منحه مدة صلاحية طويلة
CACHE_STORE = {}
CACHE_TTL_BY_TF = {
    "1M": 55,
    "5M": 290,
    "15M": 890,
    "1H": 3590,
}
INCOMPLETE_CANDLE_TTL = 6
STALE_MAX_AGE_SECONDS = 900

CACHE_MAX_ENTRIES = 256
MIN_SOURCE_CANDLES = 205
MIN_CLOSED_CANDLES = 201
# Bounded same-series locks prevent duplicate overlapping upstream requests.
fetch_locks = tuple(threading.Lock() for _ in range(64))
SYMBOL_RE = re.compile(r"[A-Z]{3}/[A-Z]{3}")
thread_local = threading.local()
# Bound outbound concurrency, not the number of plan credits consumed.
MAX_UPSTREAM_IN_FLIGHT = 2
upstream_slots = threading.BoundedSemaphore(MAX_UPSTREAM_IN_FLIGHT)
LATE_CANDLE_REASON = "آخر شمعة مغلقة لم تصل بعد. أعد المحاولة بعد ثوانٍ."
SCAN_BUSY_REASON = "فحص آخر قيد التنفيذ. أعد المحاولة بعد انتهائه."
SCAN_ROLLOVER_REASON = "تغيّرت الشمعة أثناء الفحص. أعد الفحص للشمعة الجديدة."


class _SingleFlight:
    """Share only an in-flight result; completed failures are not cached."""

    def __init__(self, max_active=None):
        self.lock = threading.Lock()
        self.pending = {}
        self.max_active = max_active

    def run(self, key, work):
        with self.lock:
            future = self.pending.get(key)
            leader = future is None
            if leader:
                if self.max_active is not None and len(self.pending) >= self.max_active:
                    return None
                future = Future()
                self.pending[key] = future
        if not leader:
            return future.result()
        try:
            result = work()
        except BaseException as exc:
            with self.lock:
                self.pending.pop(key)
                future.set_exception(exc)
            raise
        with self.lock:
            self.pending.pop(key)
            future.set_result(result)
        return result


fetch_flights = _SingleFlight()
scan_flights = _SingleFlight(max_active=1)


def get_http_session():
    if not hasattr(thread_local, "session"):
        s = requests.Session()
        adapter = HTTPAdapter(pool_connections=12, pool_maxsize=12)
        s.mount("https://", adapter)
        s.headers.update({"User-Agent": "M15-Sniper-PRO/11.0-Production"})
        thread_local.session = s
    return thread_local.session


# الأزواج الـ 19 المعتمدة (14 أساسية + جميع أزواج الدولار الرئيسية)
PAIRS_19 = [
    "AUD/JPY", "CAD/JPY", "AUD/CAD", "GBP/AUD", "GBP/NZD",
    "USD/CAD", "EUR/JPY", "CHF/JPY", "EUR/GBP", "GBP/JPY",
    "EUR/AUD", "EUR/NZD", "EUR/USD", "GBP/CAD",
    "USD/JPY", "GBP/USD", "USD/CHF", "AUD/USD", "NZD/USD",
]

TIMEFRAME_MAP = {
    "1M": "1min",
    "5M": "5min",
    "15M": "15min",
    "1H": "1h",
}

TIMEFRAME_SECONDS = {
    "1M": 60,
    "5M": 300,
    "15M": 900,
    "1H": 3600,
}

STRATEGY_META = {
    "1": {
        "name": "1. v1 A+ الأساسية (BB20 + RSI14)",
        "timeframe": "15M",
        "expiry": "15د",
        "indicators_desc": "BB(20, 2.0) + RSI(14 ≤30/≥70) + EMA(200) + ATR(14) | 10:00 ص – 10:00 م",
    },
    "2": {
        "name": "2. V1_Original",
        "timeframe": "15M",
        "expiry": "30د",
        "indicators_desc": "BB(20, 2.0) + RSI(7) + ADX(14) | بدون JPY | 10:00 ص – 10:00 م",
    },
    "3": {
        "name": "3. S3_Calm_Plus_Day",
        "timeframe": "15M",
        "expiry": "30د",
        "indicators_desc": "BB(15, 2.0) + RSI(14) + ADX(14) | بدون JPY | 10:00 ص – 10:00 م",
    },
    "4": {
        "name": "4. F4_Z2.0_R14_32",
        "timeframe": "5M",
        "expiry": "5د",
        "indicators_desc": "Z-Score(20, ±2.0) + BB(20, 2.0) + RSI(14) + ADX(14) | 10:00 ص – 10:00 م",
    },
    "5": {
        "name": "5. Stochastic Extreme",
        "timeframe": "1H",
        "expiry": "60د",
        "indicators_desc": "Stochastic(9, 5) + EMA(200) | 10:00 ص – 10:00 م",
    },
    "6": {
        "name": "6. v5.3 الدفاعية",
        "timeframe": "15M",
        "expiry": "15د",
        "indicators_desc": "BB(15, 2.3) + EMA(200) + تجميد حماية | 10:00 ص – 10:00 م",
    },
}


def normalize_timeframe(raw_tf):
    tf = str(raw_tf or "5M").strip().upper()
    return tf if tf in TIMEFRAME_MAP else "5M"


def get_expiry_label(strategy_id, timeframe):
    tf = normalize_timeframe(timeframe)
    if strategy_id in ("2", "3"):
        return "30د" if tf == "15M" else ("10د" if tf == "5M" else "60د")
    if strategy_id == "5":
        return "60د"
    if tf == "1M":
        return "1د"
    if tf == "5M":
        return "5د"
    if tf == "1H":
        return "60د"
    return "15د"


def check_trading_hours(now_dt=None):
    """فحص موحّد لجميع الاستراتيجيات: العمل فقط من 10:00 صباحاً حتى 10:00 مساءً بتوقيت غزة (الإثنين–الجمعة)."""
    if now_dt is None:
        local_now = datetime.datetime.now(DISPLAY_TZ)
    elif now_dt.tzinfo is None or now_dt.utcoffset() is None:
        local_now = now_dt.replace(tzinfo=DISPLAY_TZ)
    else:
        local_now = now_dt.astimezone(DISPLAY_TZ)
    time_str = local_now.strftime("%H:%M")
    if local_now.weekday() >= 5:
        return (
            False,
            time_str,
            "السوق مغلق (عطلة نهاية الأسبوع) — يعمل البوت من الإثنين للجمعة (10:00 ص – 10:00 م بتوقيت غزة).",
        )
    if not (TRADING_START_HOUR <= local_now.hour < TRADING_END_HOUR):
        return (
            False,
            time_str,
            f"خارج ساعات العمل المعتمدة (10:00 صباحاً – 10:00 مساءً بتوقيت غزة | الوقت الآن {time_str}).",
        )
    return True, time_str, ""


def safe_round(val, digits):
    if val is None:
        return None
    try:
        f = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(f):
        return None
    return round(f, digits)


def safe_float(val, default=0.0):
    try:
        f = float(val)
        return f if math.isfinite(f) else default
    except (TypeError, ValueError, OverflowError):
        return default


def normalize_symbol(raw_sym):
    sym = str(raw_sym or "AUD/JPY").strip().upper()
    if "/" not in sym and len(sym) == 6:
        sym = f"{sym[:3]}/{sym[3:]}"
    return sym


def normalize_strategy(raw_strat):
    s = str(raw_strat or "0").strip().lower()
    if s in ("0", "all", "auto") or "0." in s:
        return "0"
    if s in ("1", "sniper", "a+", "v1_aplus", "default") or "1." in s:
        return "1"
    if s in ("2", "v1_original", "v1_orig") or "2." in s:
        return "2"
    if s in ("3", "s3", "s3_calm_plus_day", "calm") or "3." in s:
        return "3"
    if s in ("4", "f4", "f4_z2.5_r14_25", "f4_z2.15_r14_30", "f4_z2.0_r14_32", "z2.5", "z2.15", "z2.0") or "4." in s:
        return "4"
    if s in ("5", "stoch", "h1") or "5." in s:
        return "5"
    if s in ("6", "v53", "v5.3", "defensive") or "6." in s:
        return "6"
    return "0"


def get_price_decimals(symbol):
    return 3 if "JPY" in symbol else 5


def get_available_key_index(now_ts, attempted):
    global current_key_index
    with key_lock:
        if now_ts < provider_retry_at:
            return None
        num_keys = len(TWELVE_DATA_KEYS)
        for offset in range(num_keys):
            idx = (current_key_index + offset) % num_keys
            if (TWELVE_DATA_KEYS[idx] and idx not in attempted
                    and now_ts >= key_cooldowns.get(idx, 0.0)):
                current_key_index = (idx + 1) % num_keys
                return idx
        return None


def mark_key_cooldown(idx, seconds=55.0):
    with key_lock:
        key_cooldowns[idx] = max(key_cooldowns.get(idx, 0.0), time.monotonic() + seconds)


def mark_provider_backoff(seconds):
    global provider_retry_at
    with key_lock:
        provider_retry_at = max(provider_retry_at, time.monotonic() + seconds)


def cleanup_cache(now_ts):
    with cache_lock:
        expired = [
            k
            for k, (ts, ttl, _) in CACHE_STORE.items()
            if (now_ts - ts) >= max(ttl, STALE_MAX_AGE_SECONDS)
        ]
        for k in expired:
            CACHE_STORE.pop(k, None)


def check_autopilot_state():
    now_ts = time.monotonic()
    with autopilot_lock:
        if AUTO_PILOT_STATE["active"] and now_ts >= AUTO_PILOT_STATE["expires_at"]:
            AUTO_PILOT_STATE["active"] = False
            AUTO_PILOT_STATE["expires_at"] = 0.0
        active = AUTO_PILOT_STATE["active"]
        remaining = (
            max(0, int(AUTO_PILOT_STATE["expires_at"] - now_ts)) if active else 0
        )
        return active, remaining


# ==========================================
# 2. Fetch Candles (Freshness-Verified Cache — No Silent Stale Signals)
# ==========================================
def expected_closed_open_ts(now_ts, tf_sec):
    """Epoch time of the latest candle that should have fully closed."""
    return (int(now_ts // tf_sec) - 1) * tf_sec


def retry_after_seconds(raw_header):
    if raw_header:
        seconds = safe_float(raw_header, None)
        if seconds is None:
            try:
                deadline = parsedate_to_datetime(raw_header)
                if deadline.tzinfo is None:
                    deadline = deadline.replace(tzinfo=UTC_TZ)
                seconds = (deadline - datetime.datetime.now(UTC_TZ)).total_seconds()
            except (TypeError, ValueError, OverflowError):
                seconds = None
        if seconds is not None and seconds > 0:
            return max(55.0, seconds)
    return 55.0


def _parse_candles(values, tf_sec, now_ts):
    if not isinstance(values, list) or len(values) < MIN_SOURCE_CANDLES:
        return None
    price_columns = ["open", "high", "low", "close"]
    columns = [*price_columns, "datetime"]
    rows = [row for row in values if isinstance(row, dict)]
    df = pd.DataFrame(rows, columns=columns)
    for col in price_columns:
        # String conversion rejects bools/lists rather than treating them as prices.
        df[col] = pd.to_numeric(df[col].astype(str), errors="coerce")
    df["open_dt_utc"] = pd.to_datetime(
        df.pop("datetime").astype(str), utc=True, errors="coerce"
    )
    df = df.replace([np.inf, -np.inf], np.nan)
    df = df.dropna(subset=[*price_columns, "open_dt_utc"]).copy()
    if df.empty:
        return None
    prices_ok = (
        (df["low"] > 0)
        & (df["low"] <= df[["open", "close"]].min(axis=1))
        & (df["high"] >= df[["open", "close"]].max(axis=1))
    )
    df = df.loc[prices_ok].copy()
    df["open_ts"] = [int(ts.timestamp()) for ts in df["open_dt_utc"]]
    # Drop future/out-of-frame rows rather than inventing a price for them.
    bucket = int(now_ts // tf_sec) * tf_sec
    df = df.loc[
        (df["open_ts"] <= bucket)
        & (df["open_ts"] % tf_sec == 0)
        & (df["open_dt_utc"].dt.microsecond == 0)
        & (df["open_dt_utc"].dt.nanosecond == 0)
    ]
    df = df.drop_duplicates(subset=["open_ts", *price_columns])
    # Identical duplicates are fine; conflicting OHLC for a timestamp is not.
    df = df.drop_duplicates(subset=["open_ts"], keep=False)
    if len(df) < MIN_SOURCE_CANDLES:
        return None
    return df.sort_values("open_ts").reset_index(drop=True)


def fetch_candles(symbol, timeframe="5M", outputsize=260, allow_stale=False):
    symbol = normalize_symbol(symbol)
    tf = normalize_timeframe(timeframe)
    if not SYMBOL_RE.fullmatch(symbol):
        return None, "رمز زوج العملات غير صالح. استخدم صيغة مثل EUR/USD.", False
    key = (symbol, tf, outputsize, allow_stale,
           expected_closed_open_ts(time.time(), TIMEFRAME_SECONDS[tf]))
    df, err, is_stale = fetch_flights.run(
        key, lambda: _fetch_candles_once(symbol, tf, outputsize, allow_stale)
    )
    # Do not share a mutable DataFrame between waiting callers.
    return (df.copy() if df is not None else None), err, is_stale


def _fetch_candles_once(symbol, timeframe, outputsize, allow_stale):
    if not any(TWELVE_DATA_KEYS):
        return None, "مصدر بيانات السوق غير مهيأ. اضبط TWELVE_DATA_KEYS على السيرفر.", False

    tf = normalize_timeframe(timeframe)
    interval = TIMEFRAME_MAP[tf]
    tf_sec = TIMEFRAME_SECONDS[tf]
    cache_key = (symbol, interval, outputsize)
    lock = fetch_locks[hash(cache_key) % len(fetch_locks)]
    with lock:
        now_ts = time.time()
        now_mono = time.monotonic()
        expected = expected_closed_open_ts(now_ts, tf_sec)
        cleanup_cache(now_mono)
        with cache_lock:
            cached = CACHE_STORE.get(cache_key)
        if cached:
            cached_mono, cached_ttl, (cached_expected, cached_df, is_fresh) = cached
            if cached_expected == expected and now_mono - cached_mono < cached_ttl:
                if is_fresh:
                    return cached_df.copy(), None, False
                if allow_stale:
                    return cached_df.copy(), None, True
                # Signal callers always recheck rather than reusing a stale result.

        last_error = "مزود البيانات قيّد الطلبات مؤقتاً. أعد المحاولة لاحقاً."
        session = get_http_session()
        attempted = set()
        for _ in TWELVE_DATA_KEYS:
            # Check backoff after acquiring a slot, and publish it before releasing.
            with upstream_slots:
                idx = get_available_key_index(time.monotonic(), attempted)
                if idx is None:
                    break
                attempted.add(idx)
                # Use the request start as the confirmation cutoff. An in-flight
                # response might contain a pre-close snapshot at a candle rollover.
                requested_at = time.time()
                try:
                    resp = session.get(
                        "https://api.twelvedata.com/time_series",
                        params={
                            "symbol": symbol,
                            "interval": interval,
                            "outputsize": outputsize,
                            "timezone": "UTC",
                        },
                        headers={"Authorization": "apikey " + TWELVE_DATA_KEYS[idx]},
                        timeout=(4, 8),
                        allow_redirects=False,
                    )
                except requests.RequestException:
                    # Do not log request details or exception strings.
                    logger.warning("مزود البيانات: فشل الاتصال لطلب %s %s", symbol, interval)
                    last_error = "تعذر الاتصال المؤقت بمزود البيانات. أعد المحاولة لاحقاً."
                    break

                # Provider-supplied text is used for classification only, not logged.
                code = str(resp.status_code)
                data = None
                if code in ("200", "429"):
                    try:
                        data = resp.json()
                    except ValueError:
                        pass
                message = str(data.get("message", "")).lower() if isinstance(data, dict) else ""
                if code == "200":
                    if not isinstance(data, dict):
                        logger.warning("مزود البيانات: رد غير متوقع لطلب %s %s", symbol, interval)
                        last_error = "رد مزود البيانات ليس بالتنسيق المتوقع."
                        break
                    provider_code = str(data.get("code", ""))
                    if (str(data.get("status", "")).lower() == "error"
                            or provider_code not in ("", "None", "0", "200")):
                        code = provider_code if re.fullmatch(r"[1-5][0-9]{2}", provider_code) else "unknown"
                        if "run out of api credits" in message:
                            code = "429"
                        elif code == "200":
                            code = "unknown"

                if code == "429":
                    delay = retry_after_seconds(resp.headers.get("Retry-After"))
                    if "daily" in message or "for the day" in message or "per day" in message:
                        # Twelve Data's daily limit resets at midnight UTC.
                        now = time.time()
                        delay = max(delay, 86400 - (now % 86400))
                    # This configuration does not identify independent quotas.
                    # Respect the limit across all requests in this worker.
                    mark_provider_backoff(delay)
                    logger.warning("مزود البيانات: حد الطلبات (429) لطلب %s %s", symbol, interval)
                    last_error = "مزود البيانات قيّد الطلبات مؤقتاً. أعد المحاولة لاحقاً."
                    break
                if code in ("401", "403"):
                    mark_key_cooldown(idx, 300.0)
                    logger.warning("مزود البيانات: رفض صلاحية خانة المفتاح %d (HTTP %s).", idx, code)
                    last_error = "رفض مزود البيانات صلاحية الوصول. تحقق من إعدادات مزود البيانات."
                    continue
                if code != "200":
                    logger.warning("مزود البيانات: استجابة غير متوقعة (%s) لطلب %s %s", code, symbol, interval)
                    last_error = "تعذر جلب الشموع لهذا الزوج والفريم من مزود البيانات."
                    break

            df = _parse_candles(data.get("values"), tf_sec, requested_at)
            if df is None:
                logger.warning("مزود البيانات: شموع غير كافية أو غير صالحة لطلب %s %s", symbol, interval)
                last_error = "بيانات الشموع غير كافية أو غير صالحة لحساب المؤشرات."
                break
            expected = expected_closed_open_ts(requested_at, tf_sec)
            closed = df.loc[df["open_ts"] <= expected, "open_ts"]
            is_fresh = not closed.empty and int(closed.iloc[-1]) == expected
            # A cached in-progress candle is never a confirmed candle, even
            # if the clock crosses the boundary before the caller uses it.
            df.attrs["closed_bucket_as_fetched"] = expected
            if is_fresh or allow_stale:
                with cache_lock:
                    if len(CACHE_STORE) >= CACHE_MAX_ENTRIES and cache_key not in CACHE_STORE:
                        oldest_key = min(CACHE_STORE, key=lambda key: CACHE_STORE[key][0])
                        CACHE_STORE.pop(oldest_key, None)
                    ttl = CACHE_TTL_BY_TF[tf] if is_fresh else INCOMPLETE_CANDLE_TTL
                    CACHE_STORE[cache_key] = (time.monotonic(), ttl, (expected, df.copy(), is_fresh))
            if is_fresh:
                return df, None, False
            if allow_stale:
                return df, None, True
            return None, LATE_CANDLE_REASON, True

        if allow_stale and cached and time.monotonic() - cached[0] < STALE_MAX_AGE_SECONDS:
            return cached[2][1].copy(), None, True
        return None, last_error, False


def filter_closed_candles(df, timeframe, now_ts=None):
    """Drop in-progress candles; report the newest non-future close as price."""
    if df is None or df.empty:
        return pd.DataFrame(
            columns=["open", "high", "low", "close", "open_dt_utc", "open_ts"]
        ), None
    tf_sec = TIMEFRAME_SECONDS[normalize_timeframe(timeframe)]
    now_ts = time.time() if now_ts is None else now_ts
    visible = df.loc[df["open_ts"] <= now_ts]
    if visible.empty:
        return visible.copy(), None
    live_price = safe_float(visible["close"].iloc[-1], None)
    closed_df = visible.loc[visible["open_ts"] <= expected_closed_open_ts(now_ts, tf_sec)]
    return closed_df.copy().reset_index(drop=True), live_price


# ==========================================
# 3. Indicators Engine (Exact Math for All 6 Strategies)
# ==========================================
def calculate_indicators(closed_df):
    df = closed_df.copy()
    indicator_cols = [
        "bb_mid",
        "bb_upper",
        "bb_lower",
        "bb_upper_23",
        "bb_lower_23",
        "bb20_mid",
        "bb20_upper",
        "bb20_lower",
        "zscore20",
        "ema200",
        "rsi",
        "rsi7",
        "atr",
        "adx",
        "stoch_k",
        "stoch_d",
    ]
    if len(df) == 0:
        for col in indicator_cols:
            df[col] = pd.Series(dtype="float64")
        return df

    close = df["close"].astype(float)
    high = df["high"].astype(float)
    low = df["low"].astype(float)

    sma15 = close.rolling(window=15, min_periods=15).mean()
    std15 = close.rolling(window=15, min_periods=15).std(ddof=0)
    df["bb_mid"] = sma15
    df["bb_upper"] = sma15 + (2.0 * std15)
    df["bb_lower"] = sma15 - (2.0 * std15)
    df["bb_upper_23"] = sma15 + (2.3 * std15)
    df["bb_lower_23"] = sma15 - (2.3 * std15)

    sma20 = close.rolling(window=20, min_periods=20).mean()
    std20 = close.rolling(window=20, min_periods=20).std(ddof=0)
    df["bb20_mid"] = sma20
    df["bb20_upper"] = sma20 + (2.0 * std20)
    df["bb20_lower"] = sma20 - (2.0 * std20)
    df["zscore20"] = (close - sma20) / std20.replace(0.0, np.nan)

    df["ema200"] = close.ewm(span=200, min_periods=200, adjust=False).mean()

    delta = close.diff()
    gain = delta.clip(lower=0.0)
    loss = -delta.clip(upper=0.0)

    ag14 = gain.ewm(alpha=1.0 / 14.0, min_periods=14, adjust=False).mean()
    al14 = loss.ewm(alpha=1.0 / 14.0, min_periods=14, adjust=False).mean()
    rs14 = ag14 / al14.replace(0.0, np.nan)
    df["rsi"] = 100.0 - (100.0 / (1.0 + rs14))
    df.loc[(al14 == 0.0) & (ag14 > 0.0), "rsi"] = 100.0
    df.loc[(al14 == 0.0) & (ag14 == 0.0), "rsi"] = 50.0

    ag7 = gain.ewm(alpha=1.0 / 7.0, min_periods=7, adjust=False).mean()
    al7 = loss.ewm(alpha=1.0 / 7.0, min_periods=7, adjust=False).mean()
    rs7 = ag7 / al7.replace(0.0, np.nan)
    df["rsi7"] = 100.0 - (100.0 / (1.0 + rs7))
    df.loc[(al7 == 0.0) & (ag7 > 0.0), "rsi7"] = 100.0
    df.loc[(al7 == 0.0) & (ag7 == 0.0), "rsi7"] = 50.0

    prev_close = close.shift(1)
    tr = pd.concat(
        [
            high - low,
            (high - prev_close).abs(),
            (low - prev_close).abs(),
        ],
        axis=1,
    ).max(axis=1)
    atr14 = tr.ewm(alpha=1.0 / 14.0, min_periods=14, adjust=False).mean()
    df["atr"] = atr14

    up_m = high - high.shift(1)
    dn_m = low.shift(1) - low
    pdm = np.where((up_m > dn_m) & (up_m > 0.0), up_m, 0.0)
    mdm = np.where((dn_m > up_m) & (dn_m > 0.0), dn_m, 0.0)
    atr_safe = atr14.replace(0.0, np.nan)
    pdi = (
        100.0
        * pd.Series(pdm, index=df.index)
        .ewm(alpha=1.0 / 14.0, min_periods=14, adjust=False)
        .mean()
        / atr_safe
    )
    mdi = (
        100.0
        * pd.Series(mdm, index=df.index)
        .ewm(alpha=1.0 / 14.0, min_periods=14, adjust=False)
        .mean()
        / atr_safe
    )
    dx = 100.0 * (pdi - mdi).abs() / (pdi + mdi).replace(0.0, np.nan)
    df["adx"] = dx.ewm(alpha=1.0 / 14.0, min_periods=14, adjust=False).mean()

    lowest_low = low.rolling(window=9, min_periods=9).min()
    highest_high = high.rolling(window=9, min_periods=9).max()
    denom = (highest_high - lowest_low).replace(0.0, np.nan)
    df["stoch_k"] = 100.0 * ((close - lowest_low) / denom)
    df["stoch_d"] = df["stoch_k"].rolling(window=5, min_periods=5).mean()

    df[indicator_cols] = df[indicator_cols].replace([np.inf, -np.inf], np.nan)
    return df


def detect_sr_and_fib(closed_df, symbol, strategy_id="1", timeframe="5M"):
    """حساب الدعوم والمقاومات وفيبوناتشي بمعايرة تناسب الاستراتيجية والفريم."""
    if len(closed_df) == 0:
        return [], [], {}

    decimals = get_price_decimals(symbol)
    tf = normalize_timeframe(timeframe)
    sid = str(strategy_id or "1")

    if sid == "4" or tf == "5M":
        lookback = 60
        atr_mult = 0.28
        min_touches = 2
    elif sid == "5" or tf == "1H":
        lookback = 150
        atr_mult = 0.45
        min_touches = 3
    elif sid in ("2", "3"):
        lookback = 96
        atr_mult = 0.32
        min_touches = 2
    elif sid == "6":
        lookback = 120
        atr_mult = 0.40
        min_touches = 3
    else:
        lookback = 120
        atr_mult = 0.35
        min_touches = 3

    recent = closed_df.tail(lookback)
    swing_high = safe_float(recent["high"].max(), 0.0)
    swing_low = safe_float(recent["low"].min(), 0.0)
    diff = max(swing_high - swing_low, 1e-6)

    fib_levels = {
        "0.0": safe_round(swing_high, decimals),
        "0.236": safe_round(swing_high - 0.236 * diff, decimals),
        "0.382": safe_round(swing_high - 0.382 * diff, decimals),
        "0.5": safe_round(swing_high - 0.5 * diff, decimals),
        "0.618": safe_round(swing_high - 0.618 * diff, decimals),
        "0.786": safe_round(swing_high - 0.786 * diff, decimals),
        "1.0": safe_round(swing_low, decimals),
    }

    atr_raw = closed_df["atr"].iloc[-1] if "atr" in closed_df.columns else np.nan
    atr_val = safe_float(atr_raw, diff * 0.02)
    min_tol = 0.012 if "JPY" in symbol else 0.00012
    tol = max(atr_val * atr_mult, min_tol)

    candidates = [
        safe_float(p, np.nan)
        for p in list(recent["high"].values) + list(recent["low"].values)
    ]
    candidates = [p for p in candidates if math.isfinite(p)]
    levels = []
    for price in candidates:
        matched = False
        for lvl in levels:
            if abs(lvl["price"] - price) <= tol:
                lvl["touches"] += 1
                matched = True
                break
        if not matched:
            levels.append({"price": price, "touches": 1})

    current_close = safe_float(closed_df["close"].iloc[-1], 0.0)
    resistances = sorted(
        [l for l in levels if l["price"] > current_close and l["touches"] >= min_touches],
        key=lambda x: x["price"],
    )[:3]
    supports = sorted(
        [l for l in levels if l["price"] <= current_close and l["touches"] >= min_touches],
        key=lambda x: -x["price"],
    )[:3]

    if not resistances:
        resistances = sorted(
            [l for l in levels if l["price"] > current_close], key=lambda x: x["price"]
        )[:2]
    if not supports:
        supports = sorted(
            [l for l in levels if l["price"] <= current_close], key=lambda x: -x["price"]
        )[:2]

    resistances_fmt = [
        {"price": safe_round(r["price"], decimals), "touches": int(r["touches"])}
        for r in resistances
    ]
    supports_fmt = [
        {"price": safe_round(s["price"], decimals), "touches": int(s["touches"])}
        for s in supports
    ]

    return resistances_fmt, supports_fmt, fib_levels


def _calc_dynamic_confidence(
    base: int, rsi_val: float, adx_val: float, z_val: float, is_call: bool
) -> int:
    score = float(base)
    if is_call:
        if rsi_val <= 28.0:
            score += 6.0
        elif rsi_val <= 36.0:
            score += 3.0
        if abs(z_val) >= 2.25:
            score += 4.0
    else:
        if rsi_val >= 72.0:
            score += 6.0
        elif rsi_val >= 64.0:
            score += 3.0
        if abs(z_val) >= 2.25:
            score += 4.0

    if adx_val < 20.0:
        score += 4.0
    elif adx_val < 25.0:
        score += 2.0

    return int(max(55, min(78, round(score))))


def evaluate_single_strategy(closed_df, symbol, strategy_id, timeframe, now_dt=None):
    """تقييم استراتيجية محددة (1..6) وإرجاع (signal, reason, confidence)."""
    if len(closed_df) < 2:
        return "WAIT", "بيانات الشموع غير كافية للتقييم.", 0

    hours_ok, _, hours_reason = check_trading_hours(now_dt)
    if not hours_ok:
        return "WAIT", hours_reason, 0

    tf = normalize_timeframe(timeframe)
    exp_lbl = get_expiry_label(strategy_id, tf)
    c = closed_df.iloc[-1]
    prev = closed_df.iloc[-2]
    is_jpy = "JPY" in symbol.upper()
    candle_open_ts = int(safe_float(c.get("open_ts"), 0.0))

    required_map = {
        "1": ["bb20_upper", "bb20_lower", "ema200", "rsi", "atr"],
        "2": ["bb20_upper", "bb20_lower", "rsi7", "adx"],
        "3": ["bb_upper", "bb_lower", "rsi", "adx"],
        "4": ["zscore20", "rsi", "adx"],
        "5": ["ema200", "stoch_k", "stoch_d"],
        "6": ["bb_upper_23", "bb_lower_23", "ema200"],
    }
    req_cols = required_map.get(strategy_id, ["bb20_upper", "bb20_lower", "ema200"])

    if any(safe_float(c.get(col), None) is None for col in ["open", "close", *req_cols]) or (
        strategy_id == "5" and any(
            safe_float(prev.get(col), None) is None for col in ("stoch_k", "stoch_d")
        )
    ):
        return "WAIT", "مؤشرات التهيئة غير مكتملة (NaN) — تم تخطي التقييم.", 0

    if strategy_id == "5" and "open_ts" in closed_df:
        prev_ts = safe_float(prev.get("open_ts"), None)
        if prev_ts is None or candle_open_ts - prev_ts != TIMEFRAME_SECONDS[tf]:
            return "WAIT", "الشمعة السابقة غير متاحة للتحقق من التقاطع.", 0

    open_p = safe_float(c["open"])
    close_p = safe_float(c["close"])
    bb15_u = safe_float(c.get("bb_upper"), close_p)
    bb15_l = safe_float(c.get("bb_lower"), close_p)
    bb20_u = safe_float(c.get("bb20_upper"), bb15_u)
    bb20_l = safe_float(c.get("bb20_lower"), bb15_l)
    bb23_u = safe_float(c.get("bb_upper_23"), bb15_u)
    bb23_l = safe_float(c.get("bb_lower_23"), bb15_l)
    ema200 = safe_float(c.get("ema200"), close_p)
    r14 = safe_float(c.get("rsi"), 50.0)
    r7 = safe_float(c.get("rsi7"), 50.0)
    atr = safe_float(c.get("atr"), 0.0)
    adx = safe_float(c.get("adx"), 50.0)
    z20 = safe_float(c.get("zscore20"), 0.0)

    # 1. v1 A+ الأساسية المعدّلة: تلاقي BB(20, 2.0) + RSI(14) عند 30 / 70 مع فلتر EMA 200 و ATR
    if strategy_id == "1":
        body_size = abs(close_p - open_p)
        not_blowout = (atr <= 0.0) or (body_size <= 2.2 * atr)

        if close_p > ema200 and close_p <= bb20_l and r14 <= 30.0 and not_blowout:
            conf = _calc_dynamic_confidence(62, r14, adx, z20, is_call=True)
            return (
                "CALL",
                f"[1. v1 A+ | انتهاء {exp_lbl}] تلاقي إغلاق <= BB(20,2.0) مع RSI14={r14:.1f} (<=30) فوق EMA200",
                conf,
            )
        if close_p < ema200 and close_p >= bb20_u and r14 >= 70.0 and not_blowout:
            conf = _calc_dynamic_confidence(62, r14, adx, z20, is_call=False)
            return (
                "PUT",
                f"[1. v1 A+ | انتهاء {exp_lbl}] تلاقي إغلاق >= BB(20,2.0) مع RSI14={r14:.1f} (>=70) تحت EMA200",
                conf,
            )
        return (
            "WAIT",
            "[1. v1 A+] بانتظار تلاقي BB(20,2.0) + RSI14 (≤30/≥70) مع توافق EMA 200",
            0,
        )

    # 2. V1_Original
    if strategy_id == "2":
        if is_jpy:
            return (
                "WAIT",
                f"[2. V1_Original | انتهاء {exp_lbl}] أزواج الين (JPY) مستبعدة في هذه الاستراتيجية.",
                0,
            )
        if adx >= 27.0:
            return (
                "WAIT",
                f"[2. V1_Original | انتهاء {exp_lbl}] السوق ترندي (ADX={adx:.1f} >= 27).",
                0,
            )

        if close_p < open_p and close_p < bb20_l and r7 < 22.0:
            conf = _calc_dynamic_confidence(59, r7, adx, z20, is_call=True)
            return (
                "CALL",
                f"[2. V1_Original | انتهاء {exp_lbl}] شمعة هابطة تحت BB(20,2.0) + RSI7={r7:.1f} + ADX={adx:.1f}",
                conf,
            )
        if close_p > open_p and close_p > bb20_u and r7 > 78.0:
            conf = _calc_dynamic_confidence(59, r7, adx, z20, is_call=False)
            return (
                "PUT",
                f"[2. V1_Original | انتهاء {exp_lbl}] شمعة صاعدة فوق BB(20,2.0) + RSI7={r7:.1f} + ADX={adx:.1f}",
                conf,
            )
        return (
            "WAIT",
            f"[2. V1_Original | انتهاء {exp_lbl}] مراقبة BB(20,2.0) + RSI7 ({r7:.1f}) | ADX={adx:.1f}",
            0,
        )

    # 3. S3_Calm_Plus_Day
    if strategy_id == "3":
        if is_jpy:
            return (
                "WAIT",
                f"[3. S3_Calm_Plus_Day | انتهاء {exp_lbl}] أزواج الين (JPY) مستبعدة في هذه الاستراتيجية.",
                0,
            )
        if adx >= 27.0:
            return (
                "WAIT",
                f"[3. S3_Calm_Plus_Day | انتهاء {exp_lbl}] السوق ترندي (ADX={adx:.1f} >= 27).",
                0,
            )

        if r14 <= 30.0 and close_p <= bb15_l:
            conf = _calc_dynamic_confidence(58, r14, adx, z20, is_call=True)
            return (
                "CALL",
                f"[3. S3_Calm_Plus_Day | انتهاء {exp_lbl}] تشبع RSI14={r14:.1f} وإغلاق <= BB(15,2.0) | ADX={adx:.1f}",
                conf,
            )
        if r14 >= 70.0 and close_p >= bb15_u:
            conf = _calc_dynamic_confidence(58, r14, adx, z20, is_call=False)
            return (
                "PUT",
                f"[3. S3_Calm_Plus_Day | انتهاء {exp_lbl}] تشبع RSI14={r14:.1f} وإغلاق >= BB(15,2.0) | ADX={adx:.1f}",
                conf,
            )
        return (
            "WAIT",
            f"[3. S3_Calm_Plus_Day | انتهاء {exp_lbl}] مراقبة RSI14 ({r14:.1f}) مع BB(15,2.0) | ADX={adx:.1f}",
            0,
        )

    # 4. F4_Z2.0_R14_32
    if strategy_id == "4":
        if adx >= 28.0:
            return (
                "WAIT",
                f"[4. F4_Z2.0_R14_32 | فريم {tf} / انتهاء {exp_lbl}] السوق ترندي (ADX={adx:.1f} >= 28).",
                0,
            )

        if close_p < open_p and z20 <= -2.0 and r14 <= 32.0:
            conf = _calc_dynamic_confidence(58, r14, adx, z20, is_call=True)
            return (
                "CALL",
                f"[4. F4_Z2.0_R14_32 | انتهاء {exp_lbl}] انحراف Z={z20:.2f} + RSI14={r14:.1f} + ADX={adx:.1f}",
                conf,
            )
        if close_p > open_p and z20 >= 2.0 and r14 >= 68.0:
            conf = _calc_dynamic_confidence(58, r14, adx, z20, is_call=False)
            return (
                "PUT",
                f"[4. F4_Z2.0_R14_32 | انتهاء {exp_lbl}] انحراف Z={z20:.2f} + RSI14={r14:.1f} + ADX={adx:.1f}",
                conf,
            )
        return (
            "WAIT",
            f"[4. F4_Z2.0_R14_32 | انتهاء {exp_lbl}] مراقبة Z-Score ({z20:.2f}) + RSI14 ({r14:.1f}) | ADX={adx:.1f}",
            0,
        )

    # 5. Stochastic Extreme (1H)
    if strategy_id == "5":
        k_curr = safe_float(c["stoch_k"], 50.0)
        d_curr = safe_float(c["stoch_d"], 50.0)
        k_prev = safe_float(prev["stoch_k"], 50.0)
        d_prev = safe_float(prev["stoch_d"], 50.0)

        if (
            close_p > ema200
            and k_prev <= d_prev
            and k_curr > d_curr
            and k_curr < 10.0
        ):
            return (
                "CALL",
                f"[5. Stochastic Extreme | انتهاء {exp_lbl}] تقاطع صاعد Stoch(9,5) تحت 10 (K={k_curr:.1f}, D={d_curr:.1f}) فوق EMA200",
                62,
            )
        if (
            close_p < ema200
            and k_prev >= d_prev
            and k_curr < d_curr
            and k_curr > 90.0
        ):
            return (
                "PUT",
                f"[5. Stochastic Extreme | انتهاء {exp_lbl}] تقاطع هابط Stoch(9,5) فوق 90 (K={k_curr:.1f}, D={d_curr:.1f}) تحت EMA200",
                62,
            )
        return (
            "WAIT",
            f"[5. Stochastic Extreme] مراقبة Stoch(9,5) (K={k_curr:.1f}, D={d_curr:.1f}) مع EMA200",
            0,
        )

    # 6. v5.3 الدفاعية
    if strategy_id == "6":
        if not candle_open_ts:
            return "WAIT", "توقيت الشمعة غير متاح للتحقق من تجميد الحماية.", 0
        now_ts = time.monotonic()
        cd_key = (symbol, tf)
        pip_size = 0.01 if is_jpy else 0.0001
        direction = None
        lower_gap = bb23_l - close_p
        upper_gap = close_p - bb23_u
        # Floating-point subtraction can make one exact pip infinitesimally smaller.
        if close_p > ema200 and (lower_gap >= pip_size or math.isclose(lower_gap, pip_size, abs_tol=1e-12)):
            direction = "CALL"
            pips_out = lower_gap / pip_size
            detail = "اختراق سفلي BB(15,2.3) بـ {:.1f} نقطة فوق EMA200"
        elif close_p < ema200 and (upper_gap >= pip_size or math.isclose(upper_gap, pip_size, abs_tol=1e-12)):
            direction = "PUT"
            pips_out = upper_gap / pip_size
            detail = "اختراق علوي BB(15,2.3) بـ {:.1f} نقطة تحت EMA200"

        with cooldown_lock:
            # A candle opened at t is the newest closed candle until t + 2 * frame.
            # Keep its record until both that window (plus grace) and the timer end.
            wall_ts = time.time()
            expired = [
                key for key, (opened, until) in PAIR_SIGNAL_COOLDOWN.items()
                if now_ts >= until and wall_ts >= (
                    opened + 2 * TIMEFRAME_SECONDS[key[1]] + PAIR_COOLDOWN_CANDLE_GRACE_SECONDS
                )
            ]
            for key in expired:
                PAIR_SIGNAL_COOLDOWN.pop(key, None)
            cd_info = PAIR_SIGNAL_COOLDOWN.get(cd_key)
            if cd_info is not None:
                cd_candle_ts, cd_until = cd_info
                if candle_open_ts < cd_candle_ts:
                    return "WAIT", "توجد شمعة أحدث سبق تقييمها لهذا الزوج والفريم.", 0
                if candle_open_ts > cd_candle_ts and now_ts < cd_until:
                    rem = max(1, math.ceil(cd_until - now_ts))
                    return (
                        "WAIT",
                        f"[6. v5.3 الدفاعية] الزوج في فترة تجميد حماية ({rem} ثانية متبقية).",
                        0,
                    )
            # Re-reading the same candle must not restart the 15-minute timer.
            if direction and (cd_info is None or candle_open_ts > cd_info[0]):
                PAIR_SIGNAL_COOLDOWN[cd_key] = (candle_open_ts, now_ts + PAIR_COOLDOWN_SECONDS)

        if direction:
            return (
                direction,
                f"[6. v5.3 الدفاعية | انتهاء {exp_lbl}] {detail.format(pips_out)}",
                63,
            )
        return (
            "WAIT",
            "[6. v5.3 الدفاعية] بانتظار اختراق BB(15,2.3) بمسافة >= 1.0 نقطة مع EMA200",
            0,
        )

    return "WAIT", "استراتيجية غير معروفة.", 0


def get_bb_columns_for_strategy(strategy_id):
    if strategy_id in ("1", "2", "4"):
        return "bb20_upper", "bb20_lower"
    if strategy_id == "6":
        return "bb_upper_23", "bb_lower_23"
    return "bb_upper", "bb_lower"


def build_strategy_indicators_snapshot(c, strategy_id, timeframe, decimals):
    def fmt(col, dig=None):
        d = decimals if dig is None else dig
        return safe_round(c.get(col) if c is not None else None, d)

    sid = strategy_id
    if sid == "0":
        sid = "4" if timeframe == "5M" else ("5" if timeframe == "1H" else "1")

    meta = STRATEGY_META.get(sid, STRATEGY_META["1"])
    exp_lbl = get_expiry_label(sid, timeframe)
    items = []

    if sid == "1":
        items = [
            {"label": "BB Upper (20, 2.0)", "value": fmt("bb20_upper")},
            {"label": "BB Lower (20, 2.0)", "value": fmt("bb20_lower")},
            {"label": "RSI (14)", "value": fmt("rsi", 1)},
            {"label": "EMA 200", "value": fmt("ema200")},
            {"label": "ATR (14)", "value": fmt("atr", min(decimals + 1, 6))},
        ]
    elif sid == "2":
        items = [
            {"label": "BB Upper (20, 2.0)", "value": fmt("bb20_upper")},
            {"label": "BB Lower (20, 2.0)", "value": fmt("bb20_lower")},
            {"label": "RSI (7)", "value": fmt("rsi7", 1)},
            {"label": "ADX (14)", "value": fmt("adx", 1)},
        ]
    elif sid == "3":
        items = [
            {"label": "BB Upper (15, 2.0)", "value": fmt("bb_upper")},
            {"label": "BB Lower (15, 2.0)", "value": fmt("bb_lower")},
            {"label": "RSI (14)", "value": fmt("rsi", 1)},
            {"label": "ADX (14)", "value": fmt("adx", 1)},
        ]
    elif sid == "4":
        items = [
            {"label": "Z-Score (20)", "value": fmt("zscore20", 2)},
            {"label": "BB Upper (20, 2.0)", "value": fmt("bb20_upper")},
            {"label": "BB Lower (20, 2.0)", "value": fmt("bb20_lower")},
            {"label": "RSI (14)", "value": fmt("rsi", 1)},
            {"label": "ADX (14)", "value": fmt("adx", 1)},
        ]
    elif sid == "5":
        items = [
            {"label": "Stoch %K (9, 5)", "value": fmt("stoch_k", 1)},
            {"label": "Stoch %D (9, 5)", "value": fmt("stoch_d", 1)},
            {"label": "EMA 200", "value": fmt("ema200")},
        ]
    elif sid == "6":
        items = [
            {"label": "BB Upper (15, 2.3)", "value": fmt("bb_upper_23")},
            {"label": "BB Lower (15, 2.3)", "value": fmt("bb_lower_23")},
            {"label": "EMA 200", "value": fmt("ema200")},
            {"label": "ATR (14)", "value": fmt("atr", min(decimals + 1, 6))},
        ]

    return {
        "active_strategy_id": sid,
        "strategy_name": meta["name"],
        "expiry": exp_lbl,
        "description": meta["indicators_desc"],
        "items": items,
    }


def _wait_result(symbol, strategy_id, tf, reason, hours_ok, gaza_time_str,
                 is_stale=False, live_price=None):
    decimals = get_price_decimals(symbol)
    default_sid = "4" if tf == "5M" else ("5" if tf == "1H" else "1")
    active_sid = default_sid if strategy_id == "0" else strategy_id
    return {
        "signal": "WAIT",
        "reason": reason,
        "confidence": 0,
        "matched_strategy_id": active_sid,
        "signal_strategy_id": active_sid,
        "signal_strategy_name": STRATEGY_META[active_sid]["name"]
        if strategy_id != "0" else "0. الفحص الشامل لكل الاستراتيجيات",
        "signal_expiry": get_expiry_label(active_sid, tf),
        "trading_hours_active": hours_ok,
        "gaza_time": gaza_time_str,
        "is_stale": bool(is_stale),
        "live_price": safe_round(live_price, decimals) if not is_stale else None,
        "bb_upper": None,
        "bb_lower": None,
        "ema200": None,
        "resistances": [],
        "supports": [],
        "fib": {},
        "strategy_indicators": build_strategy_indicators_snapshot({}, strategy_id, tf, decimals),
    }


def evaluate_strategy(
    closed_df, live_price, symbol, strategy_id, timeframe="5M", is_stale=False, now_dt=None,
):
    decimals = get_price_decimals(symbol)
    strategy_id = normalize_strategy(strategy_id)
    tf = normalize_timeframe(timeframe)
    if now_dt is None:
        now_dt = datetime.datetime.now(DISPLAY_TZ)
    hours_ok, gaza_time_str, _ = check_trading_hours(now_dt)

    default_sid = "4" if tf == "5M" else ("5" if tf == "1H" else "1")
    active_sid = default_sid if strategy_id == "0" else strategy_id

    if is_stale or len(closed_df) < MIN_CLOSED_CANDLES:
        return _wait_result(
            symbol, strategy_id, tf,
            "آخر شمعة مغلقة لم تصل بعد. أعد المحاولة بعد ثوانٍ." if is_stale else
            f"بيانات الشموع المغلقة غير كافية لحساب المؤشرات (أقل من {MIN_CLOSED_CANDLES} شمعة).",
            hours_ok, gaza_time_str, is_stale, live_price,
        )

    c = closed_df.iloc[-1]
    bb_u_col, bb_l_col = get_bb_columns_for_strategy(active_sid)
    resistances, supports, fib_levels = detect_sr_and_fib(
        closed_df, symbol, active_sid, tf
    )
    snap = build_strategy_indicators_snapshot(c, strategy_id, tf, decimals)

    if strategy_id == "0":
        priority_order = ["4", "1", "3", "2", "6", "5"]
        found_signal = None
        wait_reasons = []

        for sid in priority_order:
            sig, reason, conf = evaluate_single_strategy(
                closed_df, symbol, sid, tf, now_dt=now_dt
            )
            if sig in ("CALL", "PUT"):
                found_signal = (sid, sig, reason, conf)
                break
            if reason:
                wait_reasons.append(reason)

        if found_signal is not None:
            sid, sig, reason, conf = found_signal
            s_bb_u, s_bb_l = get_bb_columns_for_strategy(sid)
            s_res, s_sup, s_fib = detect_sr_and_fib(closed_df, symbol, sid, tf)
            s_snap = build_strategy_indicators_snapshot(c, sid, tf, decimals)
            return {
                "signal": sig,
                "reason": reason,
                "confidence": conf,
                "matched_strategy_id": sid,
                "signal_strategy_id": sid,
                "signal_strategy_name": STRATEGY_META[sid]["name"],
                "signal_expiry": get_expiry_label(sid, tf),
                "trading_hours_active": hours_ok,
                "gaza_time": gaza_time_str,
                "is_stale": bool(is_stale),
                "live_price": safe_round(live_price, decimals),
                "bb_upper": safe_round(c.get(s_bb_u), decimals),
                "bb_lower": safe_round(c.get(s_bb_l), decimals),
                "ema200": safe_round(c.get("ema200"), decimals),
                "resistances": s_res,
                "supports": s_sup,
                "fib": s_fib,
                "strategy_indicators": s_snap,
            }

        combined_wait = (
            " | ".join(wait_reasons[:2])
            if wait_reasons
            else "بانتظار توفر شروط أي استراتيجية على الشمعة المغلقة."
        )
        return {
            "signal": "WAIT",
            "reason": combined_wait,
            "confidence": 0,
            "matched_strategy_id": default_sid,
            "signal_strategy_id": default_sid,
            "signal_strategy_name": "0. الفحص الشامل لكل الاستراتيجيات",
            "signal_expiry": get_expiry_label(default_sid, tf),
            "trading_hours_active": hours_ok,
            "gaza_time": gaza_time_str,
            "is_stale": bool(is_stale),
            "live_price": safe_round(live_price, decimals),
            "bb_upper": safe_round(c.get(bb_u_col), decimals),
            "bb_lower": safe_round(c.get(bb_l_col), decimals),
            "ema200": safe_round(c.get("ema200"), decimals),
            "resistances": resistances,
            "supports": supports,
            "fib": fib_levels,
            "strategy_indicators": snap,
        }

    sig, reason, conf = evaluate_single_strategy(
        closed_df, symbol, strategy_id, tf, now_dt=now_dt
    )
    return {
        "signal": sig,
        "reason": reason,
        "confidence": conf,
        "matched_strategy_id": strategy_id,
        "signal_strategy_id": strategy_id,
        "signal_strategy_name": STRATEGY_META[strategy_id]["name"],
        "signal_expiry": get_expiry_label(strategy_id, tf),
        "trading_hours_active": hours_ok,
        "gaza_time": gaza_time_str,
        "is_stale": bool(is_stale),
        "live_price": safe_round(live_price, decimals),
        "bb_upper": safe_round(c.get(bb_u_col), decimals),
        "bb_lower": safe_round(c.get(bb_l_col), decimals),
        "ema200": safe_round(c.get("ema200"), decimals),
        "resistances": resistances,
        "supports": supports,
        "fib": fib_levels,
        "strategy_indicators": snap,
    }


def _prepare_candles(raw_df, tf):
    now_ts = time.time()
    closed_df, live_price = filter_closed_candles(raw_df, tf, now_ts)
    tf_sec = TIMEFRAME_SECONDS[tf]
    expected = expected_closed_open_ts(now_ts, tf_sec)
    acquired_expected = raw_df.attrs.get("closed_bucket_as_fetched", expected)
    is_stale = acquired_expected != expected or closed_df.empty or (
        int(closed_df["open_ts"].iloc[-1]) != expected
    )
    return closed_df, live_price, is_stale


def _scan_single_pair(pair, strategy_id, tf, scan_bucket):
    tf_sec = TIMEFRAME_SECONDS[tf]
    if expected_closed_open_ts(time.time(), tf_sec) != scan_bucket:
        return pair, None, SCAN_ROLLOVER_REASON
    raw_df, err, is_stale = fetch_candles(
        pair, timeframe=tf, outputsize=260, allow_stale=False
    )
    if err or raw_df is None:
        return pair, None, err or "تعذر جلب البيانات"
    closed_df, live_price, rolled_over = _prepare_candles(raw_df, tf)
    if is_stale or rolled_over:
        return pair, None, LATE_CANDLE_REASON
    if int(closed_df["open_ts"].iloc[-1]) != scan_bucket:
        return pair, None, SCAN_ROLLOVER_REASON
    if len(closed_df) < MIN_CLOSED_CANDLES:
        return pair, None, "شموع مغلقة غير كافية"
    ind_df = calculate_indicators(closed_df)
    res = evaluate_strategy(ind_df, live_price, pair, strategy_id, timeframe=tf)
    return pair, res, None


# ==========================================
# 4. FastAPI Routes
# ==========================================
@app.get("/")
def serve_home():
    index_path = os.path.join(BASE_DIR, "index.html")
    if os.path.isfile(index_path):
        return FileResponse(index_path, media_type="text/html")
    return JSONResponse(
        {
            "status": "ok",
            "engine": "M15 Sniper PRO | Multi-Strategy Engine",
            "default_strategy": STRATEGY_META["1"],
        }
    )


@app.get("/api/signal")
def api_signal(
    symbol: str = Query(default="AUD/JPY"),
    strategy: str = Query(default="1"),
    timeframe: str = Query(default="15M"),
):
    sym = normalize_symbol(symbol)
    sid = normalize_strategy(strategy)
    tf = normalize_timeframe(timeframe)

    raw_df, err, is_stale = fetch_candles(
        sym, timeframe=tf, outputsize=260, allow_stale=False
    )
    if err or raw_df is None:
        hours_ok, gaza_time_str, _ = check_trading_hours()
        result = _wait_result(
            sym, sid, tf, err or "تعذر جلب بيانات السوق.", hours_ok, gaza_time_str, is_stale
        )
    else:
        closed_df, live_price, rolled_over = _prepare_candles(raw_df, tf)
        ind_df = calculate_indicators(closed_df) if not rolled_over else closed_df
        result = evaluate_strategy(
            ind_df, live_price, sym, sid, timeframe=tf, is_stale=is_stale or rolled_over
        )
    result["symbol"] = sym
    result["timeframe"] = tf
    result["strategy"] = sid
    return JSONResponse(result)


@app.get("/api/scan")
def api_scan(
    strategy: str = Query(default="1"),
    timeframe: str = Query(default="15M"),
):
    sid = normalize_strategy(strategy)
    tf = normalize_timeframe(timeframe)
    hours_ok, gaza_time_str, hours_reason = check_trading_hours()

    if not hours_ok:
        return JSONResponse(
            {
                "timeframe": tf,
                "strategy": sid,
                "trading_hours_active": False,
                "gaza_time": gaza_time_str,
                "message": hours_reason,
                "matches": [],
            }
        )

    tf_sec = TIMEFRAME_SECONDS[tf]
    scan_bucket = expected_closed_open_ts(time.time(), tf_sec)
    # Equivalent overlapping scans share one run. Different scans get a clear
    # per-pair busy result instead of starting a second batch or queuing one.
    result = scan_flights.run(
        (sid, tf, scan_bucket), lambda: _run_scan(sid, tf, scan_bucket, gaza_time_str)
    )
    if result is None:
        result = _scan_payload(tf, sid, gaza_time_str, [], [
            {"pair": pair, "error": SCAN_BUSY_REASON} for pair in PAIRS_19
        ])
    if expected_closed_open_ts(time.time(), tf_sec) != scan_bucket:
        # No matches (nor zero-match successes) from a mixed/expired batch.
        # Keep genuine provider or evaluation errors visible.
        errors_by_pair = {item["pair"]: item for item in result["errors"]}
        for pair in PAIRS_19:
            errors_by_pair.setdefault(pair, {"pair": pair, "error": SCAN_ROLLOVER_REASON})
        result = _scan_payload(tf, sid, gaza_time_str, [], list(errors_by_pair.values()))
    return JSONResponse(result)


def _run_scan(sid, tf, scan_bucket, gaza_time_str):
    matches = []
    errors = []
    with ThreadPoolExecutor(max_workers=MAX_UPSTREAM_IN_FLIGHT) as pool:
        futures = {
            pool.submit(_scan_single_pair, pair, sid, tf, scan_bucket): pair
            for pair in PAIRS_19
        }
        for fut in as_completed(futures):
            try:
                pair, res, err = fut.result()
            except Exception:
                pair = futures[fut]
                logger.error("Unexpected scan failure for pair %s", pair)
                errors.append({"pair": pair, "error": "تعذر تحليل هذا الزوج."})
                continue
            if err or res is None:
                errors.append({"pair": pair, "error": err})
                continue
            if res.get("signal") in ("CALL", "PUT"):
                matches.append(
                    {
                        "symbol": pair,
                        "signal": res["signal"],
                        "confidence": res["confidence"],
                        "expiry": res.get("signal_expiry"),
                        "strategy_id": res.get("signal_strategy_id"),
                        "strategy_name": res.get("signal_strategy_name"),
                        "reason": res["reason"],
                        "live_price": res["live_price"],
                    }
                )

    return _scan_payload(tf, sid, gaza_time_str, matches, errors)


def _scan_payload(tf, sid, gaza_time_str, matches, errors):
    return {
        "timeframe": tf,
        "strategy": sid,
        "trading_hours_active": True,
        "gaza_time": gaza_time_str,
        "scanned_count": len(PAIRS_19),
        "matches_count": len(matches),
        "matches": sorted(matches, key=lambda x: (-x["confidence"], x["symbol"])),
        "errors": sorted(errors, key=lambda x: x["pair"]),
    }


@app.post("/api/autopilot")
def api_autopilot(enable: bool = Query(default=True)):
    now_ts = time.monotonic()
    with autopilot_lock:
        if enable:
            AUTO_PILOT_STATE["active"] = True
            AUTO_PILOT_STATE["expires_at"] = now_ts + AUTO_PILOT_DURATION_SECONDS
        else:
            AUTO_PILOT_STATE["active"] = False
            AUTO_PILOT_STATE["expires_at"] = 0.0
        active = AUTO_PILOT_STATE["active"]
        remaining = (
            max(0, int(AUTO_PILOT_STATE["expires_at"] - now_ts)) if active else 0
        )
    return JSONResponse({"active": active, "remaining_seconds": remaining})


@app.get("/api/autopilot")
def api_autopilot_status():
    active, remaining = check_autopilot_state()
    return JSONResponse({"active": active, "remaining_seconds": remaining})


@app.get("/api/health")
def api_health():
    hours_ok, gaza_time_str, _ = check_trading_hours()
    active, remaining = check_autopilot_state()
    return JSONResponse(
        {
            "status": "healthy",
            "gaza_time": gaza_time_str,
            "trading_hours_active": hours_ok,
            "autopilot_active": active,
            "autopilot_remaining_seconds": remaining,
            "finnhub_configured": bool(FINNHUB_API_KEY),
        }
    )
