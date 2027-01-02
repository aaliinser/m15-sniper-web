import os
import json
import math
import time
import datetime
import threading
from zoneinfo import ZoneInfo
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests
from requests.adapters import HTTPAdapter
import numpy as np
import pandas as pd
from fastapi import FastAPI, Query
from fastapi.responses import FileResponse, JSONResponse

app = FastAPI(title="M15 Sniper PRO | Multi-Strategy Engine")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# ==========================================
# 1. API Keys & Core Configuration
#    يُفضّل وضع المفاتيح في Environment Variables على Render:
#    TWELVE_DATA_KEYS="key1,key2,key3"
#    FINNHUB_API_KEY="your_finnhub_key"
# ==========================================
_DEFAULT_TD_KEYS = [
    "3db4b82facc84c5a84dd9abc262a5acb",
    "5d43d790ef114a7994876c0829e9fe4a",
    "5c929836e14d412182bbc5fce8f61b70"
]
_env_td_keys = [k.strip() for k in os.environ.get("TWELVE_DATA_KEYS", "").split(",") if k.strip()]
TWELVE_DATA_KEYS = _env_td_keys if _env_td_keys else _DEFAULT_TD_KEYS

FINNHUB_API_KEY = os.environ.get("FINNHUB_API_KEY", "").strip() or "d75bfl9r01qk56kc51dgd75bfl9r01qk56kc51e0"

UTC_TZ = datetime.timezone.utc
try:
    DISPLAY_TZ = ZoneInfo("Asia/Hebron")
except Exception:
    DISPLAY_TZ = datetime.timezone(datetime.timedelta(hours=2))

# ساعات العمل المعتمدة لجميع الاستراتيجيات بتوقيت غزة: من 10:00 صباحاً حتى 10:00 مساءً (10:00 -> 21:59)
TRADING_START_HOUR = 10
TRADING_END_HOUR = 22

key_lock = threading.Lock()
cache_lock = threading.Lock()
autopilot_lock = threading.Lock()
cooldown_lock = threading.Lock()

current_key_index = 0
key_cooldowns = {i: 0.0 for i in range(len(TWELVE_DATA_KEYS))}

# تجميد الزوج 15 دقيقة بعد الإشارة في الوضع الدفاعي v5.3 (لكل زوج وفريم، مع السماح بإعادة قراءة نفس الشمعة)
PAIR_SIGNAL_COOLDOWN = {}
PAIR_COOLDOWN_SECONDS = 900


AUTO_PILOT_DURATION_SECONDS = 6 * 3600
AUTO_PILOT_STATE = {
    "active": False,
    "expires_at": 0.0
}

# كاش ذكي يتحقق من اكتمال إغلاق الشمعة الأخيرة قبل منحه مدة صلاحية طويلة
CACHE_STORE = {}
CACHE_TTL_BY_TF = {
    "1M": 55,
    "5M": 290,
    "15M": 890,
    "1H": 3590
}
INCOMPLETE_CANDLE_TTL = 6
STALE_MAX_AGE_SECONDS = 900

thread_local = threading.local()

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
    "USD/JPY", "GBP/USD", "USD/CHF", "AUD/USD", "NZD/USD"
]

TIMEFRAME_MAP = {
    "1M": "1min",
    "5M": "5min",
    "15M": "15min",
    "1H": "1h"
}

TIMEFRAME_SECONDS = {
    "1M": 60,
    "5M": 300,
    "15M": 900,
    "1H": 3600
}

STRATEGY_META = {
    "1": {
        "name": "1. v1 A+ الأساسية",
        "timeframe": "15M",
        "expiry": "15د",
        "indicators_desc": "BB(15, 2.0) + EMA(200) + RSI(14) + ATR(14) | 10:00 ص – 10:00 م"
    },
    "2": {
        "name": "2. V1_Original",
        "timeframe": "15M",
        "expiry": "30د",
        "indicators_desc": "BB(20, 2.0) + RSI(7) + ADX(14) | بدون JPY | 10:00 ص – 10:00 م"
    },
    "3": {
        "name": "3. S3_Calm_Plus_Day",
        "timeframe": "15M",
        "expiry": "30د",
        "indicators_desc": "BB(15, 2.0) + RSI(14) + ADX(14) | بدون JPY | 10:00 ص – 10:00 م"
    },
    "4": {
        "name": "4. F4_Z2.0_R14_32",
        "timeframe": "5M",
        "expiry": "5د",
        "indicators_desc": "Z-Score(20, ±2.0) + BB(20, 2.0) + RSI(14) + ADX(14) | 10:00 ص – 10:00 م"
    },
    "5": {
        "name": "5. Stochastic Extreme",
        "timeframe": "1H",
        "expiry": "60د",
        "indicators_desc": "Stochastic(9, 5) + EMA(200) | 10:00 ص – 10:00 م"
    },
    "6": {
        "name": "6. v5.3 الدفاعية",
        "timeframe": "15M",
        "expiry": "15د",
        "indicators_desc": "BB(15, 2.3) + EMA(200) + تجميد حماية | 10:00 ص – 10:00 م"
    },
    "7": {
        "name": "7. بولنجر ترند 2.5σ (5M ← انتهاء 5د | BB 20,2.5 + EMA200)",
        "timeframe": "5M",
        "expiry": "5د",
        "indicators_desc": "BB(20, 2.5) + EMA(200) | ارتداد مع اتجاه الترند | 10:00 ص – 10:00 م"
    }
}

def get_expiry_label(strategy_id, timeframe):
    tf = normalize_timeframe(timeframe)
    if strategy_id in ("2", "3"):
        return "30د" if tf == "15M" else ("10د" if tf == "5M" else "60د")
    if strategy_id == "5":
        return "60د"
    if strategy_id == "7":
        return "5د"
    if tf == "1M":
        return "1د"
    if tf == "5M":
        return "5د"
    if tf == "1H":
        return "60د"
    return "15د"

def check_trading_hours(now_dt=None):
    """فحص موحّد لجميع الاستراتيجيات: العمل فقط من 10:00 صباحاً حتى 10:00 مساءً بتوقيت غزة (الإثنين–الجمعة)."""
    local_now = now_dt if now_dt is not None else datetime.datetime.now(DISPLAY_TZ)
    time_str = local_now.strftime("%H:%M")
    if local_now.weekday() >= 5:
        return False, time_str, f"السوق مغلق (عطلة نهاية الأسبوع) — يعمل البوت من الإثنين للجمعة (10:00 ص – 10:00 م بتوقيت غزة)."
    if not (TRADING_START_HOUR <= local_now.hour < TRADING_END_HOUR):
        return False, time_str, f"خارج ساعات العمل المعتمدة (10:00 صباحاً – 10:00 مساءً بتوقيت غزة | الوقت الآن {time_str})."
    return True, time_str, ""

def safe_round(val, digits):
    if val is None:
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(f):
        return None
    return round(f, digits)

def safe_float(val, default=0.0):
    try:
        f = float(val)
        return f if math.isfinite(f) else default
    except (TypeError, ValueError):
        return default

def normalize_symbol(raw_sym):
    sym = str(raw_sym or "AUD/JPY").strip().upper()
    if "/" not in sym and len(sym) == 6:
        sym = f"{sym[:3]}/{sym[3:]}"
    return sym

def normalize_timeframe(raw_tf):
    tf = str(raw_tf or "5M").strip().upper()
    return tf if tf in TIMEFRAME_MAP else "5M"

def normalize_strategy(raw_strat):
    s = str(raw_strat or "0").strip().lower()
    if s in ("0", "all", "auto") or "0." in s:
        return "0"
    # 7 قبل البقية: اسم الاستراتيجية يحتوي "2.5σ" و"20,2.5" وكان بينطابق غلط مع فحص "2."
    if s in ("7", "bb_trend", "bb25", "bb25_trend", "bollinger_trend", "m5_bb_trend") or s.startswith("7.") or "بولنجر ترند" in s:
        return "7"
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

def get_available_key_index(now_ts):
    global current_key_index
    with key_lock:
        num_keys = len(TWELVE_DATA_KEYS)
        for offset in range(num_keys):
            idx = (current_key_index + offset) % num_keys
            if now_ts >= key_cooldowns.get(idx, 0.0):
                current_key_index = (idx + 1) % num_keys
                return idx
        return None

def mark_key_cooldown(idx, seconds=55.0):
    with key_lock:
        key_cooldowns[idx] = time.time() + seconds

def cleanup_cache(now_ts):
    with cache_lock:
        expired = [k for k, (ts, _, _) in CACHE_STORE.items() if (now_ts - ts) >= STALE_MAX_AGE_SECONDS]
        for k in expired:
            CACHE_STORE.pop(k, None)

def check_autopilot_state():
    now_ts = time.time()
    with autopilot_lock:
        if AUTO_PILOT_STATE["active"] and now_ts >= AUTO_PILOT_STATE["expires_at"]:
            AUTO_PILOT_STATE["active"] = False
            AUTO_PILOT_STATE["expires_at"] = 0.0
        active = AUTO_PILOT_STATE["active"]
        remaining = max(0, int(AUTO_PILOT_STATE["expires_at"] - now_ts)) if active else 0
        return active, remaining

# ==========================================
# 2. Fetch Candles (Freshness-Verified Cache — No Silent Stale Signals)
# ==========================================
def fetch_candles(symbol, timeframe="5M", outputsize=260, allow_stale=False):
    """
    Returns (df, error_msg, is_stale).
    - إذا لم تصل الشمعة المغلقة الأحدث بعد من Twelve Data، يُحفظ الكاش لـ 6 ثوانٍ فقط لمنع التجميد.
    - عند ضغط المفاتيح: allow_stale=False يمنع إطلاق أي إشارة حية على شموع قديمة.
    """
    symbol = normalize_symbol(symbol)
    tf_upper = normalize_timeframe(timeframe)
    interval = TIMEFRAME_MAP[tf_upper]
    tf_sec = TIMEFRAME_SECONDS[tf_upper]
    full_ttl = CACHE_TTL_BY_TF[tf_upper]
    cache_key = f"{symbol}_{interval}"
    now = time.time()

    cleanup_cache(now)

    with cache_lock:
        if cache_key in CACHE_STORE:
            cached_time, cached_ttl, cached_df = CACHE_STORE[cache_key]
            same_candle_bucket = int(cached_time // tf_sec) == int(now // tf_sec)
            if same_candle_bucket and (now - cached_time) < cached_ttl:
                return cached_df.copy(), None, False

    last_error = "تم الوصول للحد المؤقت للطلبات (24 طلب/دقيقة) — انتظر 45 ثانية ثم أعد المحاولة."
    num_keys = len(TWELVE_DATA_KEYS)
    session = get_http_session()

    for _ in range(num_keys):
        idx = get_available_key_index(time.time())
        if idx is None:
            break

        api_key = TWELVE_DATA_KEYS[idx]
        url = (
            f"https://api.twelvedata.com/time_series"
            f"?symbol={symbol}&interval={interval}&outputsize={outputsize}"
            f"&apikey={api_key}&timezone=UTC"
        )
        try:
            resp = session.get(url, timeout=12)
            if resp.status_code == 429:
                mark_key_cooldown(idx, 55.0)
                continue
            if resp.status_code != 200:
                last_error = f"استجابة غير متوقعة من مزود البيانات (HTTP {resp.status_code})."
                continue

            data = resp.json()
            if data.get("status") == "error":
                code = data.get("code", 0)
                msg = str(data.get("message", ""))
                if code == 429 or "run out of API credits" in msg:
                    mark_key_cooldown(idx, 55.0)
                    continue
                return None, f"تنبيه من مزود البيانات: {msg or 'خطأ غير معروف'}", False

            values = data.get("values")
            if not values or len(values) < 205:
                return None, "بيانات الشموع غير كافية لحساب المؤشرات بدقة.", False

            df = pd.DataFrame(values)
            for col in ["open", "high", "low", "close"]:
                df[col] = pd.to_numeric(df[col], errors="coerce")
            df["open_dt_utc"] = pd.to_datetime(df["datetime"], utc=True, errors="coerce")
            df = df.replace([np.inf, -np.inf], np.nan)
            df = df.dropna(subset=["open", "high", "low", "close", "open_dt_utc"])

            if len(df) < 205:
                return None, "البيانات الرقمية للشموع غير صالحة.", False

            df["open_ts"] = [int(ts.timestamp()) for ts in df["open_dt_utc"]]
            df = df.sort_values("open_ts").drop_duplicates(subset=["open_ts"], keep="last").reset_index(drop=True)

            if len(df) < 205:
                return None, "الشموع الفريدة المتاحة غير كافية لحساب المؤشرات.", False

            fetch_now = time.time()
            expected_last_closed_ts = (int(fetch_now // tf_sec) - 1) * tf_sec
            closed_mask = (df["open_ts"] + tf_sec) <= fetch_now
            latest_closed_ts = int(df.loc[closed_mask, "open_ts"].iloc[-1]) if closed_mask.any() else 0
            # إذا تأخر المزود في نشر آخر شمعة مغلقة، نمنحه TTL قصيراً (6 ثوانٍ) فقط
            effective_ttl = full_ttl if latest_closed_ts >= expected_last_closed_ts else INCOMPLETE_CANDLE_TTL

            with cache_lock:
                CACHE_STORE[cache_key] = (fetch_now, effective_ttl, df.copy())

            return df, None, False

        except Exception:
            last_error = "انقطع الاتصال المؤقت بالسيرفر — أعد المحاولة بعد ثوانٍ."

    if allow_stale:
        with cache_lock:
            if cache_key in CACHE_STORE:
                _, _, stale_df = CACHE_STORE[cache_key]
                if stale_df is not None and len(stale_df) >= 205:
                    return stale_df.copy(), None, True

    return None, last_error, False

def filter_closed_candles(df, timeframe):
    """Strictly drop any in-progress candle where open_ts + tf_sec > now_utc."""
    if df is None or len(df) == 0:
        return pd.DataFrame(columns=["open", "high", "low", "close", "open_dt_utc", "open_ts"]), 0.0
    tf_sec = TIMEFRAME_SECONDS[normalize_timeframe(timeframe)]
    now_ts = time.time()
    live_price = safe_float(df["close"].iloc[-1], 0.0)
    closed_df = df[(df["open_ts"] + tf_sec) <= now_ts].copy().reset_index(drop=True)
    return closed_df, live_price

# ==========================================
# 3. Indicators Engine (Exact Math for All 6 Strategies)
# ==========================================
def calculate_indicators(closed_df):
    df = closed_df.copy()
    indicator_cols = [
        "bb_mid", "bb_upper", "bb_lower", "bb_upper_23", "bb_lower_23",
        "bb20_mid", "bb20_upper", "bb20_lower", "bb25_upper", "bb25_lower", "zscore20",
        "ema200", "rsi", "rsi7", "atr", "adx", "stoch_k", "stoch_d"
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
    std20 = close.rolling(window=20, min_periods=20).std()
    df["bb20_mid"] = sma20
    df["bb20_upper"] = sma20 + (2.0 * std20)
    df["bb20_lower"] = sma20 - (2.0 * std20)
    # الاستراتيجية 7: بولنجر 20 بمعامل 2.5 — نفس std20 (نفس انحراف العينة المستخدم بـ BB(20,2.0))
    df["bb25_upper"] = sma20 + (2.5 * std20)
    df["bb25_lower"] = sma20 - (2.5 * std20)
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
    tr = pd.concat([
        high - low,
        (high - prev_close).abs(),
        (low - prev_close).abs()
    ], axis=1).max(axis=1)
    atr14 = tr.ewm(alpha=1.0 / 14.0, min_periods=14, adjust=False).mean()
    df["atr"] = atr14

    up_m = high - high.shift(1)
    dn_m = low.shift(1) - low
    pdm = np.where((up_m > dn_m) & (up_m > 0.0), up_m, 0.0)
    mdm = np.where((dn_m > up_m) & (dn_m > 0.0), dn_m, 0.0)
    atr_safe = atr14.replace(0.0, np.nan)
    pdi = 100.0 * pd.Series(pdm, index=df.index).ewm(alpha=1.0 / 14.0, min_periods=14, adjust=False).mean() / atr_safe
    mdi = 100.0 * pd.Series(mdm, index=df.index).ewm(alpha=1.0 / 14.0, min_periods=14, adjust=False).mean() / atr_safe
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

    candidates = [safe_float(p, np.nan) for p in list(recent["high"].values) + list(recent["low"].values)]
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
    resistances = sorted([l for l in levels if l["price"] > current_close and l["touches"] >= min_touches], key=lambda x: x["price"])[:3]
    supports = sorted([l for l in levels if l["price"] <= current_close and l["touches"] >= min_touches], key=lambda x: -x["price"])[:3]

    if not resistances:
        resistances = sorted([l for l in levels if l["price"] > current_close], key=lambda x: x["price"])[:2]
    if not supports:
        supports = sorted([l for l in levels if l["price"] <= current_close], key=lambda x: -x["price"])[:2]

    return resistances, supports, fib_levels

def _calc_dynamic_confidence(base: int, rsi_val: float, adx_val: float, z_val: float, is_call: bool) -> int:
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
    candle_open_ts = int(c["open_ts"]) if "open_ts" in c and not pd.isna(c["open_ts"]) else 0

    required_map = {
        "1": ["bb_upper", "bb_lower", "ema200", "rsi", "atr"],
        "2": ["bb20_upper", "bb20_lower", "rsi7", "adx"],
        "3": ["bb_upper", "bb_lower", "rsi", "adx"],
        "4": ["zscore20", "rsi", "adx"],
        "5": ["ema200", "stoch_k", "stoch_d"],
        "6": ["bb_upper_23", "bb_lower_23", "ema200"],
        "7": ["bb25_upper", "bb25_lower", "ema200"],
    }
    req_cols = required_map.get(strategy_id, ["bb_upper", "bb_lower", "ema200"])

    if any((col not in c) or pd.isna(c[col]) or not math.isfinite(float(c[col])) for col in req_cols) or (
        strategy_id == "5" and (pd.isna(prev["stoch_k"]) or pd.isna(prev["stoch_d"]))
    ):
        return "WAIT", "مؤشرات التهيئة غير مكتملة (NaN) — تم تخطي التقييم.", 0

    open_p = safe_float(c["open"])
    close_p = safe_float(c["close"])
    bb15_u = safe_float(c["bb_upper"], close_p)
    bb15_l = safe_float(c["bb_lower"], close_p)
    bb20_u = safe_float(c["bb20_upper"], bb15_u)
    bb20_l = safe_float(c["bb20_lower"], bb15_l)
    bb23_u = safe_float(c["bb_upper_23"], bb15_u)
    bb23_l = safe_float(c["bb_lower_23"], bb15_l)
    bb25_u = safe_float(c["bb25_upper"], bb20_u) if "bb25_upper" in c else bb20_u
    bb25_l = safe_float(c["bb25_lower"], bb20_l) if "bb25_lower" in c else bb20_l
    ema200 = safe_float(c["ema200"], close_p)
    r14 = safe_float(c["rsi"], 50.0)
    r7 = safe_float(c["rsi7"], 50.0)
    atr = safe_float(c["atr"], 0.0)
    adx = safe_float(c["adx"], 50.0)
    z20 = safe_float(c["zscore20"], 0.0)

    # 1. v1 A+ الأساسية (تعمل على 5M و 15M مع EMA200 و BB 15,2.0)
    if strategy_id == "1":
        body_size = abs(close_p - open_p)
        not_blowout = (atr <= 0.0) or (body_size <= 2.2 * atr)

        if close_p > ema200 and close_p <= bb15_l and r14 <= 42.0 and not_blowout:
            conf = _calc_dynamic_confidence(58, r14, adx, z20, is_call=True)
            return "CALL", f"[1. v1 A+ | انتهاء {exp_lbl}] إغلاق <= BB(15,2.0) وفوق EMA200 (RSI={r14:.1f})", conf
        if close_p < ema200 and close_p >= bb15_u and r14 >= 58.0 and not_blowout:
            conf = _calc_dynamic_confidence(58, r14, adx, z20, is_call=False)
            return "PUT", f"[1. v1 A+ | انتهاء {exp_lbl}] إغلاق >= BB(15,2.0) وتحت EMA200 (RSI={r14:.1f})", conf
        return "WAIT", "[1. v1 A+] بانتظار إغلاق شمعة A+ خارج BB(15,2.0) مع توافق EMA 200", 0

    # 2. V1_Original (تعمل 10:00 ص – 10:00 م | بدون JPY)
    if strategy_id == "2":
        if is_jpy:
            return "WAIT", f"[2. V1_Original | انتهاء {exp_lbl}] أزواج الين (JPY) مستبعدة في هذه الاستراتيجية.", 0
        if adx >= 27.0:
            return "WAIT", f"[2. V1_Original | انتهاء {exp_lbl}] السوق ترندي (ADX={adx:.1f} >= 27).", 0

        if close_p < open_p and close_p < bb20_l and r7 < 22.0:
            conf = _calc_dynamic_confidence(59, r7, adx, z20, is_call=True)
            return "CALL", f"[2. V1_Original | انتهاء {exp_lbl}] شمعة هابطة تحت BB(20,2.0) + RSI7={r7:.1f} + ADX={adx:.1f}", conf
        if close_p > open_p and close_p > bb20_u and r7 > 78.0:
            conf = _calc_dynamic_confidence(59, r7, adx, z20, is_call=False)
            return "PUT", f"[2. V1_Original | انتهاء {exp_lbl}] شمعة صاعدة فوق BB(20,2.0) + RSI7={r7:.1f} + ADX={adx:.1f}", conf
        return "WAIT", f"[2. V1_Original | انتهاء {exp_lbl}] مراقبة BB(20,2.0) + RSI7 ({r7:.1f}) | ADX={adx:.1f}", 0

    # 3. S3_Calm_Plus_Day (تعمل 10:00 ص – 10:00 م | بدون JPY)
    if strategy_id == "3":
        if is_jpy:
            return "WAIT", f"[3. S3_Calm_Plus_Day | انتهاء {exp_lbl}] أزواج الين (JPY) مستبعدة في هذه الاستراتيجية.", 0
        if adx >= 27.0:
            return "WAIT", f"[3. S3_Calm_Plus_Day | انتهاء {exp_lbl}] السوق ترندي (ADX={adx:.1f} >= 27).", 0

        if r14 <= 30.0 and close_p <= bb15_l:
            conf = _calc_dynamic_confidence(58, r14, adx, z20, is_call=True)
            return "CALL", f"[3. S3_Calm_Plus_Day | انتهاء {exp_lbl}] تشبع RSI14={r14:.1f} وإغلاق <= BB(15,2.0) | ADX={adx:.1f}", conf
        if r14 >= 70.0 and close_p >= bb15_u:
            conf = _calc_dynamic_confidence(58, r14, adx, z20, is_call=False)
            return "PUT", f"[3. S3_Calm_Plus_Day | انتهاء {exp_lbl}] تشبع RSI14={r14:.1f} وإغلاق >= BB(15,2.0) | ADX={adx:.1f}", conf
        return "WAIT", f"[3. S3_Calm_Plus_Day | انتهاء {exp_lbl}] مراقبة RSI14 ({r14:.1f}) مع BB(15,2.0) | ADX={adx:.1f}", 0

    # 4. F4_Z2.0_R14_32 (معايرة متوازنة لفريم 5M لالتقاط الارتدادات الحقيقية بانتظام)
    if strategy_id == "4":
        if adx >= 28.0:
            return "WAIT", f"[4. F4_Z2.0_R14_32 | فريم {tf} / انتهاء {exp_lbl}] السوق ترندي (ADX={adx:.1f} >= 28).", 0

        if close_p < open_p and z20 <= -2.0 and r14 <= 32.0:
            conf = _calc_dynamic_confidence(58, r14, adx, z20, is_call=True)
            return "CALL", f"[4. F4_Z2.0_R14_32 | انتهاء {exp_lbl}] انحراف Z={z20:.2f} + RSI14={r14:.1f} + ADX={adx:.1f}", conf
        if close_p > open_p and z20 >= 2.0 and r14 >= 68.0:
            conf = _calc_dynamic_confidence(58, r14, adx, z20, is_call=False)
            return "PUT", f"[4. F4_Z2.0_R14_32 | انتهاء {exp_lbl}] انحراف Z={z20:.2f} + RSI14={r14:.1f} + ADX={adx:.1f}", conf
        return "WAIT", f"[4. F4_Z2.0_R14_32 | انتهاء {exp_lbl}] مراقبة Z-Score ({z20:.2f}) + RSI14 ({r14:.1f}) | ADX={adx:.1f}", 0

    # 5. Stochastic Extreme (1H)
    if strategy_id == "5":
        k_curr = safe_float(c["stoch_k"], 50.0)
        d_curr = safe_float(c["stoch_d"], 50.0)
        k_prev = safe_float(prev["stoch_k"], 50.0)
        d_prev = safe_float(prev["stoch_d"], 50.0)

        if close_p > ema200 and k_prev <= d_prev and k_curr > d_curr and k_curr < 10.0:
            return "CALL", f"[5. Stochastic Extreme | انتهاء {exp_lbl}] تقاطع صاعد Stoch(9,5) تحت 10 (K={k_curr:.1f}, D={d_curr:.1f}) فوق EMA200", 62
        if close_p < ema200 and k_prev >= d_prev and k_curr < d_curr and k_curr > 90.0:
            return "PUT", f"[5. Stochastic Extreme | انتهاء {exp_lbl}] تقاطع هابط Stoch(9,5) فوق 90 (K={k_curr:.1f}, D={d_curr:.1f}) تحت EMA200", 62
        return "WAIT", f"[5. Stochastic Extreme] مراقبة Stoch(9,5) (K={k_curr:.1f}, D={d_curr:.1f}) مع EMA200", 0

    # 6. v5.3 الدفاعية (تعمل 10:00 ص – 10:00 م + تجميد حماية)
    if strategy_id == "6":
        now_ts = time.time()
        cd_key = (symbol, tf)
        with cooldown_lock:
            cd_info = PAIR_SIGNAL_COOLDOWN.get(cd_key)
        if cd_info is not None:
            cd_candle_ts, cd_until = cd_info
            if candle_open_ts != cd_candle_ts and now_ts < cd_until:
                rem = int(cd_until - now_ts)
                return "WAIT", f"[6. v5.3 الدفاعية] الزوج في فترة تجميد حماية ({rem} ثانية متبقية).", 0

        pip_size = 0.01 if is_jpy else 0.0001
        if close_p > ema200 and (bb23_l - close_p) >= pip_size:
            pips_out = (bb23_l - close_p) / pip_size
            with cooldown_lock:
                PAIR_SIGNAL_COOLDOWN[cd_key] = (candle_open_ts, now_ts + PAIR_COOLDOWN_SECONDS)
            return "CALL", f"[6. v5.3 الدفاعية | انتهاء {exp_lbl}] اختراق سفلي BB(15,2.3) بـ {pips_out:.1f} نقطة فوق EMA200", 63
        if close_p < ema200 and (close_p - bb23_u) >= pip_size:
            pips_out = (close_p - bb23_u) / pip_size
            with cooldown_lock:
                PAIR_SIGNAL_COOLDOWN[cd_key] = (candle_open_ts, now_ts + PAIR_COOLDOWN_SECONDS)
            return "PUT", f"[6. v5.3 الدفاعية | انتهاء {exp_lbl}] اختراق علوي BB(15,2.3) بـ {pips_out:.1f} نقطة تحت EMA200", 63
        return "WAIT", "[6. v5.3 الدفاعية] بانتظار اختراق BB(15,2.3) بمسافة >= 1.0 نقطة مع EMA200", 0

    # 7. بولنجر ترند 2.5σ (5M | BB 20,2.5 + EMA 200) — القاعدة المتحققة: ارتداد مع اتجاه الترند
    if strategy_id == "7":
        if close_p < bb25_l and close_p > ema200:
            conf = _calc_dynamic_confidence(60, r14, adx, z20, is_call=True)
            return "CALL", f"[7. بولنجر ترند 2.5σ | انتهاء {exp_lbl}] إغلاق تحت BB(20,2.5) وفوق EMA200", conf
        if close_p > bb25_u and close_p < ema200:
            conf = _calc_dynamic_confidence(60, r14, adx, z20, is_call=False)
            return "PUT", f"[7. بولنجر ترند 2.5σ | انتهاء {exp_lbl}] إغلاق فوق BB(20,2.5) وتحت EMA200", conf
        return "WAIT", f"[7. بولنجر ترند 2.5σ | انتهاء {exp_lbl}] بانتظار إغلاق خارج BB(20,2.5) مع اتجاه EMA200", 0

    return "WAIT", "استراتيجية غير معروفة.", 0

def get_bb_columns_for_strategy(strategy_id):
    if strategy_id in ("2", "4"):
        return "bb20_upper", "bb20_lower"
    if strategy_id == "6":
        return "bb_upper_23", "bb_lower_23"
    if strategy_id == "7":
        return "bb25_upper", "bb25_lower"
    return "bb_upper", "bb_lower"

def build_strategy_indicators_snapshot(c, strategy_id, timeframe, decimals):
    def fmt(col, dig=None):
        if col not in c:
            return None
        d = decimals if dig is None else dig
        return safe_round(c[col], d)

    sid = strategy_id
    if sid == "0":
        sid = "4" if timeframe == "5M" else ("5" if timeframe == "1H" else "1")

    meta = STRATEGY_META.get(sid, STRATEGY_META["1"])
    exp_lbl = get_expiry_label(sid, timeframe)
    items = []

    if sid == "1":
        items = [
            {"label": "BB Upper (15, 2.0)", "value": fmt("bb_upper")},
            {"label": "BB Lower (15, 2.0)", "value": fmt("bb_lower")},
            {"label": "EMA 200", "value": fmt("ema200")},
            {"label": "RSI (14)", "value": fmt("rsi", 1)},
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
    elif sid == "7":
        items = [
            {"label": "BB Upper (20, 2.5)", "value": fmt("bb25_upper")},
            {"label": "BB Lower (20, 2.5)", "value": fmt("bb25_lower")},
            {"label": "EMA 200", "value": fmt("ema200")},
        ]

    return {
        "active_strategy_id": sid,
        "strategy_name": meta["name"],
        "expiry": exp_lbl,
        "description": meta["indicators_desc"],
        "items": items
    }

def evaluate_strategy(closed_df, live_price, symbol, strategy_id, timeframe="5M", is_stale=False, now_dt=None):
    decimals = get_price_decimals(symbol)
    strategy_id = normalize_strategy(strategy_id)
    tf = normalize_timeframe(timeframe)
    hours_ok, gaza_time_str, hours_reason = check_trading_hours(now_dt)

    default_sid = "4" if tf == "5M" else ("5" if tf == "1H" else "1")
    active_sid = default_sid if strategy_id == "0" else strategy_id

    if len(closed_df) < 201:
        return {
            "signal": "WAIT",
            "reason": "بيانات الشموع المغلقة غير كافية لحساب المؤشرات (أقل من 201 شمعة).",
            "confidence": 0,
            "matched_strategy_id": active_sid,
            "signal_strategy_id": active_sid,
            "signal_strategy_name": STRATEGY_META[active_sid]["name"] if strategy_id != "0" else "0. الفحص الشامل لكل الاستراتيجيات",
            "signal_expiry": get_expiry_label(active_sid, tf),
            "trading_hours_active": hours_ok,
            "gaza_time": gaza_time_str,
            "is_stale": bool(is_stale),
            "live_price": safe_round(live_price, decimals),
            "bb_upper": None, "bb_lower": None, "ema200": None,
            "resistances": [], "supports": [], "fib": {},
            "strategy_indicators": {"items": []}
        }

    c = closed_df.iloc[-1]
    matched_id = active_sid

    if is_stale:
        signal = "WAIT"
        reason = "بيانات الشارت مخزنة مؤقتاً بسبب ضغط مفاتيح المزود — تم تعطيل الإشارة حتى وصول شمعة حديثة."
        confidence = 0
        signal_strat_name = STRATEGY_META[active_sid]["name"] if strategy_id != "0" else "0. الفحص الشامل لكل الاستراتيجيات"
        bb_u_col, bb_l_col = get_bb_columns_for_strategy(active_sid)
        snap_id = strategy_id
    elif not hours_ok:
        signal = "WAIT"
        reason = hours_reason
        confidence = 0
        signal_strat_name = STRATEGY_META[active_sid]["name"] if strategy_id != "0" else "0. الفحص الشامل لكل الاستراتيجيات"
        bb_u_col, bb_l_col = get_bb_columns_for_strategy(active_sid)
        snap_id = strategy_id
    elif strategy_id == "0":
        if tf == "5M":
            candidate_ids = ["4", "1", "2", "3"]
        elif tf == "1H":
            candidate_ids = ["5", "1"]
        elif tf == "15M":
            candidate_ids = ["1", "2", "3", "6"]
        else:
            candidate_ids = ["4", "1"]

        signal = "WAIT"
        reason = f"[فحص شامل - {tf}] لا توجد إشارة مطابقة حالياً ضمن استراتيجيات هذا الفريم."
        confidence = 0
        matched_id = candidate_ids[0]
        matched_hits = []

        for sid in candidate_ids:
            sig, rsn, conf = evaluate_single_strategy(closed_df, symbol, sid, tf, now_dt=now_dt)
            if sig in ("CALL", "PUT"):
                matched_hits.append((sid, sig, rsn, conf))
                if conf > confidence:
                    signal, reason, confidence, matched_id = sig, rsn, conf, sid

        bb_u_col, bb_l_col = get_bb_columns_for_strategy(matched_id)
        if signal in ("CALL", "PUT"):
            same_dir_ids = [sid for sid, sig, _, _ in matched_hits if sig == signal]
            if len(same_dir_ids) > 1:
                signal_strat_name = "توافق: " + " + ".join(STRATEGY_META[s]["name"] for s in same_dir_ids)
                confidence = min(82, confidence + 3)
            else:
                signal_strat_name = STRATEGY_META[matched_id]["name"]
            snap_id = matched_id
        else:
            signal_strat_name = f"0. الفحص الشامل ({' + '.join(STRATEGY_META[s]['name'] for s in candidate_ids)})"
            snap_id = "0"
    else:
        signal, reason, confidence = evaluate_single_strategy(closed_df, symbol, strategy_id, tf, now_dt=now_dt)
        matched_id = strategy_id
        signal_strat_name = STRATEGY_META[strategy_id]["name"]
        bb_u_col, bb_l_col = get_bb_columns_for_strategy(strategy_id)
        snap_id = strategy_id

    resistances, supports, fib_levels = detect_sr_and_fib(closed_df, symbol, strategy_id=matched_id, timeframe=tf)
    strat_ind = build_strategy_indicators_snapshot(c, snap_id, tf, decimals)

    return {
        "signal": signal,
        "reason": reason,
        "confidence": int(confidence),
        "matched_strategy_id": matched_id,
        "signal_strategy_id": matched_id,
        "signal_strategy_name": signal_strat_name,
        "signal_expiry": get_expiry_label(matched_id, tf),
        "trading_hours_active": hours_ok,
        "gaza_time": gaza_time_str,
        "is_stale": bool(is_stale),
        "live_price": safe_round(live_price, decimals),
        "bb_upper": safe_round(c[bb_u_col], decimals) if bb_u_col in c else None,
        "bb_lower": safe_round(c[bb_l_col], decimals) if bb_l_col in c else None,
        "ema200": safe_round(c["ema200"], decimals) if "ema200" in c else None,
        "resistances": [{"price": safe_round(r["price"], decimals), "touches": int(r["touches"])} for r in resistances],
        "supports": [{"price": safe_round(s["price"], decimals), "touches": int(s["touches"])} for s in supports],
        "fib": fib_levels,
        "strategy_indicators": strat_ind
    }

def scan_single_pair(sym, timeframe, strategy):
    # allow_stale=False يضمن عدم إصدار أي إشارة حية من بيانات مخزنة قديمة
    df, err, _ = fetch_candles(sym, timeframe, allow_stale=False)
    if err or df is None:
        return sym, {"signal": "WAIT", "reason": err or "تعذر جلب البيانات", "confidence": 0, "live_price": None}, False
    closed_df, live_price = filter_closed_candles(df, timeframe)
    closed_df = calculate_indicators(closed_df)
    res = evaluate_strategy(closed_df, live_price, sym, strategy, timeframe, is_stale=False)
    return sym, res, True

# ==========================================
# 4. Autopilot Routes (6 Hours)
# ==========================================
@app.api_route("/api/autopilot/start", methods=["GET", "POST"])
@app.api_route("/autopilot/start", methods=["GET", "POST"])
def api_autopilot_start():
    now_ts = time.time()
    with autopilot_lock:
        AUTO_PILOT_STATE["active"] = True
        AUTO_PILOT_STATE["expires_at"] = now_ts + AUTO_PILOT_DURATION_SECONDS
    return JSONResponse({
        "ok": True,
        "active": True,
        "remaining_seconds": AUTO_PILOT_DURATION_SECONDS
    })

@app.api_route("/api/autopilot/stop", methods=["GET", "POST"])
@app.api_route("/autopilot/stop", methods=["GET", "POST"])
def api_autopilot_stop():
    with autopilot_lock:
        AUTO_PILOT_STATE["active"] = False
        AUTO_PILOT_STATE["expires_at"] = 0.0
    return JSONResponse({
        "ok": True,
        "active": False,
        "remaining_seconds": 0
    })

@app.get("/api/autopilot/status")
@app.get("/autopilot/status")
def api_autopilot_status():
    active, remaining = check_autopilot_state()
    hours_ok, gaza_time_str, _ = check_trading_hours()
    return JSONResponse({
        "ok": True,
        "active": active,
        "remaining_seconds": remaining,
        "trading_hours_active": hours_ok,
        "gaza_time": gaza_time_str
    })

# ==========================================
# 5. Main API & Frontend Routes
# ==========================================
@app.get("/")
def index():
    return FileResponse(os.path.join(BASE_DIR, "index.html"))

@app.get("/api/price")
def api_price(symbol: str = Query(default="EUR/USD")):
    """Lightweight last-price endpoint (1 data credit) used by the page ticker."""
    sym = normalize_symbol(symbol)
    session = get_http_session()
    last_err = "\u062a\u0639\u0630\u0631 \u062c\u0644\u0628 \u0627\u0644\u0633\u0639\u0631."
    for _ in range(len(TWELVE_DATA_KEYS)):
        idx = get_available_key_index(time.time())
        if idx is None:
            break
        api_key = TWELVE_DATA_KEYS[idx]
        url = f"https://api.twelvedata.com/price?symbol={sym}&apikey={api_key}"
        try:
            resp = session.get(url, timeout=8)
            if resp.status_code == 429:
                mark_key_cooldown(idx, 55.0)
                continue
            data = resp.json()
            if isinstance(data, dict) and data.get("status") == "error":
                msg = str(data.get("message", ""))
                if data.get("code") == 429 or "credits" in msg.lower():
                    mark_key_cooldown(idx, 55.0)
                    continue
                last_err = msg or last_err
                continue
            price = safe_float(data.get("price") if isinstance(data, dict) else None, 0.0)
            if price > 0:
                return JSONResponse({
                    "ok": True,
                    "symbol": sym,
                    "price": safe_round(price, get_price_decimals(sym)),
                    "ts": int(time.time()),
                })
        except Exception:
            continue
    return JSONResponse({"ok": False, "symbol": sym, "error": last_err})

@app.get("/api/analyze")
@app.get("/analyze")
def api_analyze(
    symbol: str = Query(default="AUD/JPY"),
    timeframe: str = Query(default="5M"),
    strategy: str = Query(default="0")
):
    sym = normalize_symbol(symbol)
    tf = normalize_timeframe(timeframe)
    strat = normalize_strategy(strategy)
    decimals = get_price_decimals(sym)

    df, err, is_stale = fetch_candles(sym, tf, allow_stale=True)
    if err:
        return JSONResponse({"ok": False, "error": err})

    closed_df, live_price = filter_closed_candles(df, tf)
    closed_df = calculate_indicators(closed_df)
    analysis = evaluate_strategy(closed_df, live_price, sym, strat, tf, is_stale=is_stale)

    matched_strat = analysis.get("matched_strategy_id", strat)
    bb_u_col, bb_l_col = get_bb_columns_for_strategy(matched_strat)

    now_local = datetime.datetime.now(DISPLAY_TZ)
    now_offset = now_local.utcoffset()
    fixed_offset_sec = int(now_offset.total_seconds()) if now_offset is not None else 7200

    chart_df = closed_df.tail(90).copy()
    candles = []
    last_ts = -1
    for _, row in chart_df.iterrows():
        local_dt = row["open_dt_utc"].to_pydatetime().astimezone(DISPLAY_TZ)
        local_epoch = int(row["open_ts"]) + fixed_offset_sec
        if local_epoch <= last_ts:
            continue
        o_val = safe_round(row["open"], decimals)
        h_val = safe_round(row["high"], decimals)
        l_val = safe_round(row["low"], decimals)
        c_val = safe_round(row["close"], decimals)
        if None in (o_val, h_val, l_val, c_val):
            continue
        last_ts = local_epoch
        candles.append({
            "ts": local_epoch,
            "time": local_dt.strftime("%H:%M"),
            "open": o_val,
            "high": h_val,
            "low": l_val,
            "close": c_val,
            "bb_upper": safe_round(row[bb_u_col], decimals) if bb_u_col in row else None,
            "bb_lower": safe_round(row[bb_l_col], decimals) if bb_l_col in row else None,
            "ema200": safe_round(row["ema200"], decimals) if "ema200" in row else None,
        })

    return JSONResponse({
        "ok": True,
        "symbol": sym,
        "timeframe": tf,
        "finnhub_key": FINNHUB_API_KEY,
        "analysis": analysis,
        "candles": candles
    })

@app.get("/api/scan")
@app.get("/scan")
def api_scan(
    timeframe: str = Query(default="5M"),
    strategy: str = Query(default="0"),
    mode: str = Query(default="manual")
):
    tf = normalize_timeframe(timeframe)
    m = str(mode).strip().lower()

    if m == "auto":
        active, _ = check_autopilot_state()
        if not active:
            return JSONResponse({
                "ok": False,
                "auto_stopped": True,
                "error": "توقف الرادار التلقائي بعد انتهاء مدة الـ 6 ساعات أو تم إيقافه يدوياً."
            })

    # حفظ رصيد مفاتيح البيانات: عدم استهلاك أي طلبات خارج ساعات التداول (10:00 ص – 10:00 م غزة)
    hours_ok, _, hours_reason = check_trading_hours()
    if not hours_ok:
        return JSONResponse({
            "ok": True,
            "mode": m,
            "outside_hours": True,
            "scanned": 0,
            "total": len(PAIRS_19),
            "confirmed": [],
            "note": hours_reason
        })

    target_pairs = PAIRS_19
    confirmed = []
    scanned_count = 0
    errors_list = []

    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = {executor.submit(scan_single_pair, sym, tf, strategy): sym for sym in target_pairs}
        for future in as_completed(futures):
            try:
                sym, res, ok_flag = future.result()
            except Exception as exc:
                errors_list.append(str(exc))
                continue
            if ok_flag:
                scanned_count += 1
            else:
                errors_list.append(f"{sym}: {res.get('reason', 'تعذر الجلب')}")

            if ok_flag and res["signal"] in ("CALL", "PUT"):
                confirmed.append({
                    "symbol": sym,
                    "signal": res["signal"],
                    "confidence": res["confidence"],
                    "reason": res["reason"],
                    "price": res["live_price"],
                    "strategy_id": res.get("signal_strategy_id", ""),
                    "strategy_name": res.get("signal_strategy_name", ""),
                    "expiry": res.get("signal_expiry", "")
                })

    confirmed.sort(key=lambda x: (-int(x.get("confidence", 0)), x.get("symbol", "")))

    note_msg = ""
    if scanned_count == 0 and errors_list:
        note_msg = errors_list[0]
    elif scanned_count < len(target_pairs) and errors_list:
        note_msg = f"تم تخطي {len(target_pairs) - scanned_count} زوج مؤقتاً بسبب ضغط مفاتيح البيانات — انتظر 45 ثانية لإكمال البقية."

    return JSONResponse({
        "ok": True,
        "mode": m,
        "outside_hours": False,
        "scanned": scanned_count,
        "total": len(target_pairs),
        "confirmed": confirmed,
        "note": note_msg
    })

# ==========================================================================
# Quotex signal bot (added) - signals only, never places trades.
# Runs the analysis loop in a background thread and serves the page panel.
# If anything here fails, the Sniper app keeps working exactly as before:
# the route still answers with a disabled state.
# ==========================================================================
from fastapi import Request  # used by the ingest route below

try:
    import quotex_signals as _quotex_signals

    @app.get("/api/quotex/signals")
    @app.get("/quotex/signals")
    def quotex_signals_state():
        return JSONResponse(_quotex_signals.get_state())

    @app.api_route("/api/quotex/scan", methods=["GET", "POST"])
    @app.api_route("/quotex/scan", methods=["GET", "POST"])
    def quotex_signals_scan():
        started = _quotex_signals.get_bot().force_cycle()
        return JSONResponse({"ok": True, "queued": bool(started)})

    # Accepts signals from the PC runner. Disabled unless QUOTEX_INGEST_TOKEN
    # is set in the environment, and it needs the matching header.
    _QUOTEX_INGEST_TOKEN = os.environ.get("QUOTEX_INGEST_TOKEN", "").strip()

    @app.post("/api/quotex/ingest")
    @app.post("/quotex/ingest")
    async def quotex_signals_ingest(request: Request):
        token = request.headers.get("x-quotex-token", "")
        if not _QUOTEX_INGEST_TOKEN or token != _QUOTEX_INGEST_TOKEN:
            return JSONResponse({"ok": False, "error": "unauthorized"}, status_code=403)
        try:
            payload = await request.json()
        except Exception:
            return JSONResponse({"ok": False, "error": "bad json"}, status_code=400)
        items = payload.get("signals") if isinstance(payload, dict) else payload
        if isinstance(items, dict):
            items = [items]
        if not isinstance(items, list):
            return JSONResponse({"ok": False, "error": "expected signals list"}, status_code=400)
        stored = _quotex_signals.get_bot().ingest_signals(items[:20])
        return JSONResponse({"ok": True, "stored": stored})

    _quotex_loop_started = _quotex_signals.start_background()
    print(f"[quotex] signal loop start requested -> {_quotex_loop_started}")

except Exception as _quotex_exc:  # pragma: no cover
    print(f"[quotex] signal bot unavailable: {_quotex_exc}")

    @app.get("/api/quotex/signals")
    @app.get("/quotex/signals")
    def quotex_signals_unavailable():
        return JSONResponse({
            "ok": True,
            "enabled": False,
            "configured": False,
            "running": False,
            "signals": [],
            "status": {"state": "error",
                       "last_error": f"quotex module error: {_quotex_exc}"},
        })

    @app.api_route("/api/quotex/scan", methods=["GET", "POST"])
    @app.api_route("/quotex/scan", methods=["GET", "POST"])
    def quotex_signals_scan_unavailable():
        return JSONResponse({"ok": False, "queued": False})



# ==========================================
# 9. AI Pair Analyst — الوكيل الذكي
#    تحليل أي زوج عند الطلب: ترند + دعوم/مقاومات + قوة مشترين/بائعين
#    + قرار حتمي (اتجاه / وقت دخول / مدة) أو رفض "لا تداول".
#    القرار من محرك قواعد حتمي فوق نفس المؤشرات والاستراتيجيات أعلاه،
#    والنموذج اللغوي يكتب الشرح العربي فقط ولا يملك تغيير الأرقام.
# ==========================================
AI_PAIRS_11 = [
    "EUR/USD", "GBP/USD", "USD/JPY", "USD/CHF", "AUD/USD", "USD/CAD",
    "NZD/USD", "EUR/GBP", "EUR/JPY", "GBP/JPY", "AUD/JPY",
]

AI_CACHE_TTL = float(os.environ.get("AI_CACHE_TTL", "15"))
AI_LLM_TIMEOUT = float(os.environ.get("AI_LLM_TIMEOUT", "22"))
AI_ENTRY_LEAD_SECONDS = 12
AI_CACHE = {}
AI_CACHE_LOCK = threading.Lock()
AI_LLM_LAST = {"model": None, "at": 0.0, "error": None}

GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
GROQ_API_KEY = os.environ.get("GROQ_API_KEY", "").strip()

_env_gemini_models = [m.strip() for m in os.environ.get("GEMINI_MODEL", "").split(",") if m.strip()]
_env_groq_models = [m.strip() for m in os.environ.get("GROQ_MODEL", "").split(",") if m.strip()]
GEMINI_MODEL_CANDIDATES = _env_gemini_models or [
    "gemini-flash-latest", "gemini-2.5-flash", "gemini-3-flash-preview", "gemini-2.5-flash-lite",
]
GROQ_MODEL_CANDIDATES = _env_groq_models or [
    "openai/gpt-oss-120b", "openai/gpt-oss-20b", "qwen/qwen3.8-27b",
]

AI_DIRECTION_LABELS = {"CALL": "صعود (CALL)", "PUT": "هبوط (PUT)", "NONE": "لا تداول"}


def ai_pip_size(sym):
    return 0.01 if str(sym).upper().endswith("JPY") else 0.0001


def _ai_round(val, digits):
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(f):
        return None
    return round(f, digits)


def _ai_int(val, default=0):
    try:
        f = float(val)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(f):
        return default
    return int(round(f))


def _ai_trend(fast_now, slow_now, slow_prev, close_now, slow_span):
    """اتجاه مبسّط من تقاطع المتوسطين + ميل المتوسط البطيء + موقع السعر."""
    if not all(isinstance(v, (int, float)) and math.isfinite(v) for v in (fast_now, slow_now, slow_prev)):
        return "flat"
    slope = slow_now - slow_prev
    if fast_now > slow_now and slope >= 0:
        return "up"
    if fast_now < slow_now and slope <= 0:
        return "down"
    if fast_now > slow_now:
        return "up" if close_now > slow_now else "flat"
    if fast_now < slow_now:
        return "down" if close_now < slow_now else "flat"
    return "flat"


AI_TREND_LABELS = {"up": "صاعد", "down": "هابط", "flat": "عرضي"}


def _ai_resample_5m(closed1):
    """يبني شموع 5 دقائق من شموع الدقيقة — يوفّر نصف استهلاك البيانات في الفحص السريع."""
    if closed1 is None or len(closed1) < 20:
        return None
    df = closed1.copy()
    df["bucket"] = (df["open_ts"].astype("int64") // 300) * 300
    grouped = df.groupby("bucket", sort=True)
    out = grouped.agg(
        open=("open", "first"),
        high=("high", "max"),
        low=("low", "min"),
        close=("close", "last"),
    ).reset_index().rename(columns={"bucket": "open_ts"})
    out["open_dt_utc"] = pd.to_datetime(out["open_ts"], unit="s", utc=True)
    return out[["open", "high", "low", "close", "open_dt_utc", "open_ts"]]


def build_ai_facts(sym, light=False):
    """يجمع كل الأرقام التي يبنى عليها القرار. يعيد (facts, err).
    light=True يجلب شموع الدقيقة فقط ويبني منها فريم الخمس دقائق (نصف التكلفة)."""
    df1, err1, _ = fetch_candles(sym, "1M", outputsize=260, allow_stale=False)
    if err1 or df1 is None:
        return None, err1 or "تعذر جلب شموع الدقيقة."

    closed1, live_price = filter_closed_candles(df1, "1M")

    if light:
        closed5 = _ai_resample_5m(closed1)
        if closed5 is None or len(closed5) < 30:
            return None, "بيانات الخمس دقائق غير كافية."
    else:
        df5, err5, _ = fetch_candles(sym, "5M", outputsize=260, allow_stale=False)
        if err5 or df5 is None:
            return None, err5 or "تعذر جلب شموع الخمس دقائق."
        closed5, _ = filter_closed_candles(df5, "5M")
    min_5m = 30 if light else 60
    if len(closed1) < 60 or len(closed5) < min_5m:
        return None, "بيانات الشموع غير كافية للتحليل الآن."

    ind1 = calculate_indicators(closed1)
    ind5 = calculate_indicators(closed5)

    decimals = get_price_decimals(sym)
    pip = ai_pip_size(sym)
    price = safe_float(live_price, 0.0)
    if price <= 0:
        price = safe_float(ind1["close"].iloc[-1], 0.0)

    last1 = ind1.iloc[-1]
    prev1 = ind1.iloc[-2]
    last5 = ind5.iloc[-1]
    prev5 = ind5.iloc[-2]

    closes1 = ind1["close"].astype(float)
    closes5 = ind5["close"].astype(float)

    sma5_1 = closes1.rolling(5, min_periods=5).mean()
    sma20_1 = closes1.rolling(20, min_periods=20).mean()
    sma5_5 = closes5.rolling(5, min_periods=5).mean()
    sma20_5 = closes5.rolling(20, min_periods=20).mean()

    # تقاطع خلال آخر 3 شموع
    cross_up = cross_dn = False
    for k in range(1, 4):
        try:
            f_now, s_now = sma5_1.iloc[-k], sma20_1.iloc[-k]
            f_prev, s_prev = sma5_1.iloc[-k - 1], sma20_1.iloc[-k - 1]
        except IndexError:
            break
        if any(pd.isna(v) for v in (f_now, s_now, f_prev, s_prev)):
            continue
        if f_prev <= s_prev and f_now > s_now:
            cross_up = True
        if f_prev >= s_prev and f_now < s_now:
            cross_dn = True

    trend_1m = _ai_trend(float(sma5_1.iloc[-1]), float(sma20_1.iloc[-1]), float(sma20_1.iloc[-6]),
                         price, float(sma20_1.iloc[-1]))
    trend_5m = _ai_trend(float(sma5_5.iloc[-1]), float(sma20_5.iloc[-1]), float(sma20_5.iloc[-6]),
                         price, float(sma20_5.iloc[-1]))

    atr1 = safe_float(last1.get("atr"), 0.0)
    atr5 = safe_float(last5.get("atr"), 0.0)
    atr_pips = atr1 / pip if pip else 0.0
    atr_pips_5 = atr5 / pip if pip else 0.0

    # قوة المشترين/البائعين على آخر 30 شمعة دقيقة
    tail = ind1.tail(30)
    t_open = tail["open"].astype(float)
    t_close = tail["close"].astype(float)
    t_high = tail["high"].astype(float)
    t_low = tail["low"].astype(float)
    up_body = float((t_close - t_open).clip(lower=0.0).sum())
    dn_body = float((t_open - t_close).clip(lower=0.0).sum())
    body_total = up_body + dn_body
    buyers_pct = (100.0 * up_body / body_total) if body_total > 0 else 50.0
    up_count = int((t_close > t_open).sum())
    dn_count = int((t_close < t_open).sum())
    t_range = (t_high - t_low).replace(0.0, np.nan)
    close_pos = float(((t_close - t_low) / t_range).mean())
    if not math.isfinite(close_pos):
        close_pos = 0.5

    # كفاءة الحركة (Kaufman efficiency ratio) وانعكاسات آخر 20 شمعة
    seg = closes1.tail(21).to_numpy(dtype=float)
    net_move = abs(seg[-1] - seg[0]) if len(seg) > 1 else 0.0
    path = float(np.abs(np.diff(seg)).sum()) if len(seg) > 1 else 0.0
    efficiency = (net_move / path) if path > 0 else 0.0
    seg_dirs = np.sign(np.diff(seg)) if len(seg) > 1 else np.array([])
    flips = int((np.diff(seg_dirs) != 0).sum()) if len(seg_dirs) > 1 else 0

    # اختراق الشمعة السابقة
    last_high = safe_float(prev1.get("high"), 0.0)
    last_low = safe_float(prev1.get("low"), 0.0)
    last_close = safe_float(last1.get("close"), price)
    breakout_up = last_close > last_high
    breakout_dn = last_close < last_low
    candle_range = max(safe_float(last1.get("high"), 0.0) - safe_float(last1.get("low"), 0.0), 1e-9)
    momentum = abs(safe_float(last1.get("close"), 0.0) - safe_float(last1.get("open"), 0.0)) / candle_range

    # دعوم ومقاومات من محرك المنصة نفسه على 5 دقائق
    try:
        resistances, supports, fib = detect_sr_and_fib(ind5, sym, "4", "5M")
    except Exception:
        resistances, supports, fib = [], [], {}
    res_above = [r for r in resistances if safe_float(r.get("price"), 0.0) > price]
    sup_below = [s for s in supports if safe_float(s.get("price"), 0.0) < price]
    nearest_res = min(res_above, key=lambda r: safe_float(r.get("price"), 0.0)) if res_above else None
    nearest_sup = max(sup_below, key=lambda s: safe_float(s.get("price"), 0.0)) if sup_below else None
    room_up_pips = ((safe_float(nearest_res.get("price"), price) - price) / pip) if nearest_res else None
    room_dn_pips = ((price - safe_float(nearest_sup.get("price"), price)) / pip) if nearest_sup else None

    last_open_ts = safe_float(last1.get("open_ts"), 0.0)
    candle_age = int(max(0.0, time.time() - (last_open_ts + 60.0))) if last_open_ts else 9999

    # آخر 3 شموع مغلقة (شكل الشموع)
    last3 = []
    for _, row in ind1.tail(3).iterrows():
        last3.append({
            "o": _ai_round(row.get("open"), decimals),
            "h": _ai_round(row.get("high"), decimals),
            "l": _ai_round(row.get("low"), decimals),
            "c": _ai_round(row.get("close"), decimals),
        })

    # --- مطابقة منطق بوت علي (bot.py) حرفياً على فريم 5 دقائق ---
    c5 = [float(x) for x in closes5.tolist()]
    bot_dir = None
    bot_score = 0.0
    if len(c5) >= 25:
        sf = sum(c5[-5:]) / 5
        ss = sum(c5[-20:]) / 20
        pf = sum(c5[-6:-1]) / 5
        ps = sum(c5[-21:-1]) / 20
        last5_row = closed5.iloc[-1]
        prev5_row = closed5.iloc[-2]
        l5c = safe_float(last5_row.get("close"), 0.0)
        l5o = safe_float(last5_row.get("open"), 0.0)
        l5h = safe_float(last5_row.get("high"), 0.0)
        l5l = safe_float(last5_row.get("low"), 0.0)
        p5h = safe_float(prev5_row.get("high"), 0.0)
        p5l = safe_float(prev5_row.get("low"), 0.0)
        rng5 = max(l5h - l5l, 1e-9)
        mom5 = abs(l5c - l5o) / rng5
        bonus5 = min(30.0, mom5 * 35.0)
        if pf <= ps and sf > ss and l5c > p5h:
            bot_dir = "CALL"
        elif pf >= ps and sf < ss and l5c < p5l:
            bot_dir = "PUT"
        if bot_dir:
            bot_score = 65.0 + bonus5

    bot = {
        "direction": bot_dir,
        "score": _ai_round(bot_score, 1),
        "min_score": 65.0,
        "sma5": _ai_round(sf if len(c5) >= 25 else None, decimals),
        "sma20": _ai_round(ss if len(c5) >= 25 else None, decimals),
        "prev_high": _ai_round(p5h if len(c5) >= 25 else None, decimals),
        "prev_low": _ai_round(p5l if len(c5) >= 25 else None, decimals),
        "last_close": _ai_round(l5c if len(c5) >= 25 else None, decimals),
        "momentum": _ai_round(mom5 if len(c5) >= 25 else None, 3),
        "candle_age_5m": int(max(0.0, time.time() - (safe_float(closed5.iloc[-1].get("open_ts"), 0.0) + 300.0))),
        "expiry_seconds": 300,
        "interval_seconds": 300,
    }

    hours_ok, gaza_time_str, hours_reason = check_trading_hours()

    chart = []
    for _, row in ind1.tail(60).iterrows():
        chart.append({
            "t": int(safe_float(row.get("open_ts"), 0.0)),
            "o": _ai_round(row.get("open"), decimals),
            "h": _ai_round(row.get("high"), decimals),
            "l": _ai_round(row.get("low"), decimals),
            "c": _ai_round(row.get("close"), decimals),
        })

    facts = {
        "symbol": sym,
        "price": _ai_round(price, decimals),
        "decimals": decimals,
        "pip": pip,
        "atr_pips": _ai_round(atr_pips, 2),
        "atr_pips_5m": _ai_round(atr_pips_5, 2),
        "efficiency": _ai_round(efficiency, 3),
        "flips": flips,
        "buyers_pct": _ai_round(buyers_pct, 1),
        "sellers_pct": _ai_round(100.0 - buyers_pct, 1),
        "up_candles": up_count,
        "down_candles": dn_count,
        "close_position": _ai_round(close_pos, 3),
        "momentum": _ai_round(momentum, 3),
        "breakout_up": bool(breakout_up),
        "breakout_dn": bool(breakout_dn),
        "live_breakout_up": bool(price > last_high),
        "live_breakout_dn": bool(price < last_low),
        "strong_candle_up": bool(momentum >= 0.55 and safe_float(last1.get("close"), 0.0) > safe_float(last1.get("open"), 0.0)
                                 and safe_float(last1.get("close"), 0.0) > safe_float(sma5_1.iloc[-1], 0.0)),
        "strong_candle_dn": bool(momentum >= 0.55 and safe_float(last1.get("close"), 0.0) < safe_float(last1.get("open"), 0.0)
                                 and safe_float(last1.get("close"), 0.0) < safe_float(sma5_1.iloc[-1], 0.0)),
        "cross_up": bool(cross_up),
        "cross_dn": bool(cross_dn),
        "trend_1m": trend_1m,
        "trend_5m": trend_5m,
        "trend_1m_label": AI_TREND_LABELS.get(trend_1m, "عرضي"),
        "trend_5m_label": AI_TREND_LABELS.get(trend_5m, "عرضي"),
        "rsi_1m": _ai_round(last1.get("rsi"), 1),
        "rsi_5m": _ai_round(last5.get("rsi"), 1),
        "adx_1m": _ai_round(last1.get("adx"), 1),
        "adx_5m": _ai_round(last5.get("adx"), 1),
        "bb_upper": _ai_round(last1.get("bb_upper"), decimals),
        "bb_mid": _ai_round(last1.get("bb_mid"), decimals),
        "bb_lower": _ai_round(last1.get("bb_lower"), decimals),
        "zscore": _ai_round(last1.get("zscore20"), 2),
        "stoch_k": _ai_round(last1.get("stoch_k"), 1),
        "ema200_1m": _ai_round(last1.get("ema200"), decimals),
        "sma5_1m": _ai_round(sma5_1.iloc[-1], decimals),
        "sma20_1m": _ai_round(sma20_1.iloc[-1], decimals),
        "sma5_5m": _ai_round(sma5_5.iloc[-1], decimals),
        "sma20_5m": _ai_round(sma20_5.iloc[-1], decimals),
        "nearest_resistance": _ai_round(nearest_res.get("price"), decimals) if nearest_res else None,
        "nearest_support": _ai_round(nearest_sup.get("price"), decimals) if nearest_sup else None,
        "room_up_pips": _ai_round(room_up_pips, 1),
        "room_dn_pips": _ai_round(room_dn_pips, 1),
        "resistance_touches": int(nearest_res.get("touches", 0)) if nearest_res else 0,
        "support_touches": int(nearest_sup.get("touches", 0)) if nearest_sup else 0,
        "last_candles": last3,
        "candle_age_sec": candle_age,
        "trading_hours_active": bool(hours_ok),
        "gaza_time": gaza_time_str,
        "hours_reason": hours_reason,
        "chart": chart,
        "bot": bot,
    }
    return facts, None


def ai_decide(facts):
    """محرك القرار = منطق bot.py حرفياً على فريم 5 دقائق:
    تقاطع SMA5/SMA20 + كسر أعلى/أدنى الشمعة السابقة، ودرجة = 65 + مكافأة الزخم، والحد الأدنى 65.
    وقت الدخول = بداية شمعة الخمس دقائق القادمة، والمدة = 5 دقائق (EXPIRY_SECONDS في البوت)."""
    checks = []

    def add(name, ok, value, note="", blocking=True):
        checks.append({"name": name, "ok": bool(ok), "value": value, "note": note, "blocking": bool(blocking)})
        return bool(ok)

    bot = facts.get("bot") or {}
    bot_dir = bot.get("direction")
    bot_score = safe_float(bot.get("score"), 0.0)
    age5 = int(bot.get("candle_age_5m") or 0)
    min_score = safe_float(bot.get("min_score"), 65.0)

    fresh = add("البيانات حديثة (أقل من 11 دقيقة)", age5 <= 660, f"عمر آخر شمعة 5 دقائق {age5} ثانية",
                "بيانات الشموع متأخرة — البوت نفسه يرفض الإشارة على شمعة قديمة.")
    trigger = add("تقاطع المتوسطين + كسر الشمعة السابقة",
                  bot_dir in ("CALL", "PUT"),
                  (f"SMA5 {bot.get('sma5')} / SMA20 {bot.get('sma20')} · كسر "
                   + ("أعلى " if bot_dir == "CALL" else "أسفل ") + str(bot.get("prev_high") if bot_dir == "CALL" else bot.get("prev_low")))
                  if bot_dir else f"SMA5 {bot.get('sma5')} / SMA20 {bot.get('sma20')} · لا كسر",
                  "شرط البوت لم يتحقق: لازم تقاطع المتوسطين مع إغلاق الشمعة فوق/تحت الشمعة السابقة.")
    score_ok = add("درجة الإشارة ≥ 65", bot_score >= min_score, f"الدرجة {bot_score:.0f}",
                   "الدرجة أقل من حد البوت (65) — إشارة ضعيفة لا تُتداول.")

    # فلاتر إضافية للعرض فقط — لا تمنع الدخول، لأن البوت لا يستخدمها
    efficiency = safe_float(facts.get("efficiency"), 0.0)
    adx5 = safe_float(facts.get("adx_5m"), 0.0)
    buyers = safe_float(facts.get("buyers_pct"), 50.0)
    rsi1 = safe_float(facts.get("rsi_1m"), 50.0)
    room_up = facts.get("room_up_pips")
    room_dn = facts.get("room_dn_pips")
    add("معلومة: تماسك الحركة", (efficiency >= 0.28) or (adx5 >= 20.0),
        f"كفاءة {efficiency * 100:.0f}% · ADX {adx5:.0f}", "", blocking=False)
    add("معلومة: قوة الشموع (30 دقيقة)", True, f"مشترون {buyers:.0f}% · بائعون {100 - buyers:.0f}%", "", blocking=False)
    add("معلومة: RSI الدقيقة", True, f"RSI {rsi1:.0f}", "", blocking=False)
    add("معلومة: المسافة للدعم/المقاومة", True,
        f"أعلى {safe_float(room_up, 0):.1f} · أسفل {safe_float(room_dn, 0):.1f} نقطة", "", blocking=False)

    tradeable = fresh and trigger and score_ok
    if not tradeable:
        failed = [c for c in checks if c["blocking"] and not c["ok"]]
        reason = failed[0]["note"] if failed else "شروط البوت غير مكتملة."
        return {
            "action": "NONE", "tradeable": False, "score": _ai_int(bot_score, 0), "strength": "—",
            "refusal": reason, "failed_checks": [c["name"] for c in failed],
            "entry_ts": None, "duration_minutes": None, "expires_ts": None, "checks": checks,
        }

    now = time.time()
    entry_ts = (int(now) // 300 + 1) * 300
    if entry_ts - now < AI_ENTRY_LEAD_SECONDS:
        entry_ts += 300
    duration = 5  # نفس EXPIRY_SECONDS في البوت

    if bot_score >= 85:
        strength = "قوية جداً"
    elif bot_score >= 76:
        strength = "قوية"
    else:
        strength = "متوسطة"

    return {
        "action": bot_dir, "tradeable": True, "score": _ai_int(bot_score, 0), "strength": strength,
        "refusal": None, "failed_checks": [],
        "entry_ts": int(entry_ts), "duration_minutes": int(duration), "expires_ts": int(entry_ts + duration * 60),
        "checks": checks,
    }


def ai_local_label(ts):
    try:
        return datetime.datetime.fromtimestamp(int(ts), DISPLAY_TZ).strftime("%H:%M")
    except Exception:
        return "--:--"


def ai_rule_narrative(facts, verdict):
    """شرح عربي جاهز يعمل بدون أي نموذج لغوي (شبكة أمان)."""
    sym = facts.get("symbol")
    price = facts.get("price")
    decimals = int(facts.get("decimals") or 5)
    buyers = safe_float(facts.get("buyers_pct"), 50.0)
    rsi1 = safe_float(facts.get("rsi_1m"), 50.0)
    atr_p = safe_float(facts.get("atr_pips"), 0.0)
    sup = facts.get("nearest_support")
    res = facts.get("nearest_resistance")
    room_up = facts.get("room_up_pips")
    room_dn = facts.get("room_dn_pips")

    trend_txt = (
        f"اتجاه الدقيقة {facts.get('trend_1m_label')} واتجاه الخمس دقائق {facts.get('trend_5m_label')}، "
        f"والسعر {price} مع EMA200 عند {facts.get('ema200_1m')}."
    )
    levels_txt = (
        f"أقرب دعم {sup if sup is not None else 'غير محدد'} ({safe_float(room_dn, 0):.1f} نقطة أسفل السعر) "
        f"وأقرب مقاومة {res if res is not None else 'غير محدد'} ({safe_float(room_up, 0):.1f} نقطة أعلى السعر)."
    )
    strength_txt = (
        f"قوة الشموع على آخر 30 دقيقة: مشترون {buyers:.0f}% مقابل بائعين {100 - buyers:.0f}%، "
        f"وشموع صاعدة {facts.get('up_candles')} مقابل هابطة {facts.get('down_candles')}، "
        f"وRSI عند {rsi1:.0f} مع تقلب {atr_p:.1f} نقطة في الدقيقة."
    )

    reasons = []
    if verdict.get("tradeable"):
        reasons.append(f"اتجاه {facts.get('trend_1m_label')} على الدقيقة متوافق مع فريم الخمس دقائق.")
        if facts.get("breakout_up") or facts.get("breakout_dn"):
            reasons.append("الشمعة الأخيرة كسرت حد الشمعة السابقة، وهذا شرط الدخول المعتمد.")
        if facts.get("cross_up") or facts.get("cross_dn"):
            reasons.append("تقاطع المتوسطين القصير والطويل حدث خلال آخر ثلاث شموع.")
        reasons.append(f"كفاءة الحركة {safe_float(facts.get('efficiency'), 0) * 100:.0f}% أي أن الحركة اتجاهية لا عشوائية.")
    else:
        reasons.append(verdict.get("refusal") or "الشروط الفنية غير مكتملة.")
        for name in (verdict.get("failed_checks") or [])[:2]:
            reasons.append(f"عائق: {name}.")

    return {
        "summary": (f"{sym} عند {price}: " + ("القرار " + AI_DIRECTION_LABELS.get(verdict.get("action"), "لا تداول") + "."
                                             if verdict.get("tradeable")
                                             else "لا توجد صفقة الآن.")),
        "trend": trend_txt,
        "levels": levels_txt,
        "strength": strength_txt,
        "reasons": reasons[:5],
        "risk": "الأرقام محسوبة من شموع حقيقية، لكن التحليل الفني لا يضمن الربح — التزم بإدارة رأس المال.",
    }


def _ai_clean_text(value, limit=420):
    if not isinstance(value, str):
        return ""
    text = " ".join(value.split())
    return text[:limit]


def _ai_parse_llm_json(raw):
    if not raw:
        return None
    text = raw.strip()
    if text.startswith("```"):
        text = text.strip("`")
        if text.lower().startswith("json"):
            text = text[4:]
    start = text.find("{")
    end = text.rfind("}")
    if start == -1 or end == -1 or end <= start:
        return None
    try:
        data = json.loads(text[start:end + 1])
    except Exception:
        return None
    if not isinstance(data, dict):
        return None
    out = {
        "summary": _ai_clean_text(data.get("summary")),
        "trend": _ai_clean_text(data.get("trend")),
        "levels": _ai_clean_text(data.get("levels")),
        "strength": _ai_clean_text(data.get("strength")),
        "risk": _ai_clean_text(data.get("risk")),
        "brief": _ai_clean_text(data.get("brief")),
        "reasons": [],
    }
    reasons = data.get("reasons")
    if isinstance(reasons, list):
        for item in reasons[:5]:
            cleaned = _ai_clean_text(item, 200)
            if cleaned:
                out["reasons"].append(cleaned)
    if not any(out[k] for k in ("summary", "trend", "levels", "strength", "risk", "brief")):
        return None
    return out


def _ai_llm_prompt(facts, verdict):
    compact = {
        "الزوج": facts.get("symbol"),
        "السعر الحالي": facts.get("price"),
        "اتجاه فريم الدقيقة": facts.get("trend_1m_label"),
        "اتجاه فريم 5 دقائق": facts.get("trend_5m_label"),
        "EMA200 (دقيقة)": facts.get("ema200_1m"),
        "SMA5/SMA20 (دقيقة)": [facts.get("sma5_1m"), facts.get("sma20_1m")],
        "RSI(14) دقيقة": facts.get("rsi_1m"),
        "RSI(14) 5 دقائق": facts.get("rsi_5m"),
        "ADX 5 دقائق": facts.get("adx_5m"),
        "ATR(14) بالدقيقة بالنقاط": facts.get("atr_pips"),
        "كفاءة الحركة": facts.get("efficiency"),
        "انعكاسات آخر 20 شمعة": facts.get("flips"),
        "قوة المشترين %": facts.get("buyers_pct"),
        "قوة البائعين %": facts.get("sellers_pct"),
        "شموع صاعدة/هابطة آخر 30 دقيقة": [facts.get("up_candles"), facts.get("down_candles")],
        "أقرب دعم": facts.get("nearest_support"),
        "أقرب مقاومة": facts.get("nearest_resistance"),
        "مسافة الدعم بالنقاط": facts.get("room_dn_pips"),
        "مسافة المقاومة بالنقاط": facts.get("room_up_pips"),
        "اختراق": ("كسر لأعلى" if facts.get("breakout_up") else ("كسر لأسفل" if facts.get("breakout_dn") else "لا يوجد")),
        "تقاطع المتوسطين": ("صاعد" if facts.get("cross_up") else ("هابط" if facts.get("cross_dn") else "لا يوجد")),
        "آخر 3 شموع": facts.get("last_candles"),
    }
    decision = {
        "القرار": AI_DIRECTION_LABELS.get(verdict.get("action"), "لا تداول"),
        "قوة الإشارة": verdict.get("strength"),
        "درجة الثقة": verdict.get("score"),
        "وقت الدخول بتوقيت غزة": ai_local_label(verdict["entry_ts"]) if verdict.get("entry_ts") else None,
        "مدة الصفقة بالدقائق": verdict.get("duration_minutes"),
        "سبب الرفض": verdict.get("refusal"),
    }
    system = (
        "أنت محلل فني محترف داخل منصة تداول. تكتب بالعربية الفصحى المبسطة، بأسلوب واثق ومباشر "
        "مثل محلل بشري يشرح للمتداول. مهمتك شرح أرقام جاهزة، لا اختراعها ولا تغييرها."
    )
    user = (
        "قراءة محرك التحليل لزوج " + str(facts.get("symbol")) + ":\n"
        + json.dumps(compact, ensure_ascii=False)
        + "\n\nقرار المحرك (محسوم ولا تغيّره):\n"
        + json.dumps(decision, ensure_ascii=False)
        + "\n\nاكتب التحليل بالعربية. القيود الصارمة:"
        "\n- استخدم فقط الأرقام المذكورة أعلاه. لا تذكر أي رقم غير موجود."
        "\n- لا تغيّر الاتجاه ولا وقت الدخول ولا المدة، فهي محسومة من المحرك."
        "\n- لا تعد بأرباح ولا تضمن نتائج، واذكر المخاطرة بجملة واحدة."
        "\n- خاطب المتداول مباشرة بصيغة المخاطب."
        "\nأعد JSON فقط بهذا الشكل:"
        '{"summary": "...", "trend": "...", "levels": "...", "strength": "...", '
        '"reasons": ["...", "...", "..."], "risk": "..."}'
        "\nكل حقل جملة أو جملتان قصيرتان، وreasons من 3 إلى 4 نقاط."
    )
    return system, user


def _ai_call_gemini(system, user):
    if not GEMINI_API_KEY:
        return None, "gemini_key_missing"
    last_err = "gemini_failed"
    for model in GEMINI_MODEL_CANDIDATES:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
        body = {
            "systemInstruction": {"parts": [{"text": system}]},
            "contents": [{"role": "user", "parts": [{"text": user}]}],
            "generationConfig": {
                "temperature": 0.35,
                "maxOutputTokens": 1200,
                "responseMimeType": "application/json",
            },
        }
        try:
            resp = get_http_session().post(
                url,
                headers={"x-goog-api-key": GEMINI_API_KEY, "Content-Type": "application/json"},
                json=body,
                timeout=min(AI_LLM_TIMEOUT, 12.0),
            )
            if resp.status_code != 200:
                last_err = f"gemini_http_{resp.status_code}"
                continue
            data = resp.json()
            candidates = data.get("candidates") or []
            if not candidates:
                last_err = "gemini_empty"
                continue
            parts = ((candidates[0].get("content") or {}).get("parts") or [])
            raw = "".join(p.get("text", "") for p in parts if isinstance(p, dict))
            parsed = _ai_parse_llm_json(raw)
            if parsed:
                return parsed, f"gemini:{model}"
            last_err = "gemini_bad_json"
        except Exception as exc:
            last_err = f"gemini_exc:{type(exc).__name__}"
    return None, last_err


def _ai_call_groq(system, user):
    if not GROQ_API_KEY:
        return None, "groq_key_missing"
    last_err = "groq_failed"
    for model in GROQ_MODEL_CANDIDATES:
        body = {
            "model": model,
            "temperature": 0.35,
            "max_tokens": 1200,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
        }
        try:
            resp = get_http_session().post(
                "https://api.groq.com/openai/v1/chat/completions",
                headers={"Authorization": f"Bearer {GROQ_API_KEY}", "Content-Type": "application/json"},
                json=body,
                timeout=AI_LLM_TIMEOUT,
            )
            if resp.status_code != 200:
                last_err = f"groq_http_{resp.status_code}"
                continue
            data = resp.json()
            choices = data.get("choices") or []
            if not choices:
                last_err = "groq_empty"
                continue
            raw = ((choices[0].get("message") or {}).get("content")) or ""
            parsed = _ai_parse_llm_json(raw)
            if parsed:
                return parsed, f"groq:{model}"
            last_err = "groq_bad_json"
        except Exception as exc:
            last_err = f"groq_exc:{type(exc).__name__}"
    return None, last_err


def ai_llm_narrative(facts, verdict):
    """Groq أولاً (سريع جداً)، وGemini كخط احتياطي. عند فشل الاثنين يعيد None."""
    system, user = _ai_llm_prompt(facts, verdict)
    errors = []
    rule = ai_rule_narrative(facts, verdict)

    def _merge(parsed):
        for key in ("summary", "trend", "levels", "strength", "risk"):
            if not parsed.get(key):
                parsed[key] = rule.get(key, "")
        if not parsed.get("reasons"):
            parsed["reasons"] = rule.get("reasons", [])
        return parsed

    parsed, meta = _ai_call_groq(system, user)
    if parsed:
        AI_LLM_LAST.update({"model": meta, "at": time.time(), "error": None})
        return _merge(parsed), meta, errors
    errors.append(str(meta))
    parsed, meta = _ai_call_gemini(system, user)
    if parsed:
        AI_LLM_LAST.update({"model": meta, "at": time.time(), "error": None})
        return _merge(parsed), meta, errors
    errors.append(str(meta))
    AI_LLM_LAST.update({"model": None, "at": time.time(), "error": ",".join(errors)})
    return None, None, errors


@app.get("/api/ai/analyze")
@app.get("/ai/analyze")
def api_ai_analyze(
    symbol: str = Query(default="EUR/USD"),
    force: int = Query(default=0),
):
    raw = str(symbol or "").strip().upper().replace("-", "/").replace("_", "/")
    if "OTC" in raw:
        return JSONResponse({
            "ok": False,
            "error": "أزواج OTC غير مدعومة في هذا القسم — المتاح الآن الأزواج الحقيقية فقط.",
            "code": "otc_unsupported",
        })
    sym = normalize_symbol(raw)
    if sym not in AI_PAIRS_11:
        return JSONResponse({
            "ok": False,
            "error": "هذا الزوج غير مشمول. الأزواج المتاحة: " + " · ".join(AI_PAIRS_11),
            "code": "unsupported_symbol",
            "pairs": AI_PAIRS_11,
        })

    cache_key = sym
    now = time.time()
    if not force:
        with AI_CACHE_LOCK:
            hit = AI_CACHE.get(cache_key)
        if hit and (now - hit["at"]) < AI_CACHE_TTL:
            payload = dict(hit["payload"])
            payload["cached"] = True
            return JSONResponse(payload)

    facts, err = build_ai_facts(sym)
    if err or not facts:
        return JSONResponse({"ok": False, "error": err or "تعذر التحليل الآن.", "symbol": sym, "code": "data_error"})

    verdict = ai_decide(facts)

    entry_local = ai_local_label(verdict["entry_ts"]) if verdict.get("entry_ts") else None
    expires_local = ai_local_label(verdict["expires_ts"]) if verdict.get("expires_ts") else None

    ai_text, model_used, llm_errors = ai_llm_narrative(facts, verdict)
    fallback_used = False
    if not ai_text:
        ai_text = ai_rule_narrative(facts, verdict)
        fallback_used = True

    notes = []
    if not facts.get("trading_hours_active"):
        notes.append("خارج ساعات البوت المعتمدة (10:00 – 22:00 بتوقيت غزة). التحليل يعمل، لكن البوت لا ينشر إشارات في هذه الساعات.")
    if verdict.get("tradeable"):
        notes.append("وقت الدخول هو بداية شمعة الخمس دقائق القادمة (نفس منطق البوت)، وليست إشارة دخول فوري.")
    notes.append("التحليل الفني لا يضمن الربح. هذه أداة مساعدة للقرار وليست توصية استثمارية.")

    payload = {
        "ok": True,
        "symbol": sym,
        "generated_at": datetime.datetime.now(DISPLAY_TZ).isoformat(timespec="seconds"),
        "generated_ts": int(now),
        "price": facts.get("price"),
        "decimals": facts.get("decimals"),
        "verdict": {
            "action": verdict.get("action"),
            "label": AI_DIRECTION_LABELS.get(verdict.get("action"), "لا تداول"),
            "tradeable": bool(verdict.get("tradeable")),
            "score": verdict.get("score"),
            "strength": verdict.get("strength"),
            "entry_ts": verdict.get("entry_ts"),
            "entry_local": entry_local,
            "duration_minutes": verdict.get("duration_minutes"),
            "expires_ts": verdict.get("expires_ts"),
            "expires_local": expires_local,
            "refusal": verdict.get("refusal"),
        },
        "checks": verdict.get("checks") or [],
        "chart": facts.get("chart") or [],
        "facts": facts,
        "ai": {
            "summary": ai_text.get("summary", ""),
            "trend": ai_text.get("trend", ""),
            "levels": ai_text.get("levels", ""),
            "strength": ai_text.get("strength", ""),
            "reasons": ai_text.get("reasons", []),
            "risk": ai_text.get("risk", ""),
            "model": model_used,
            "fallback": fallback_used,
            "errors": llm_errors if fallback_used else [],
        },
        "notes": notes,
        "cached": False,
    }

    with AI_CACHE_LOCK:
        AI_CACHE[cache_key] = {"at": now, "payload": payload}
        if len(AI_CACHE) > 40:
            for stale_key in list(AI_CACHE.keys())[:-20]:
                AI_CACHE.pop(stale_key, None)

    return JSONResponse(payload)

@app.get("/api/ai/outcome")
def api_ai_outcome(
    symbol: str = Query(...),
    entry_ts: int = Query(...),
    expires_ts: int = Query(...),
    direction: str = Query(default=""),
):
    """نتيجة صفقة منتهية: سعر الدخول = افتتاح شمعة الدقيقة عند وقت الدخول،
    وسعر الإغلاق = إغلاق الشمعة المنتهية عند وقت الانتهاء."""
    sym = normalize_symbol(str(symbol or "").strip().upper().replace("-", "/"))
    if sym not in AI_PAIRS_11:
        return JSONResponse({"ok": False, "error": "زوج غير مدعوم", "code": "unsupported_symbol"})
    d = str(direction or "").strip().upper()
    if d not in ("CALL", "PUT"):
        return JSONResponse({"ok": False, "error": "اتجاه غير معروف", "code": "bad_direction"})
    try:
        entry_ts = int(entry_ts)
        expires_ts = int(expires_ts)
    except Exception:
        return JSONResponse({"ok": False, "error": "وقت غير صالح", "code": "bad_time"})

    now = time.time()
    if now < expires_ts + 3:
        return JSONResponse({"ok": True, "status": "pending", "symbol": sym,
                             "seconds_left": int(max(0, expires_ts - now))})

    df, err, _ = fetch_candles(sym, "1M", outputsize=260, allow_stale=True)
    if err or df is None:
        return JSONResponse({"ok": False, "error": err or "تعذر جلب البيانات", "code": "data_error"})

    ts_col = df["open_ts"].astype("int64")

    def _row_at(ts):
        rows = df[ts_col == int(ts)]
        return rows.iloc[0] if len(rows) else None

    entry_row = _row_at(entry_ts)
    close_row = _row_at(expires_ts - 60)
    if close_row is None:
        oldest = int(ts_col.min()) if len(ts_col) else 0
        if entry_ts < oldest:
            return JSONResponse({"ok": True, "status": "unavailable", "symbol": sym,
                                 "note": "الصفقة أقدم من نافذة البيانات المتاحة."})
        return JSONResponse({"ok": True, "status": "pending", "symbol": sym,
                             "seconds_left": 0, "note": "لم تُغلق شمعة الانتهاء بعد."})

    decimals = get_price_decimals(sym)
    entry_price = safe_float(entry_row.get("open"), 0.0) if entry_row is not None else safe_float(close_row.get("open"), 0.0)
    close_price = safe_float(close_row.get("close"), 0.0)
    if entry_price <= 0 or close_price <= 0:
        return JSONResponse({"ok": True, "status": "pending", "symbol": sym, "seconds_left": 0})

    diff = close_price - entry_price
    if abs(diff) < 1e-12:
        status = "draw"
    elif d == "CALL":
        status = "win" if diff > 0 else "loss"
    else:
        status = "win" if diff < 0 else "loss"

    pip = ai_pip_size(sym)
    return JSONResponse({
        "ok": True,
        "status": status,
        "symbol": sym,
        "direction": d,
        "entry_ts": entry_ts,
        "expires_ts": expires_ts,
        "entry_price": _ai_round(entry_price, decimals),
        "close_price": _ai_round(close_price, decimals),
        "pips": _ai_round(diff / pip, 2),
        "resolved_at": ai_local_label(expires_ts),
    })


@app.get("/api/ai/pairs")
def api_ai_pairs():
    return JSONResponse({"ok": True, "pairs": AI_PAIRS_11, "count": len(AI_PAIRS_11)})


@app.get("/api/ai/health")
def api_ai_health():
    return JSONResponse({
        "ok": True,
        "pairs": len(AI_PAIRS_11),
        "gemini_configured": bool(GEMINI_API_KEY),
        "groq_configured": bool(GROQ_API_KEY),
        "last_llm": AI_LLM_LAST,
        "cache_ttl": AI_CACHE_TTL,
        "twelve_data_keys": len(TWELVE_DATA_KEYS),
    })



# ==========================================
# 10. Analyzer app page: ready-trade scan + news feed
# ==========================================
AI_SCAN_CACHE = {"at": 0.0, "payload": None}
AI_SCAN_LOCK = threading.Lock()
AI_SCAN_TTL = float(os.environ.get("AI_SCAN_TTL", "90"))

AI_NEWS_CACHE = {"at": 0.0, "payload": None}
AI_NEWS_LOCK = threading.Lock()
AI_NEWS_TTL = float(os.environ.get("AI_NEWS_TTL", "300"))


@app.get("/analyzer")
def analyzer_page():
    path = os.path.join(BASE_DIR, "analyzer.html")
    if not os.path.exists(path):
        return JSONResponse({"ok": False, "error": "analyzer page not deployed"}, status_code=404)
    return FileResponse(path)


def _ai_quick_verdict(sym):
    facts, err = build_ai_facts(sym, light=True)
    if err or not facts:
        return {"symbol": sym, "ok": False, "error": err or "data_error"}
    verdict = ai_decide(facts)
    return {
        "symbol": sym,
        "ok": True,
        "price": facts.get("price"),
        "action": verdict.get("action"),
        "tradeable": bool(verdict.get("tradeable")),
        "score": verdict.get("score"),
        "strength": verdict.get("strength"),
        "entry_ts": verdict.get("entry_ts"),
        "entry_local": ai_local_label(verdict["entry_ts"]) if verdict.get("entry_ts") else None,
        "duration_minutes": verdict.get("duration_minutes"),
        "expires_ts": verdict.get("expires_ts"),
        "expires_local": ai_local_label(verdict["expires_ts"]) if verdict.get("expires_ts") else None,
        "refusal": verdict.get("refusal"),
        "trend_1m": facts.get("trend_1m_label"),
        "trend_5m": facts.get("trend_5m_label"),
        "buyers_pct": facts.get("buyers_pct"),
        "rsi": facts.get("rsi_1m"),
    }


@app.get("/api/ai/scan")
def api_ai_scan(force: int = Query(default=0)):
    """فحص الأزواج الـ11 بوتيرة محسوبة حتى لا نستهلك حصة مزود البيانات دفعة واحدة."""
    now = time.time()
    if not force:
        with AI_SCAN_LOCK:
            cached = AI_SCAN_CACHE.get("payload")
            cached_at = AI_SCAN_CACHE.get("at", 0.0)
        if cached and (now - cached_at) < AI_SCAN_TTL:
            payload = dict(cached)
            payload["cached"] = True
            return JSONResponse(payload)

    results = []
    errors = {}
    pace = float(os.environ.get("AI_SCAN_PACE", "0.9"))
    deadline = now + float(os.environ.get("AI_SCAN_BUDGET", "55"))

    def _run_pair(sym):
        try:
            return _ai_quick_verdict(sym)
        except Exception as exc:
            return {"symbol": sym, "ok": False, "error": f"{type(exc).__name__}"}

    def _collect(item):
        if item.get("ok"):
            results.append(item)
        else:
            errors[item.get("symbol")] = item.get("error") or "failed"

    with ThreadPoolExecutor(max_workers=2) as pool:
        pending = []
        for idx, sym in enumerate(AI_PAIRS_11):
            if idx and pace > 0:
                time.sleep(pace)
            pending.append(pool.submit(_run_pair, sym))
        for fut in as_completed(pending):
            try:
                _collect(fut.result())
            except Exception as exc:
                errors["unknown"] = f"{type(exc).__name__}"

    # محاولة ثانية للأزواج التي فشلت (غالباً ضغط مؤقت على المفاتيح)
    retry_syms = [s for s in errors.keys() if s in AI_PAIRS_11]
    if retry_syms and time.time() < deadline:
        time.sleep(min(12.0, max(0.0, deadline - time.time())))
        for sym in retry_syms:
            if time.time() >= deadline:
                break
            item = _run_pair(sym)
            if item.get("ok"):
                errors.pop(sym, None)
                results.append(item)
            time.sleep(pace)

    tradeable = [r for r in results if r.get("tradeable")]
    tradeable.sort(key=lambda r: (-(r.get("score") or 0), r.get("symbol")))
    rejected = [r for r in results if not r.get("tradeable")]
    rejected.sort(key=lambda r: r.get("symbol"))

    payload = {
        "ok": True,
        "generated_at": datetime.datetime.now(DISPLAY_TZ).isoformat(timespec="seconds"),
        "generated_ts": int(now),
        "scanned": len(results),
        "total": len(AI_PAIRS_11),
        "signals": tradeable,
        "rejected": rejected,
        "errors": errors,
        "cached": False,
    }
    with AI_SCAN_LOCK:
        AI_SCAN_CACHE["at"] = now
        AI_SCAN_CACHE["payload"] = payload
    return JSONResponse(payload)


AI_NEWS_KEYWORDS = [
    "dollar", "euro", "yen", "pound", "sterling", "franc", "currency", "forex", "fx ",
    "fed", "federal reserve", "ecb", "boj", "bank of japan", "rate cut", "rate hike",
    "inflation", "cpi", "tariff", "oil", "gold", "yields", "treasury", "jobs", "payroll",
    "gdp", "recession", "sanctions", "war", "strike", "opec", "bitcoin", "crypto", "stocks",
]


def _ai_news_score(item):
    hay = (item.get("headline", "") + " " + item.get("summary", "")).lower()
    score = 0
    for kw in AI_NEWS_KEYWORDS:
        if kw in hay:
            score += 1
    return score


def _ai_news_raw(limit=20):
    rows = []
    for category in ("general", "forex"):
        try:
            resp = get_http_session().get(
                "https://finnhub.io/api/v1/news",
                params={"category": category, "token": FINNHUB_API_KEY},
                timeout=12,
            )
            if resp.status_code == 200:
                data = resp.json()
                if isinstance(data, list):
                    rows.extend(data)
        except Exception:
            continue
    seen = set()
    out = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        headline = str(row.get("headline") or "").strip()
        if not headline:
            continue
        key = headline.lower()[:80]
        if key in seen:
            continue
        seen.add(key)
        ts = int(row.get("datetime") or 0)
        out.append({
            "headline": headline[:240],
            "source": str(row.get("source") or "").strip()[:60],
            "ts": ts,
            "time_local": ai_local_label(ts) if ts else None,
            "url": str(row.get("url") or "").strip(),
            "summary": str(row.get("summary") or "").strip()[:400],
            "relevance": _ai_news_score({"headline": headline, "summary": str(row.get("summary") or "")}),
        })
    out.sort(key=lambda i: (-i["relevance"], -i["ts"]))
    return out[:limit]


def _ai_news_brief(items):
    """سطر عربي مختصر لأهم العناوين. اختياري: يعمل فقط إذا توفر نموذج."""
    if not items:
        return None
    headlines = [i["headline"] for i in items[:8]]
    system = "أنت محرر أخبار أسواق مالية. تكتب بالعربية بإيجاز شديد ودون مبالغة."
    user = (
        "هذه عناوين أخبار فوركس حديثة:\n- " + "\n- ".join(headlines)
        + "\n\nاكتب ملخصاً عربياً من سطرين كحد أقصى يشرح ما يهم متداول الفوركس الآن. "
          "لا تذكر أرقاماً غير موجودة. أعد JSON فقط: {\"brief\": \"...\"}"
    )
    parsed, _ = _ai_call_groq(system, user)
    if parsed and parsed.get("brief"):
        return parsed["brief"]
    parsed, _ = _ai_call_gemini(system, user)
    if parsed and parsed.get("brief"):
        return parsed["brief"]
    return None


@app.get("/api/ai/news")
def api_ai_news(force: int = Query(default=0)):
    now = time.time()
    if not force:
        with AI_NEWS_LOCK:
            cached = AI_NEWS_CACHE.get("payload")
            cached_at = AI_NEWS_CACHE.get("at", 0.0)
        if cached and (now - cached_at) < AI_NEWS_TTL:
            payload = dict(cached)
            payload["cached"] = True
            return JSONResponse(payload)

    items = _ai_news_raw()
    brief = _ai_news_brief(items) if items else None
    payload = {
        "ok": True,
        "generated_at": datetime.datetime.now(DISPLAY_TZ).isoformat(timespec="seconds"),
        "count": len(items),
        "brief": brief,
        "items": items,
        "source": "Finnhub · forex",
        "cached": False,
    }
    with AI_NEWS_LOCK:
        AI_NEWS_CACHE["at"] = now
        AI_NEWS_CACHE["payload"] = payload
    return JSONResponse(payload)


if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 10000))
    uvicorn.run(app, host="0.0.0.0", port=port)
