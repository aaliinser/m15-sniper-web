import os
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
signal_memory_lock = threading.Lock()

current_key_index = 0
key_cooldowns = {i: 0.0 for i in range(len(TWELVE_DATA_KEYS))}

# تجميد الزوج 15 دقيقة بعد الإشارة في الوضع الدفاعي v5.3 (لكل زوج وفريم، مع السماح بإعادة قراءة نفس الشمعة)
PAIR_SIGNAL_COOLDOWN = {}
PAIR_COOLDOWN_SECONDS = 900

# ذاكرة آخر إشارة لكل زوج وفريم لاكتشاف الانقلاب السعري (Momentum Flip) ومنع التذبذب العشوائي
LAST_SIGNAL_MEMORY = {}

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
    }
}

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
        "bb20_mid", "bb20_upper", "bb20_lower", "zscore20",
        "ema200", "rsi", "rsi7", "atr", "adx", "pdi", "mdi", "stoch_k", "stoch_d"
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
    df["pdi"] = pdi
    df["mdi"] = mdi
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

    return "WAIT", "استراتيجية غير معروفة.", 0

def _record_signal_memory(symbol, tf, candle_ts, signal, price, is_reversal=False, cached_tuple=None):
    key = (symbol, tf)
    with signal_memory_lock:
        existing = LAST_SIGNAL_MEMORY.get(key)
        # لا تستبدل إشارة انقلاب مسجّلة على نفس الشمعة بإعادة القراءة
        if existing is not None and existing.get("candle_ts") == candle_ts and existing.get("is_reversal"):
            return
        LAST_SIGNAL_MEMORY[key] = {
            "signal": signal,
            "candle_ts": int(candle_ts),
            "price": float(price),
            "is_reversal": bool(is_reversal),
            "cached_tuple": cached_tuple,
            "recorded_at": time.time()
        }

def evaluate_momentum_reversal(closed_df, symbol, timeframe, now_dt=None):
    """
    كشف الانقلاب السعري القوي (Momentum Flip):
    - إذا فشلت إشارة بيع (PUT) أو منطقة تشبع بيعي، وانطلق السعر صعوداً بشمعة زخم قوية مؤكدة -> إشارة شراء (CALL).
    - وإذا فشلت إشارة شراء (CALL) أو منطقة تشبع شرائي، وهبط السعر بقوة مؤكدة -> إشارة بيع (PUT).
    - يشمل حماية ضد مطاردة القمم/القيعان (RSI 55..78 للصعود و 22..45 للهبوط، وجسم الشمعة 0.8..2.8 ATR) ومنع التذبذب العكسي.
    Returns (signal, reason, confidence, strategy_name).
    """
    if len(closed_df) < 4:
        return "WAIT", "", 0, ""

    hours_ok, _, _ = check_trading_hours(now_dt)
    if not hours_ok:
        return "WAIT", "", 0, ""

    tf = normalize_timeframe(timeframe)
    tf_sec = TIMEFRAME_SECONDS[tf]
    exp_lbl = get_expiry_label("1", tf)

    c = closed_df.iloc[-1]
    prev1 = closed_df.iloc[-2]
    prev2 = closed_df.iloc[-3]
    candle_open_ts = int(c["open_ts"]) if "open_ts" in c and not pd.isna(c["open_ts"]) else 0

    req_cols = ["open", "high", "low", "close", "bb_mid", "bb_upper", "bb_lower", "ema200", "rsi", "atr", "adx", "pdi", "mdi", "zscore20"]
    if any((col not in c) or pd.isna(c[col]) or not math.isfinite(float(c[col])) for col in req_cols):
        return "WAIT", "", 0, ""

    key = (symbol, tf)
    with signal_memory_lock:
        mem = LAST_SIGNAL_MEMORY.get(key)

    # إعادة نفس النتيجة إذا أُعيد تحليل نفس الشمعة (مثلاً بعد المسح مباشرة في /api/analyze)
    if mem is not None and mem.get("candle_ts") == candle_open_ts and mem.get("is_reversal") and mem.get("cached_tuple"):
        return mem["cached_tuple"]

    # منع التذبذب العشوائي: لا تطلق انقلاباً معاكساً مباشرة خلال شمعتين من انقلاب سابق
    if mem is not None and mem.get("is_reversal") and 0 < (candle_open_ts - mem.get("candle_ts", 0)) <= 2 * tf_sec:
        return "WAIT", "", 0, ""

    open_p = safe_float(c["open"])
    high_p = safe_float(c["high"])
    low_p = safe_float(c["low"])
    close_p = safe_float(c["close"])
    bb_mid = safe_float(c["bb_mid"], close_p)
    ema200 = safe_float(c["ema200"], close_p)
    r14 = safe_float(c["rsi"], 50.0)
    atr = safe_float(c["atr"], 0.0)
    adx = safe_float(c["adx"], 0.0)
    pdi = safe_float(c["pdi"], 0.0)
    mdi = safe_float(c["mdi"], 0.0)

    candle_range = high_p - low_p
    body = abs(close_p - open_p)
    if candle_range <= 0.0 or atr <= 0.0:
        return "WAIT", "", 0, ""

    body_ratio = body / candle_range
    strong_body = (body_ratio >= 0.55) and (0.8 * atr <= body <= 2.8 * atr)
    if not strong_body or adx < 22.0:
        return "WAIT", "", 0, ""

    prev1_high = safe_float(prev1["high"], close_p)
    prev2_high = safe_float(prev2["high"], close_p)
    prev1_low = safe_float(prev1["low"], close_p)
    prev2_low = safe_float(prev2["low"], close_p)

    # 1) فحص الانقلاب الصاعد (CALL)
    if close_p > open_p and close_p > prev1_high and close_p > bb_mid and close_p > ema200 and pdi > mdi and (55.0 <= r14 <= 78.0):
        after_recorded_put = (
            mem is not None
            and mem.get("signal") == "PUT"
            and not mem.get("is_reversal")
            and (tf_sec <= (candle_open_ts - mem.get("candle_ts", 0)) <= 3 * tf_sec)
            and close_p > safe_float(mem.get("price"), close_p)
        )
        failed_sell_zone = False
        if not after_recorded_put and close_p > max(prev1_high, prev2_high):
            for p_row in (prev1, prev2):
                p_close = safe_float(p_row["close"], 0.0)
                p_bbu = safe_float(p_row["bb_upper"], float("inf"))
                p_z = safe_float(p_row["zscore20"], 0.0)
                p_r = safe_float(p_row["rsi"], 50.0)
                if p_close >= p_bbu or p_z >= 1.85 or p_r >= 68.0:
                    failed_sell_zone = True
                    break

        if after_recorded_put or failed_sell_zone:
            conf = 64
            if adx >= 28.0:
                conf += 4
            if body >= 1.2 * atr:
                conf += 3
            if after_recorded_put:
                conf += 3
            conf = min(76, conf)
            strat_name = "🔄 انقلاب سعري صاعد (بعد إشارة بيع)" if after_recorded_put else "🔄 انقلاب سعري صاعد (زخم شرائي قوي)"
            reason = f"[{strat_name} | انتهاء {exp_lbl}] اختراق صاعد قوي فوق EMA200 وBB Mid (RSI={r14:.1f}, ADX={adx:.1f}, +DI>{mdi:.1f})"
            res_tuple = ("CALL", reason, conf, strat_name)
            _record_signal_memory(symbol, tf, candle_open_ts, "CALL", close_p, is_reversal=True, cached_tuple=res_tuple)
            return res_tuple

    # 2) فحص الانقلاب الهابط (PUT)
    if close_p < open_p and close_p < prev1_low and close_p < bb_mid and close_p < ema200 and mdi > pdi and (22.0 <= r14 <= 45.0):
        after_recorded_call = (
            mem is not None
            and mem.get("signal") == "CALL"
            and not mem.get("is_reversal")
            and (tf_sec <= (candle_open_ts - mem.get("candle_ts", 0)) <= 3 * tf_sec)
            and close_p < safe_float(mem.get("price"), close_p)
        )
        failed_buy_zone = False
        if not after_recorded_call and close_p < min(prev1_low, prev2_low):
            for p_row in (prev1, prev2):
                p_close = safe_float(p_row["close"], 0.0)
                p_bbl = safe_float(p_row["bb_lower"], float("-inf"))
                p_z = safe_float(p_row["zscore20"], 0.0)
                p_r = safe_float(p_row["rsi"], 50.0)
                if p_close <= p_bbl or p_z <= -1.85 or p_r <= 32.0:
                    failed_buy_zone = True
                    break

        if after_recorded_call or failed_buy_zone:
            conf = 64
            if adx >= 28.0:
                conf += 4
            if body >= 1.2 * atr:
                conf += 3
            if after_recorded_call:
                conf += 3
            conf = min(76, conf)
            strat_name = "🔄 انقلاب سعري هابط (بعد إشارة شراء)" if after_recorded_call else "🔄 انقلاب سعري هابط (زخم بيعي قوي)"
            reason = f"[{strat_name} | انتهاء {exp_lbl}] كسر هابط قوي تحت EMA200 وBB Mid (RSI={r14:.1f}, ADX={adx:.1f}, -DI>{pdi:.1f})"
            res_tuple = ("PUT", reason, conf, strat_name)
            _record_signal_memory(symbol, tf, candle_open_ts, "PUT", close_p, is_reversal=True, cached_tuple=res_tuple)
            return res_tuple

    return "WAIT", "", 0, ""

def get_bb_columns_for_strategy(strategy_id):
    if strategy_id in ("2", "4"):
        return "bb20_upper", "bb20_lower"
    if strategy_id == "6":
        return "bb_upper_23", "bb_lower_23"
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

        candle_open_ts = int(c["open_ts"]) if "open_ts" in c and not pd.isna(c["open_ts"]) else 0
        close_now = safe_float(c["close"], live_price)

        if signal in ("CALL", "PUT"):
            bb_u_col, bb_l_col = get_bb_columns_for_strategy(matched_id)
            same_dir_ids = [sid for sid, sig, _, _ in matched_hits if sig == signal]
            if len(same_dir_ids) > 1:
                signal_strat_name = "توافق: " + " + ".join(STRATEGY_META[s]["name"] for s in same_dir_ids)
                confidence = min(82, confidence + 3)
            else:
                signal_strat_name = STRATEGY_META[matched_id]["name"]
            snap_id = matched_id
            _record_signal_memory(symbol, tf, candle_open_ts, signal, close_now, is_reversal=False)
        else:
            # فحص الانقلاب السعري القوي على فريمي 5M و 15M عندما لا تطابق استراتيجيات الارتداد
            rev_sig, rev_rsn, rev_conf, rev_name = ("WAIT", "", 0, "")
            if tf in ("5M", "15M"):
                rev_sig, rev_rsn, rev_conf, rev_name = evaluate_momentum_reversal(closed_df, symbol, tf, now_dt=now_dt)

            if rev_sig in ("CALL", "PUT"):
                signal, reason, confidence = rev_sig, rev_rsn, rev_conf
                matched_id = "1"
                signal_strat_name = rev_name
                bb_u_col, bb_l_col = get_bb_columns_for_strategy("1")
                snap_id = "1"
            else:
                bb_u_col, bb_l_col = get_bb_columns_for_strategy(matched_id)
                signal_strat_name = f"0. الفحص الشامل ({' + '.join(STRATEGY_META[s]['name'] for s in candidate_ids)})"
                snap_id = "0"
    else:
        candle_open_ts = int(c["open_ts"]) if "open_ts" in c and not pd.isna(c["open_ts"]) else 0
        close_now = safe_float(c["close"], live_price)
        signal, reason, confidence = evaluate_single_strategy(closed_df, symbol, strategy_id, tf, now_dt=now_dt)
        matched_id = strategy_id
        signal_strat_name = STRATEGY_META[strategy_id]["name"]
        bb_u_col, bb_l_col = get_bb_columns_for_strategy(strategy_id)
        snap_id = strategy_id
        if signal in ("CALL", "PUT"):
            _record_signal_memory(symbol, tf, candle_open_ts, signal, close_now, is_reversal=False)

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

if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 10000))
    uvicorn.run(app, host="0.0.0.0", port=port)
