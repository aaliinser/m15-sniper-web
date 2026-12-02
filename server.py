import os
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

# ==========================================
# 1. API Keys & Core Configuration
# ==========================================
TWELVE_DATA_KEYS = [
    "3db4b82facc84c5a84dd9abc262a5acb",
    "5d43d790ef114a7994876c0829e9fe4a",
    "5c929836e14d412182bbc5fce8f61b70"
]
FINNHUB_API_KEY = "d75bfl9r01qk56kc51dgd75bfl9r01qk56kc51e0"

UTC_TZ = datetime.timezone.utc
try:
    DISPLAY_TZ = ZoneInfo("Asia/Hebron")
except Exception:
    DISPLAY_TZ = datetime.timezone(datetime.timedelta(hours=2))

key_lock = threading.Lock()
cache_lock = threading.Lock()
autopilot_lock = threading.Lock()
cooldown_lock = threading.Lock()

current_key_index = 0
key_cooldowns = {0: 0.0, 1: 0.0, 2: 0.0}

# تجميد الزوج 15 دقيقة بعد الإشارة في الوضع الدفاعي v5.3
PAIR_SIGNAL_COOLDOWN = {}
PAIR_COOLDOWN_SECONDS = 900

AUTO_PILOT_DURATION_SECONDS = 6 * 3600
AUTO_PILOT_STATE = {
    "active": False,
    "expires_at": 0.0
}

# كاش ذكي مرتبط بإغلاق الشمعة: يتجدد تلقائياً فور بداية أي شمعة جديدة ويمنع تكرار الطلبات داخل نفس الشمعة
CACHE_STORE = {}
CACHE_TTL_BY_TF = {
    "1M": 55,
    "5M": 290,
    "15M": 890,
    "1H": 3590
}
STALE_MAX_AGE_SECONDS = 900

thread_local = threading.local()

def get_http_session():
    if not hasattr(thread_local, "session"):
        s = requests.Session()
        adapter = HTTPAdapter(pool_connections=12, pool_maxsize=12)
        s.mount("https://", adapter)
        s.headers.update({"User-Agent": "M15-Sniper-PRO/10.1-FullAudit"})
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

CALM_HOURS_V1 = {22, 23, 0, 1, 2, 3, 4, 5, 6, 7, 8, 13, 14}
ALLOWED_HOURS_S3 = {22, 23, 0, 1, 2, 3, 4, 5, 6, 7, 8, 13, 14}

STRATEGY_META = {
    "1": {
        "name": "v1 A+ الأساسية",
        "timeframe": "15M",
        "expiry": "15د",
        "indicators_desc": "BB(15, 2.0) + EMA(200) + RSI(14) + ATR(14)"
    },
    "2": {
        "name": "V1_Original",
        "timeframe": "15M",
        "expiry": "30د",
        "indicators_desc": "BB(20, 2.0) + RSI(7) + ADX(14) | بدون JPY"
    },
    "3": {
        "name": "S3_Calm_Plus_Day",
        "timeframe": "15M",
        "expiry": "30د",
        "indicators_desc": "BB(15, 2.0) + RSI(14) + ADX(14) | بدون JPY"
    },
    "4": {
        "name": "F4_Z2.15_R14_30",
        "timeframe": "5M",
        "expiry": "5د",
        "indicators_desc": "Z-Score(20, ±2.15) + BB(20, 2.0) + RSI(14) + ADX(14)"
    },
    "5": {
        "name": "Stochastic Extreme",
        "timeframe": "1H",
        "expiry": "60د",
        "indicators_desc": "Stochastic(9, 5) + EMA(200)"
    },
    "6": {
        "name": "v5.3 الدفاعية",
        "timeframe": "15M",
        "expiry": "15د",
        "indicators_desc": "BB(15, 2.3) + EMA(200) + حظر ليلي"
    }
}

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
    if s in ("4", "f4", "f4_z2.5_r14_25", "z2.5") or "4." in s:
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
    # الإبقاء على البيانات المخزنة حتى 15 دقيقة كاحتياطي عند ضغط المفاتيح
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
# 2. Fetch Candles (Candle-Boundary Cache + Active Stale Fallback)
# ==========================================
def fetch_candles(symbol, timeframe="15M", outputsize=260):
    symbol = normalize_symbol(symbol)
    tf_upper = str(timeframe or "15M").strip().upper()
    interval = TIMEFRAME_MAP.get(tf_upper, "15min")
    tf_sec = TIMEFRAME_SECONDS.get(tf_upper, 900)
    ttl = CACHE_TTL_BY_TF.get(tf_upper, 290)
    cache_key = f"{symbol}_{interval}"
    now = time.time()

    cleanup_cache(now)

    with cache_lock:
        if cache_key in CACHE_STORE:
            cached_time, cached_ttl, cached_df = CACHE_STORE[cache_key]
            same_candle_bucket = int(cached_time // tf_sec) == int(now // tf_sec)
            if same_candle_bucket and (now - cached_time) < cached_ttl:
                return cached_df.copy(), None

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

            data = resp.json()
            if data.get("status") == "error":
                code = data.get("code", 0)
                msg = str(data.get("message", ""))
                if code == 429 or "run out of API credits" in msg:
                    mark_key_cooldown(idx, 55.0)
                    continue
                return None, f"تنبيه من مزود البيانات: {msg or 'خطأ غير معروف'}"

            values = data.get("values")
            if not values or len(values) < 205:
                return None, "بيانات الشموع غير كافية لحساب المؤشرات بدقة."

            df = pd.DataFrame(values)
            for col in ["open", "high", "low", "close"]:
                df[col] = pd.to_numeric(df[col], errors="coerce")
            df["open_dt_utc"] = pd.to_datetime(df["datetime"], utc=True, errors="coerce")
            df = df.dropna(subset=["open", "high", "low", "close", "open_dt_utc"])

            if len(df) < 205:
                return None, "البيانات الرقمية للشموع غير صالحة."

            df["open_ts"] = [int(ts.timestamp()) for ts in df["open_dt_utc"]]
            df = df.sort_values("open_ts").reset_index(drop=True)

            with cache_lock:
                CACHE_STORE[cache_key] = (time.time(), ttl, df.copy())

            return df, None

        except Exception:
            last_error = "انقطع الاتصال المؤقت بالسيرفر — أعد المحاولة بعد ثوانٍ."

    # استرجاع أحدث شموع مخزنة للزوج عند انشغال المفاتيح
    with cache_lock:
        if cache_key in CACHE_STORE:
            _, _, stale_df = CACHE_STORE[cache_key]
            if stale_df is not None and len(stale_df) >= 205:
                return stale_df.copy(), None

    return None, last_error

def filter_closed_candles(df, timeframe):
    """Strictly drop any in-progress candle where open_ts + tf_sec > now_utc."""
    tf_sec = TIMEFRAME_SECONDS.get(str(timeframe).upper(), 900)
    now_ts = time.time()
    live_price = float(df["close"].iloc[-1])
    closed_df = df[(df["open_ts"] + tf_sec) <= now_ts].copy().reset_index(drop=True)
    return closed_df, live_price

# ==========================================
# 3. Indicators Engine (Exact Math for All 6 Strategies)
# ==========================================
def calculate_indicators(closed_df):
    df = closed_df.copy()
    close = df["close"]
    high = df["high"]
    low = df["low"]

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
    dx = 100.0 * (pdi - mdi).abs() / (pdi + mdi).replace(0.0, np.nan)
    df["adx"] = dx.ewm(alpha=1.0 / 14.0, min_periods=14, adjust=False).mean()

    lowest_low = low.rolling(window=9, min_periods=9).min()
    highest_high = high.rolling(window=9, min_periods=9).max()
    denom = (highest_high - lowest_low).replace(0.0, np.nan)
    df["stoch_k"] = 100.0 * ((close - lowest_low) / denom)
    df["stoch_d"] = df["stoch_k"].rolling(window=5, min_periods=5).mean()

    return df

def detect_sr_and_fib(closed_df, symbol, strategy_id="1", timeframe="15M"):
    """حساب الدعوم والمقاومات وفيبوناتشي بمعايرة تناسب الاستراتيجية والفريم."""
    decimals = get_price_decimals(symbol)
    tf = str(timeframe or "15M").upper()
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
    swing_high = float(recent["high"].max())
    swing_low = float(recent["low"].min())
    diff = max(swing_high - swing_low, 1e-6)

    fib_levels = {
        "0.0": round(swing_high, decimals),
        "0.236": round(swing_high - 0.236 * diff, decimals),
        "0.382": round(swing_high - 0.382 * diff, decimals),
        "0.5": round(swing_high - 0.5 * diff, decimals),
        "0.618": round(swing_high - 0.618 * diff, decimals),
        "0.786": round(swing_high - 0.786 * diff, decimals),
        "1.0": round(swing_low, decimals),
    }

    atr_raw = closed_df["atr"].iloc[-1]
    atr_val = float(atr_raw) if not pd.isna(atr_raw) else (diff * 0.02)
    min_tol = 0.012 if "JPY" in symbol else 0.00012
    tol = max(atr_val * atr_mult, min_tol)

    candidates = list(recent["high"].values) + list(recent["low"].values)
    levels = []
    for price in candidates:
        matched = False
        for lvl in levels:
            if abs(lvl["price"] - price) <= tol:
                lvl["touches"] += 1
                matched = True
                break
        if not matched:
            levels.append({"price": float(price), "touches": 1})

    current_close = float(closed_df["close"].iloc[-1])
    resistances = sorted([l for l in levels if l["price"] > current_close and l["touches"] >= min_touches], key=lambda x: x["price"])[:3]
    supports = sorted([l for l in levels if l["price"] <= current_close and l["touches"] >= min_touches], key=lambda x: -x["price"])[:3]

    if not resistances:
        resistances = sorted([l for l in levels if l["price"] > current_close], key=lambda x: x["price"])[:2]
    if not supports:
        supports = sorted([l for l in levels if l["price"] <= current_close], key=lambda x: -x["price"])[:2]

    return resistances, supports, fib_levels

def get_gaza_entry_hour(closed_df, timeframe):
    """ساعة الدخول بتوقيت غزة بناءً على وقت إغلاق آخر شمعة مغلقة."""
    tf_sec = TIMEFRAME_SECONDS.get(str(timeframe).upper(), 900)
    if "open_ts" in closed_df.columns and len(closed_df) > 0:
        close_ts = int(closed_df["open_ts"].iloc[-1]) + tf_sec
        return datetime.datetime.fromtimestamp(close_ts, tz=UTC_TZ).astimezone(DISPLAY_TZ).hour
    return datetime.datetime.now(DISPLAY_TZ).hour

def _calc_dynamic_confidence(base: int, rsi_val: float, adx_val: float, z_val: float, is_call: bool) -> int:
    score = float(base)
    if is_call:
        if rsi_val <= 28.0:
            score += 6.0
        elif rsi_val <= 36.0:
            score += 3.0
        if abs(z_val) >= 2.35:
            score += 4.0
    else:
        if rsi_val >= 72.0:
            score += 6.0
        elif rsi_val >= 64.0:
            score += 3.0
        if abs(z_val) >= 2.35:
            score += 4.0

    if adx_val < 20.0:
        score += 4.0
    elif adx_val < 25.0:
        score += 2.0

    return int(max(55, min(78, round(score))))

def evaluate_single_strategy(closed_df, symbol, strategy_id, timeframe):
    """تقييم استراتيجية محددة (1..6) وإرجاع (signal, reason, confidence)."""
    c = closed_df.iloc[-1]
    prev = closed_df.iloc[-2]
    is_jpy = "JPY" in symbol.upper()
    gaza_hour = get_gaza_entry_hour(closed_df, timeframe)

    required_map = {
        "1": ["bb_upper", "bb_lower", "ema200", "rsi", "atr"],
        "2": ["bb20_upper", "bb20_lower", "rsi7", "adx"],
        "3": ["bb_upper", "bb_lower", "rsi", "adx"],
        "4": ["zscore20", "rsi", "adx"],
        "5": ["ema200", "stoch_k", "stoch_d"],
        "6": ["bb_upper_23", "bb_lower_23", "ema200"],
    }
    req_cols = required_map.get(strategy_id, ["bb_upper", "bb_lower", "ema200"])

    if any(pd.isna(c[col]) for col in req_cols) or (
        strategy_id == "5" and (pd.isna(prev["stoch_k"]) or pd.isna(prev["stoch_d"]))
    ):
        return "WAIT", "مؤشرات التهيئة غير مكتملة (NaN) — تم تخطي التقييم.", 0

    open_p = float(c["open"])
    close_p = float(c["close"])
    bb15_u = float(c["bb_upper"])
    bb15_l = float(c["bb_lower"])
    bb20_u = float(c["bb20_upper"]) if not pd.isna(c["bb20_upper"]) else bb15_u
    bb20_l = float(c["bb20_lower"]) if not pd.isna(c["bb20_lower"]) else bb15_l
    bb23_u = float(c["bb_upper_23"]) if not pd.isna(c["bb_upper_23"]) else bb15_u
    bb23_l = float(c["bb_lower_23"]) if not pd.isna(c["bb_lower_23"]) else bb15_l
    ema200 = float(c["ema200"]) if not pd.isna(c["ema200"]) else close_p
    r14 = float(c["rsi"]) if not pd.isna(c["rsi"]) else 50.0
    r7 = float(c["rsi7"]) if not pd.isna(c["rsi7"]) else 50.0
    atr = float(c["atr"]) if not pd.isna(c["atr"]) else 0.0
    adx = float(c["adx"]) if not pd.isna(c["adx"]) else 50.0
    z20 = float(c["zscore20"]) if not pd.isna(c["zscore20"]) else 0.0

    if strategy_id == "1":
        body_size = abs(close_p - open_p)
        not_blowout = (atr <= 0.0) or (body_size <= 2.2 * atr)

        if close_p > ema200 and close_p <= bb15_l and r14 <= 42.0 and not_blowout:
            conf = _calc_dynamic_confidence(58, r14, adx, z20, is_call=True)
            return "CALL", f"[v1 A+ | انتهاء 15د] إغلاق <= BB(15,2.0) وفوق EMA200 (RSI={r14:.1f})", conf
        if close_p < ema200 and close_p >= bb15_u and r14 >= 58.0 and not_blowout:
            conf = _calc_dynamic_confidence(58, r14, adx, z20, is_call=False)
            return "PUT", f"[v1 A+ | انتهاء 15د] إغلاق >= BB(15,2.0) وتحت EMA200 (RSI={r14:.1f})", conf
        return "WAIT", "[v1 A+] بانتظار إغلاق شمعة A+ خارج BB(15,2.0) مع توافق EMA 200", 0

    if strategy_id == "2":
        if is_jpy:
            return "WAIT", "[V1_Original | انتهاء 30د] أزواج الين (JPY) مستبعدة في هذه الاستراتيجية.", 0
        if gaza_hour not in CALM_HOURS_V1:
            return "WAIT", f"[V1_Original | انتهاء 30د] خارج الساعات المسموحة (الساعة الآن {gaza_hour:02d} غزة — المسموح 22–08 و 13–14).", 0
        if adx >= 27.0:
            return "WAIT", f"[V1_Original | انتهاء 30د] السوق ترندي (ADX={adx:.1f} >= 27).", 0

        if close_p < open_p and close_p < bb20_l and r7 < 22.0:
            conf = _calc_dynamic_confidence(59, r7, adx, z20, is_call=True)
            return "CALL", f"[V1_Original | انتهاء 30د] شمعة هابطة تحت BB(20,2.0) + RSI7={r7:.1f} + ADX={adx:.1f}", conf
        if close_p > open_p and close_p > bb20_u and r7 > 78.0:
            conf = _calc_dynamic_confidence(59, r7, adx, z20, is_call=False)
            return "PUT", f"[V1_Original | انتهاء 30د] شمعة صاعدة فوق BB(20,2.0) + RSI7={r7:.1f} + ADX={adx:.1f}", conf
        return "WAIT", f"[V1_Original | انتهاء 30د] مراقبة BB(20,2.0) + RSI7 ({r7:.1f}) | ADX={adx:.1f}", 0

    if strategy_id == "3":
        if is_jpy:
            return "WAIT", "[S3_Calm_Plus_Day | انتهاء 30د] أزواج الين (JPY) مستبعدة في هذه الاستراتيجية.", 0
        if gaza_hour not in ALLOWED_HOURS_S3:
            return "WAIT", f"[S3_Calm_Plus_Day | انتهاء 30د] خارج الساعات المسموحة (الساعة الآن {gaza_hour:02d} — المسموح 22–08 و 13–14 غزة).", 0
        if adx >= 27.0:
            return "WAIT", f"[S3_Calm_Plus_Day | انتهاء 30د] السوق ترندي (ADX={adx:.1f} >= 27).", 0

        if r14 <= 30.0 and close_p <= bb15_l:
            conf = _calc_dynamic_confidence(58, r14, adx, z20, is_call=True)
            return "CALL", f"[S3_Calm_Plus_Day | انتهاء 30د] تشبع RSI14={r14:.1f} وإغلاق <= BB(15,2.0) | ADX={adx:.1f}", conf
        if r14 >= 70.0 and close_p >= bb15_u:
            conf = _calc_dynamic_confidence(58, r14, adx, z20, is_call=False)
            return "PUT", f"[S3_Calm_Plus_Day | انتهاء 30د] تشبع RSI14={r14:.1f} وإغلاق >= BB(15,2.0) | ADX={adx:.1f}", conf
        return "WAIT", f"[S3_Calm_Plus_Day | انتهاء 30د] مراقبة RSI14 ({r14:.1f}) مع BB(15,2.0) | ADX={adx:.1f}", 0

    # ==========================================
    # Strategy 4: F4 (فريم 5M -> انتهاء 5د) — معايرة متوازنة لالتقاط الارتدادات الفعلية
    # ==========================================
    if strategy_id == "4":
        if adx >= 27.0:
            return "WAIT", f"[F4_Z2.15_R14_30 | فريم 5M / انتهاء 5د] السوق ترندي (ADX={adx:.1f} >= 27).", 0

        if close_p < open_p and z20 < -2.15 and r14 <= 30.0:
            conf = _calc_dynamic_confidence(58, r14, adx, z20, is_call=True)
            return "CALL", f"[F4_Z2.15_R14_30 | انتهاء 5د] انحراف Z={z20:.2f} + RSI14={r14:.1f} + ADX={adx:.1f}", conf
        if close_p > open_p and z20 > 2.15 and r14 >= 70.0:
            conf = _calc_dynamic_confidence(58, r14, adx, z20, is_call=False)
            return "PUT", f"[F4_Z2.15_R14_30 | انتهاء 5د] انحراف Z={z20:.2f} + RSI14={r14:.1f} + ADX={adx:.1f}", conf
        return "WAIT", f"[F4_Z2.15_R14_30 | انتهاء 5د] مراقبة Z-Score ({z20:.2f}) + RSI14 ({r14:.1f}) | ADX={adx:.1f}", 0

    if strategy_id == "5":
        k_curr = float(c["stoch_k"])
        d_curr = float(c["stoch_d"])
        k_prev = float(prev["stoch_k"])
        d_prev = float(prev["stoch_d"])

        if close_p > ema200 and k_prev <= d_prev and k_curr > d_curr and k_curr < 10.0:
            return "CALL", f"[Stoch H1] تقاطع صاعد Stoch(9,5) تحت 10 (K={k_curr:.1f}, D={d_curr:.1f}) فوق EMA200", 62
        if close_p < ema200 and k_prev >= d_prev and k_curr < d_curr and k_curr > 90.0:
            return "PUT", f"[Stoch H1] تقاطع هابط Stoch(9,5) فوق 90 (K={k_curr:.1f}, D={d_curr:.1f}) تحت EMA200", 62
        return "WAIT", f"[Stoch H1] مراقبة Stoch(9,5) (K={k_curr:.1f}, D={d_curr:.1f}) مع EMA200", 0

    if strategy_id == "6":
        now_local = datetime.datetime.now(DISPLAY_TZ)
        if now_local.weekday() >= 5:
            return "WAIT", "[v5.3 دفاعي] عطلة نهاية الأسبوع — التداول متوقف.", 0
        if 0 <= now_local.hour < 9:
            return "WAIT", "[v5.3 دفاعي] حظر ليلي تلقائي (00:00 - 09:00 بتوقيت غزة).", 0

        now_ts = time.time()
        with cooldown_lock:
            cd_until = PAIR_SIGNAL_COOLDOWN.get(symbol, 0.0)
        if now_ts < cd_until:
            rem = int(cd_until - now_ts)
            return "WAIT", f"[v5.3 دفاعي] الزوج في فترة تجميد حماية ({rem} ثانية متبقية).", 0

        pip_size = 0.01 if is_jpy else 0.0001
        if close_p > ema200 and (bb23_l - close_p) >= pip_size:
            pips_out = (bb23_l - close_p) / pip_size
            with cooldown_lock:
                PAIR_SIGNAL_COOLDOWN[symbol] = now_ts + PAIR_COOLDOWN_SECONDS
            return "CALL", f"[v5.3 دفاعي | انتهاء 15د] اختراق سفلي BB(15,2.3) بـ {pips_out:.1f} نقطة فوق EMA200", 63
        if close_p < ema200 and (close_p - bb23_u) >= pip_size:
            pips_out = (close_p - bb23_u) / pip_size
            with cooldown_lock:
                PAIR_SIGNAL_COOLDOWN[symbol] = now_ts + PAIR_COOLDOWN_SECONDS
            return "PUT", f"[v5.3 دفاعي | انتهاء 15د] اختراق علوي BB(15,2.3) بـ {pips_out:.1f} نقطة تحت EMA200", 63
        return "WAIT", "[v5.3 دفاعي] بانتظار اختراق BB(15,2.3) بمسافة >= 1.0 نقطة مع EMA200", 0

    return "WAIT", "استراتيجية غير معروفة.", 0

def get_bb_columns_for_strategy(strategy_id):
    if strategy_id in ("2", "4"):
        return "bb20_upper", "bb20_lower"
    if strategy_id == "6":
        return "bb_upper_23", "bb_lower_23"
    return "bb_upper", "bb_lower"

def build_strategy_indicators_snapshot(c, strategy_id, timeframe, decimals):
    def fmt(col, dig=None):
        if col not in c or pd.isna(c[col]):
            return None
        d = decimals if dig is None else dig
        return round(float(c[col]), d)

    sid = strategy_id
    if sid == "0":
        sid = "4" if timeframe == "5M" else ("5" if timeframe == "1H" else "1")

    meta = STRATEGY_META.get(sid, STRATEGY_META["1"])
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
        "expiry": meta["expiry"],
        "description": meta["indicators_desc"],
        "items": items
    }

def evaluate_strategy(closed_df, live_price, symbol, strategy_id, timeframe="15M"):
    decimals = get_price_decimals(symbol)
    strategy_id = normalize_strategy(strategy_id)
    tf = str(timeframe).upper()

    if len(closed_df) < 201:
        return {
            "signal": "WAIT",
            "reason": "بيانات الشموع المغلقة غير كافية لحساب المؤشرات (أقل من 201 شمعة).",
            "confidence": 0,
            "live_price": round(live_price, decimals),
            "bb_upper": None, "bb_lower": None, "ema200": None,
            "resistances": [], "supports": [], "fib": {},
            "strategy_indicators": {"items": []}
        }

    c = closed_df.iloc[-1]
    matched_id = strategy_id

    if strategy_id == "0":
        if tf == "5M":
            candidate_ids = ["4"]
        elif tf == "1H":
            candidate_ids = ["5"]
        elif tf == "15M":
            candidate_ids = ["1", "2", "3", "6"]
        else:
            candidate_ids = ["1", "4"]

        signal = "WAIT"
        reason = f"[فحص شامل - {tf}] لا توجد إشارة مطابقة في الاستراتيجيات المخصصة لهذا الفريم."
        confidence = 0
        matched_id = candidate_ids[0]

        for sid in candidate_ids:
            sig, rsn, conf = evaluate_single_strategy(closed_df, symbol, sid, tf)
            if sig in ("CALL", "PUT") and conf > confidence:
                signal, reason, confidence, matched_id = sig, rsn, conf, sid

        bb_u_col, bb_l_col = get_bb_columns_for_strategy(matched_id)
    else:
        signal, reason, confidence = evaluate_single_strategy(closed_df, symbol, strategy_id, tf)
        bb_u_col, bb_l_col = get_bb_columns_for_strategy(strategy_id)

    resistances, supports, fib_levels = detect_sr_and_fib(closed_df, symbol, strategy_id=matched_id, timeframe=tf)
    strat_ind = build_strategy_indicators_snapshot(c, strategy_id, tf, decimals)

    bb_u_val = float(c[bb_u_col]) if not pd.isna(c[bb_u_col]) else None
    bb_l_val = float(c[bb_l_col]) if not pd.isna(c[bb_l_col]) else None
    ema200_val = float(c["ema200"]) if not pd.isna(c["ema200"]) else None

    return {
        "signal": signal,
        "reason": reason,
        "confidence": confidence,
        "live_price": round(live_price, decimals),
        "bb_upper": round(bb_u_val, decimals) if bb_u_val is not None else None,
        "bb_lower": round(bb_l_val, decimals) if bb_l_val is not None else None,
        "ema200": round(ema200_val, decimals) if ema200_val is not None else None,
        "resistances": [{"price": round(r["price"], decimals), "touches": r["touches"]} for r in resistances],
        "supports": [{"price": round(s["price"], decimals), "touches": s["touches"]} for s in supports],
        "fib": fib_levels,
        "strategy_indicators": strat_ind
    }

def scan_single_pair(sym, timeframe, strategy):
    df, err = fetch_candles(sym, timeframe)
    if err or df is None:
        return sym, {"signal": "WAIT", "reason": err or "تعذر جلب البيانات", "confidence": 0, "live_price": None}, False
    closed_df, live_price = filter_closed_candles(df, timeframe)
    closed_df = calculate_indicators(closed_df)
    res = evaluate_strategy(closed_df, live_price, sym, strategy, timeframe)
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
    return JSONResponse({
        "ok": True,
        "active": active,
        "remaining_seconds": remaining
    })

# ==========================================
# 5. Main API & Frontend Routes
# ==========================================
@app.get("/")
def index():
    return FileResponse("index.html")

@app.get("/api/analyze")
@app.get("/analyze")
def api_analyze(
    symbol: str = Query(default="AUD/JPY"),
    timeframe: str = Query(default="5M"),
    strategy: str = Query(default="0")
):
    sym = normalize_symbol(symbol)
    tf = str(timeframe).upper()
    strat = normalize_strategy(strategy)
    decimals = get_price_decimals(sym)

    df, err = fetch_candles(sym, tf)
    if err:
        return JSONResponse({"ok": False, "error": err})

    closed_df, live_price = filter_closed_candles(df, tf)
    closed_df = calculate_indicators(closed_df)
    analysis = evaluate_strategy(closed_df, live_price, sym, strat, tf)

    bb_u_col, bb_l_col = get_bb_columns_for_strategy(strat)
    if strat == "0" and tf == "5M":
        bb_u_col, bb_l_col = "bb20_upper", "bb20_lower"

    chart_df = closed_df.tail(90).copy()
    candles = []
    for _, row in chart_df.iterrows():
        local_dt = row["open_dt_utc"].to_pydatetime().astimezone(DISPLAY_TZ)
        # طابع زمني محلي دقيق لمحور الوقت في الشارت
        local_epoch = int(row["open_ts"] + local_dt.utcoffset().total_seconds())
        candles.append({
            "ts": local_epoch,
            "time": local_dt.strftime("%H:%M"),
            "open": round(float(row["open"]), decimals),
            "high": round(float(row["high"]), decimals),
            "low": round(float(row["low"]), decimals),
            "close": round(float(row["close"]), decimals),
            "bb_upper": round(float(row[bb_u_col]), decimals) if not pd.isna(row[bb_u_col]) else None,
            "bb_lower": round(float(row[bb_l_col]), decimals) if not pd.isna(row[bb_l_col]) else None,
            "ema200": round(float(row["ema200"]), decimals) if not pd.isna(row["ema200"]) else None,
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
    tf = str(timeframe).upper()
    m = str(mode).strip().lower()

    if m == "auto":
        active, _ = check_autopilot_state()
        if not active:
            return JSONResponse({
                "ok": False,
                "auto_stopped": True,
                "error": "توقف الرادار التلقائي بعد انتهاء مدة الـ 6 ساعات أو تم إيقافه يدوياً."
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
                    "price": res["live_price"]
                })

    return JSONResponse({
        "ok": True,
        "mode": m,
        "scanned": scanned_count,
        "total": len(target_pairs),
        "confirmed": confirmed,
        "note": errors_list[0] if (scanned_count == 0 and errors_list) else ""
    })

if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 10000))
    uvicorn.run(app, host="0.0.0.0", port=port)
