import asyncio
import inspect
import logging
import os
import time
from typing import Any, Dict, List, Optional, Tuple

import httpx
from pyquotex.stable_api import Quotex

logger = logging.getLogger(__name__)

PAIR_NAMES: Dict[str, str] = {
    "BRLUSD_otc": "BRL/USD",
    "USDPKR_otc": "USD/PKR",
    "USDMXN_otc": "USD/MXN",
    "USDARS_otc": "USD/ARS",
    "USDBDT_otc": "USD/BDT",
    "USDCOP_otc": "USD/COP",
    "USDINR_otc": "USD/INR",
    "USDPHP_otc": "USD/PHP",
    "USDDZD_otc": "USD/DZD",
    "USDIDR_otc": "USD/IDR",
    "USDNGN_otc": "USD/NGN",
    "USDTRY_otc": "USD/TRY",
    "USDZAR_otc": "USD/ZAR",
    "USDEGP_otc": "USD/EGP",
    "EURUSD_otc": "EUR/USD",
    "GBPUSD_otc": "GBP/USD",
    "USDJPY_otc": "USD/JPY",
    "AUDUSD_otc": "AUD/USD",
}


def _install_httpx_reason_phrase_patch() -> None:
    """ترقيع آمن لتفادي غياب reason_phrase في بعض كائنات الاستجابة."""
    try:
        if not hasattr(httpx.Response, "reason_phrase"):
            @property  # type: ignore[misc]
            def _reason_phrase(self: Any) -> str:
                code = getattr(self, "status_code", 0)
                try:
                    return httpx.codes.get_reason_phrase(code)
                except Exception:
                    return ""

            setattr(httpx.Response, "reason_phrase", _reason_phrase)
    except Exception as exc:
        logger.warning("httpx reason_phrase patch skipped: %s", exc)

    try:
        import requests

        if not hasattr(requests.Response, "reason_phrase"):
            @property  # type: ignore[misc]
            def _req_reason_phrase(self: Any) -> str:
                return getattr(self, "reason", "") or ""

            setattr(requests.Response, "reason_phrase", _req_reason_phrase)
    except Exception:
        pass


_install_httpx_reason_phrase_patch()


def normalize_pair_candidates(pair: str) -> List[str]:
    """يرجّع صيغ الاسم المحتملة في Quotex لتفادي فشل OTC."""
    raw = pair.strip()
    upper = raw.upper().replace("-", "_")
    base = upper.replace("_OTC", "")
    candidates = [
        raw,
        f"{base}_otc",
        f"{base}_OTC",
        f"{base}-OTC",
        base,
    ]
    seen: List[str] = []
    for c in candidates:
        if c and c not in seen:
            seen.append(c)
    return seen


def is_otc_pair(pair: str) -> bool:
    return "otc" in pair.lower()


def _ts_seconds(value: Any) -> Optional[int]:
    try:
        ts = int(float(value))
        while ts > 10_000_000_000:
            ts //= 1000
        return ts
    except (TypeError, ValueError):
        return None


def _extract_raw_items(resp: Any) -> List[Any]:
    """يفحص شكل الاستجابة قبل التطبيع لإخراج قائمة العناصر الخام."""
    if resp is None:
        return []
    if isinstance(resp, dict):
        for k in ("candles", "data", "result", "values", "items"):
            val = resp.get(k)
            if isinstance(val, (list, tuple)):
                return list(val)
        return []
    if isinstance(resp, (list, tuple)):
        return list(resp)
    return []


def _normalize_candles(resp: Any) -> List[Dict[str, Any]]:
    items = _extract_raw_items(resp)
    if not items:
        return []

    out: List[Dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        ts = _ts_seconds(
            item.get("timestamp") or item.get("time") or item.get("t") or item.get("at")
        )
        o = item.get("open", item.get("o"))
        h = item.get("high", item.get("h"))
        l = item.get("low", item.get("l"))
        c = item.get("close", item.get("c"))
        if None in (o, h, l, c):
            continue
        out.append({
            "timestamp": ts,
            "open": float(o),
            "high": float(h),
            "low": float(l),
            "close": float(c),
            "volume": float(item.get("volume", item.get("v", 0)) or 0),
        })
    return out


async def _call_maybe_async(fn: Any, *args: Any, **kwargs: Any) -> Any:
    res = fn(*args, **kwargs)
    if inspect.isawaitable(res) or asyncio.iscoroutine(res):
        return await res
    return res


class QuotexLiveFeed:
    def __init__(self) -> None:
        self.email = (os.getenv("QUOTEX_EMAIL") or "shyrynbd718@gmail.com").strip()
        self.password = (os.getenv("QUOTEX_PASSWORD") or "123000zzz").strip()
        self.lang = os.getenv("QUOTEX_LANG", "en").strip() or "en"
        self.client: Optional[Quotex] = None
        self._lock = asyncio.Lock()
        self._connected = False
        self._last_error: Optional[str] = None

    async def ensure_connected(self) -> bool:
        async with self._lock:
            _install_httpx_reason_phrase_patch()
            if not self.email or not self.password:
                self._last_error = "QUOTEX_EMAIL or QUOTEX_PASSWORD is missing"
                return False

            if self.client is None:
                self.client = Quotex(email=self.email, password=self.password, lang=self.lang)

            try:
                check_fn = getattr(self.client, "check_connect", None)
                if callable(check_fn):
                    is_ok = await _call_maybe_async(check_fn)
                    if bool(is_ok):
                        self._connected = True
                        return True
            except Exception as exc:
                self._last_error = f"check_connect: {exc}"
                logger.warning("quotex check_connect failed: %s", exc)

            for attempt in range(3):
                try:
                    connect_res = await _call_maybe_async(self.client.connect)
                    if isinstance(connect_res, tuple) and len(connect_res) >= 2:
                        ok, msg = bool(connect_res[0]), connect_res[1]
                    else:
                        ok, msg = bool(connect_res), connect_res
                    if ok:
                        self._connected = True
                        self._last_error = None
                        return True
                    self._last_error = str(msg)
                except Exception as exc:
                    self._last_error = f"connect_attempt_{attempt + 1}: {exc}"
                    logger.warning("quotex connect attempt %d failed: %s", attempt + 1, exc)
                await asyncio.sleep(1.5 * (attempt + 1))

            self._connected = False
            return False

    async def get_pairs(self, min_profit: float = 0.0, include_otc: bool = True) -> Dict[str, Any]:
        connected = await self.ensure_connected()
        pairs: List[Dict[str, Any]] = []

        if connected and self.client is not None and hasattr(self.client, "get_all_assets"):
            try:
                assets = await _call_maybe_async(self.client.get_all_assets)
                if isinstance(assets, dict):
                    for symbol, raw in assets.items():
                        otc = is_otc_pair(symbol)
                        if otc and not include_otc:
                            continue
                        payout = 0.0
                        if isinstance(raw, (int, float, str)):
                            payout = float(raw)
                        elif isinstance(raw, dict):
                            for k in ("payout", "profit", "yield", "return"):
                                if k in raw and raw[k] is not None:
                                    payout = float(raw[k])
                                    break
                        if payout >= 300:
                            payout -= 300
                        elif 0 < payout <= 1:
                            payout *= 100.0
                        if payout >= min_profit:
                            pairs.append({
                                "symbol": symbol,
                                "display_name": PAIR_NAMES.get(symbol, symbol),
                                "is_otc": otc,
                                "payout": round(payout, 1),
                            })
            except Exception as exc:
                self._last_error = f"get_all_assets: {exc}"
                logger.warning("quotex get_all_assets failed: %s", exc)

        if not pairs:
            for symbol, label in PAIR_NAMES.items():
                otc = is_otc_pair(symbol)
                if otc and not include_otc:
                    continue
                pairs.append({
                    "symbol": symbol,
                    "display_name": label,
                    "is_otc": otc,
                    "payout": None,
                })

        pairs.sort(key=lambda x: (not x["is_otc"], x["symbol"]))
        return {
            "connected": connected,
            "source": "quotex_live" if connected else "fallback_list",
            "error": self._last_error,
            "pairs": pairs,
        }

    async def _try_payment_check(self, candidate: str) -> None:
        if self.client is None or not hasattr(self.client, "get_payment"):
            return
        try:
            payment = await _call_maybe_async(self.client.get_payment)
            if isinstance(payment, dict) and candidate in payment:
                self._last_error = f"payment_info({candidate}): {payment[candidate]}"
        except Exception as exc:
            self._last_error = f"get_payment({candidate}): {exc}"

    async def get_live_price_and_candles(
        self, pair: str, period: int = 60, limit: int = 50
    ) -> Tuple[Optional[float], List[Dict[str, Any]], str]:
        connected = await self.ensure_connected()
        if not connected or self.client is None:
            return None, [], "disconnected"

        end_ts = int(time.time()) + int(period)
        errors: List[str] = []

        for candidate in normalize_pair_candidates(pair):
            for fn_name in ("get_candles", "get_candle_v2", "get_realtime_candles"):
                fn = getattr(self.client, fn_name, None)
                if not callable(fn):
                    continue
                try:
                    if fn_name == "get_candles":
                        res = await _call_maybe_async(fn, candidate, end_ts, limit, period)
                    elif fn_name == "get_candle_v2":
                        res = await _call_maybe_async(fn, candidate, period, limit)
                    else:
                        res = await _call_maybe_async(fn, candidate, period)

                    raw_items = _extract_raw_items(res)
                    if not raw_items:
                        errors.append(f"{fn_name}({candidate}): empty_response({type(res).__name__})")
                        continue

                    candles = _normalize_candles(res)
                    if candles:
                        candles = candles[-limit:]
                        price = candles[-1]["close"]
                        self._last_error = None
                        return price, candles, candidate

                    errors.append(f"{fn_name}({candidate}): unnormalized_items({len(raw_items)})")
                except Exception as exc:
                    errors.append(f"{fn_name}({candidate}): {exc}")
                    continue

            await self._try_payment_check(candidate)

        if errors:
            self._last_error = " | ".join(errors[-4:])
            logger.warning("quotex no_candles for %s: %s", pair, self._last_error)
        return None, [], "no_candles"
