--- a/main.py
+++ b/main.py
@@ -678,4 +678,88 @@
 
     return "WAIT", "استراتيجية غير معروفة.", 0
+
+def explain_confirmed_signal(closed_df, symbol, strategy_id, signal):
+    """شرح نتيجة مؤكدة من الشموع نفسها، دون إعادة تقييم الإشارة أو تعديل التجميد."""
+    c = closed_df.iloc[-1]
+    prev = closed_df.iloc[-2]
+    is_call = signal == "CALL"
+    dec = get_price_decimals(symbol)
+    close_p = safe_float(c["close"])
+    open_p = safe_float(c["open"])
+    ema = safe_float(c["ema200"], close_p)
+    r14 = safe_float(c["rsi"], 50.0)
+    r7 = safe_float(c["rsi7"], 50.0)
+    adx = safe_float(c["adx"], 50.0)
+    low15 = safe_float(c["bb_lower"], close_p)
+    high15 = safe_float(c["bb_upper"], close_p)
+    side = "فوق" if is_call else "تحت"
+    end = "السفلي" if is_call else "العلوي"
+    candle = "هابطة" if is_call else "صاعدة"
+    reversal = "ارتداد صعودي (CALL)" if is_call else "ارتداد هبوطي (PUT)"
+    close_txt = f"إغلاق الشمعة ({close_p:.{dec}f})"
+
+    if strategy_id == "1":
+        band = low15 if is_call else high15
+        rsi_limit = "42 أو أقل" if is_call else "58 أو أكثر"
+        band_relation = "عند أو تحت" if is_call else "عند أو فوق"
+        atr = safe_float(c["atr"], 0.0)
+        body = abs(close_p - open_p)
+        body_text = (f"جسم الشمعة يعادل {body / atr:.3f} من ATR (الحد 2.2)" if atr > 0.0
+                     else "شرط حجم جسم الشمعة لا يقيّد الإشارة عندما تكون قيمة ATR صفراً أو أقل")
+        return (f"{close_txt} {band_relation} حد بولينجر {end} BB(15, 2.0) ({band:.{dec}f}) "
+                f"وظل {side} EMA200 ({ema:.{dec}f}). RSI14 = {r14:.2f} (المطلوب {rsi_limit})، "
+                f"و{body_text}. هذه الشروط تدعم {reversal} باتجاه فلتر المتوسط.")
+
+    if strategy_id == "2":
+        band_col = "bb20_lower" if is_call else "bb20_upper"
+        band = safe_float(c[band_col], low15 if is_call else high15)
+        rsi_limit = "أقل من 22" if is_call else "أعلى من 78"
+        band_side = "تحت" if is_call else "فوق"
+        return (f"الشمعة {candle} (الافتتاح {open_p:.{dec}f})، و{close_txt} {band_side} حد بولينجر {end} "
+                f"BB(20, 2.0) ({band:.{dec}f}). RSI7 = {r7:.2f} (المطلوب {rsi_limit})، "
+                f"وADX = {adx:.2f} (أقل من 27)، والزوج ليس من أزواج الين. "
+                f"خروج السعر مع التشبّع واجتياز فلتر قوة الاتجاه يدعم {reversal} عكس حركة الشمعة.")
+
+    if strategy_id == "3":
+        band = low15 if is_call else high15
+        rsi_limit = "30 أو أقل" if is_call else "70 أو أكثر"
+        band_relation = "عند أو تحت" if is_call else "عند أو فوق"
+        return (f"{close_txt} {band_relation} حد بولينجر {end} BB(15, 2.0) ({band:.{dec}f})، "
+                f"وRSI14 = {r14:.2f} (المطلوب {rsi_limit}). ADX = {adx:.2f} (أقل من 27)، "
+                f"والزوج ليس من أزواج الين. التشبّع عند الحد مع اجتياز فلتر قوة الاتجاه يدعم {reversal}.")
+
+    if strategy_id == "4":
+        z = safe_float(c["zscore20"], 0.0)
+        z_limit = "−2 أو أقل" if is_call else "+2 أو أكثر"
+        rsi_limit = "32 أو أقل" if is_call else "68 أو أكثر"
+        return (f"الشمعة {candle} (الافتتاح {open_p:.{dec}f}، الإغلاق {close_p:.{dec}f}). "
+                f"Z-Score(20) = {z:.3f} (المطلوب {z_limit})، وRSI14 = {r14:.2f} (المطلوب {rsi_limit})، "
+                f"وADX = {adx:.2f} (أقل من 28). بُعد الإغلاق عن المتوسط مع التشبّع "
+                f"واجتياز فلتر قوة الاتجاه يدعم {reversal} عكس حركة الشمعة.")
+
+    if strategy_id == "5":
+        k_prev = safe_float(prev["stoch_k"], 50.0)
+        d_prev = safe_float(prev["stoch_d"], 50.0)
+        k = safe_float(c["stoch_k"], 50.0)
+        d = safe_float(c["stoch_d"], 50.0)
+        cross = "صعودي" if is_call else "هبوطي"
+        k_limit = "أقل من 10" if is_call else "أعلى من 90"
+        return (f"{close_txt} {side} EMA200 ({ema:.{dec}f}). حصل تقاطع {cross} لـ Stochastic(9, 5): "
+                f"في الشمعة السابقة K = {k_prev:.2f} وD = {d_prev:.2f}، "
+                f"وفي الشمعة الأخيرة K = {k:.2f} وD = {d:.2f}؛ وظل K {k_limit}. "
+                f"التقاطع في منطقة التشبّع وباتجاه فلتر المتوسط يدعم {reversal}.")
+
+    if strategy_id == "6":
+        band_col = "bb_lower_23" if is_call else "bb_upper_23"
+        band = safe_float(c[band_col], low15 if is_call else high15)
+        pip_size = 0.01 if "JPY" in symbol.upper() else 0.0001
+        distance = ((band - close_p) if is_call else (close_p - band)) / pip_size
+        return (f"{close_txt} تجاوز حد بولينجر {end} BB(15, 2.3) ({band:.{dec}f}) "
+                f"بمسافة {distance:.2f} نقطة (المطلوب نقطة واحدة على الأقل)، وظل {side} EMA200 ({ema:.{dec}f}). "
+                f"فلتر التجميد لم يمنع الإشارة؛ إعادة قراءة الشمعة نفسها مسموحة. "
+                f"تجاوز الحد مع بقاء السعر على جهة المتوسط المطلوبة يدعم {reversal}.")
+
+    return ""
+
 
 def get_bb_columns_for_strategy(strategy_id):
@@ -766,4 +850,5 @@
             "signal": "WAIT",
             "reason": "بيانات الشموع المغلقة غير كافية لحساب المؤشرات (أقل من 201 شمعة).",
+            "explanation": "",
             "confidence": 0,
             "matched_strategy_id": active_sid,
@@ -782,4 +867,5 @@
     c = closed_df.iloc[-1]
     matched_id = active_sid
+    explanation = ""
 
     if is_stale:
@@ -828,4 +914,16 @@
             else:
                 signal_strat_name = STRATEGY_META[matched_id]["name"]
+            lead = STRATEGY_META[matched_id]["name"]
+            explanation = (f"الفحص الشامل ({tf}): اختار {lead} بأعلى درجة ثقة قبل التوافق "
+                           f"({max(conf for _, _, _, conf in matched_hits)}%). "
+                           "عند التعادل تُختار أول استراتيجية حسب ترتيب الفحص. "
+                           + explain_confirmed_signal(closed_df, symbol, matched_id, signal))
+            if len(same_dir_ids) > 1:
+                agreeing = [sid for sid in same_dir_ids if sid != matched_id]
+                explanation += (f" توافق الاتجاه: رفع النظام الدرجة بمقدار 3 نقاط بحد أقصى 82% "
+                                f"(النتيجة {confidence}%).")
+                explanation += "\n" + "\n".join(STRATEGY_META[sid]["name"] + ": " +
+                                        explain_confirmed_signal(closed_df, symbol, sid, signal)
+                                        for sid in agreeing)
             snap_id = matched_id
         else:
@@ -838,4 +936,6 @@
         bb_u_col, bb_l_col = get_bb_columns_for_strategy(strategy_id)
         snap_id = strategy_id
+        if signal in ("CALL", "PUT"):
+            explanation = explain_confirmed_signal(closed_df, symbol, strategy_id, signal)
 
     resistances, supports, fib_levels = detect_sr_and_fib(closed_df, symbol, strategy_id=matched_id, timeframe=tf)
@@ -845,4 +945,5 @@
         "signal": signal,
         "reason": reason,
+        "explanation": explanation,
         "confidence": int(confidence),
         "matched_strategy_id": matched_id,
@@ -1039,4 +1140,5 @@
                     "confidence": res["confidence"],
                     "reason": res["reason"],
+                    "explanation": res["explanation"],
                     "price": res["live_price"],
                     "strategy_id": res.get("signal_strategy_id", ""),
