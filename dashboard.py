"""Dashboard adapter. main.py remains the byte-identical reviewed V3 engine."""
from concurrent.futures import ThreadPoolExecutor, as_completed
import datetime
import time
from fastapi import Query
import main as engine

app = engine.app


def strategy_ids(sid):
    return tuple(engine.STRATEGY_META) if sid == '0' else (sid,)


def snapshot(pair, tf, bucket):
    if engine.expected_closed_open_ts(time.time(), engine.TIMEFRAME_SECONDS[tf]) != bucket:
        return None, None, engine.SCAN_ROLLOVER_REASON
    raw, error, stale = engine.fetch_candles(pair, timeframe=tf, outputsize=260, allow_stale=False)
    if error or raw is None:
        return None, None, error or 'تعذر جلب البيانات.'
    closed, price, rolled = engine._prepare_candles(raw, tf)
    if stale or rolled or closed.empty:
        return None, None, engine.LATE_CANDLE_REASON
    if int(closed['open_ts'].iloc[-1]) != bucket:
        return None, None, engine.SCAN_ROLLOVER_REASON
    if len(closed) < engine.MIN_CLOSED_CANDLES:
        return None, None, 'شموع مغلقة غير كافية.'
    return engine.calculate_indicators(closed), price, None


def evaluate_all(df, pair, tf, ids, now):
    output = []
    for sid in ids:
        signal, reason, confidence = engine.evaluate_single_strategy(df, pair, sid, tf, now_dt=now)
        output.append(dict(symbol=pair, timeframe=tf, strategy_id=sid,
                           strategy_name=engine.STRATEGY_META[sid]['name'], signal=signal,
                           reason=reason, confidence=confidence, expiry=engine.get_expiry_label(sid,tf)))
    return output


def same_bucket(tf, bucket):
    return engine.expected_closed_open_ts(time.time(), engine.TIMEFRAME_SECONDS[tf]) == bucket


@app.get('/api/dashboard/analyze')
def analyze(symbol: str=Query('AUD/JPY'), strategy: str=Query('0'), timeframe: str=Query('5M')):
    pair, sid, tf=engine.normalize_symbol(symbol), engine.normalize_strategy(strategy), engine.normalize_timeframe(timeframe)
    if pair not in engine.PAIRS_19:
        return dict(ok=False,error='زوج غير مدعوم.')
    bucket=engine.expected_closed_open_ts(time.time(),engine.TIMEFRAME_SECONDS[tf])
    df, price, error=snapshot(pair,tf,bucket)
    if error:
        return dict(ok=False,error=error)
    now=datetime.datetime.now(engine.DISPLAY_TZ)
    active, gaza, _=engine.check_trading_hours(now)
    results=evaluate_all(df,pair,tf,strategy_ids(sid),now)
    priority = ['4','1','3','2','6','5']
    by_id={x['strategy_id']:x for x in results}
    preferred=next((by_id[k] for k in priority if k in by_id and by_id[k]['signal'] in ('CALL','PUT')), None)
    selected=preferred or by_id.get('4' if tf=='5M' else '5' if tf=='1H' else '1') or results[0]
    chart_sid=selected['strategy_id']
    upper, lower=engine.get_bb_columns_for_strategy(chart_sid)
    resistance,support,fib=engine.detect_sr_and_fib(df,pair,chart_sid,tf)
    dec=engine.get_price_decimals(pair)
    row=df.iloc[-1]
    candles=[dict(ts=int(r['open_ts']),open=float(r['open']),high=float(r['high']),low=float(r['low']),close=float(r['close']),bb_upper=engine.safe_round(r[upper],dec),bb_lower=engine.safe_round(r[lower],dec),ema200=engine.safe_round(r['ema200'],dec)) for r in df.to_dict(orient='records')]
    if not same_bucket(tf,bucket):
        return dict(ok=False,error=engine.SCAN_ROLLOVER_REASON)
    return dict(ok=True,symbol=pair,timeframe=tf,candles=candles,results=results,analysis=dict(
        signal=selected['signal'],reason=selected['reason'],confidence=selected['confidence'],
        signal_strategy_name=selected['strategy_name'],signal_expiry=selected['expiry'],
        trading_hours_active=active,gaza_time=gaza,live_price=engine.safe_round(price,dec),
        resistances=resistance,supports=support,fib=fib,
        strategy_indicators=engine.build_strategy_indicators_snapshot(row,chart_sid,tf,dec)))


def _scan_worker(pair, tf, bucket, ids, now):
    df, _, error=snapshot(pair,tf,bucket)
    if error:
        return pair, [], error
    if not same_bucket(tf,bucket):
        return pair, [], engine.SCAN_ROLLOVER_REASON
    return pair, evaluate_all(df,pair,tf,ids,now), None


def _scan(tf,bucket,ids,now):
    errors=[]
    results=[]
    valid_count=0
    with ThreadPoolExecutor(max_workers=engine.MAX_UPSTREAM_IN_FLIGHT) as pool:
        futures={pool.submit(_scan_worker,pair,tf,bucket,ids,now):pair for pair in engine.PAIRS_19}
        for f in as_completed(futures):
            pair=futures[f]
            try:
                _, verdicts, error=f.result()
            except Exception:
                engine.logger.error('Unexpected dashboard scan failure for pair %s',pair)
                verdicts, error=[], 'تعذر تحليل هذا الزوج.'
            if error:
                errors.append(dict(symbol=pair,error=error))
            else:
                valid_count+=1
                results.extend(verdicts)
    return sorted(results,key=lambda r:(r['symbol'],r['strategy_id'])), sorted(errors,key=lambda x:x['symbol']), valid_count


@app.get('/api/dashboard/scan')
def scan(strategy: str=Query('0'), timeframe:str=Query('5M'),mode:str=Query('manual')):
    sid, tf=engine.normalize_strategy(strategy),engine.normalize_timeframe(timeframe)
    total=len(engine.PAIRS_19)
    now=datetime.datetime.now(engine.DISPLAY_TZ)
    active,gaza,note=engine.check_trading_hours(now)
    base=dict(ok=True,mode=mode,timeframe=tf,gaza_time=gaza,outside_hours=not active,
              scanned=0,total=total,confirmed=[],results=[],errors=[])
    if mode=='auto' and not engine.check_autopilot_state()[0]:
        return dict(ok=False,auto_stopped=True,error='الرادار التلقائي غير نشط.')
    if not active:
        return dict(base,note=note)
    bucket=engine.expected_closed_open_ts(time.time(),engine.TIMEFRAME_SECONDS[tf])
    scanned=engine.scan_flights.run(('dashboard',sid,tf,bucket), lambda:_scan(tf,bucket,strategy_ids(sid),now))
    if not same_bucket(tf,bucket):
        return dict(base,note=engine.SCAN_ROLLOVER_REASON)
    if scanned is None:
        return dict(base,note=engine.SCAN_BUSY_REASON)
    results, errors, valid_count=scanned
    confirmed=sorted((x for x in results if x['signal'] in ('CALL','PUT')),key=lambda r:(-r['confidence'],r['symbol'],r['strategy_id']))
    return dict(base,confirmed=confirmed,results=results,errors=errors,scanned=valid_count)
