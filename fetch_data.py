#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
A股历史新高股票筛选器
Step 1: 获取所有A股月K线历史最高价
Step 2: 获取当日实时数据，比较是否创新高
Step 3: 对创新高的股票获取日K线，计算各项指标
"""

import json
import os
import re
import time
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed
from easyquotation import helpers

# --- Config ---
_DIR = os.path.dirname(os.path.abspath(__file__))
CACHE_FILE = os.path.join(_DIR, 'historical_highs.json')
RESULT_FILE = os.path.join(_DIR, 'new_high_stocks.json')
MAX_WORKERS = 30
TIMEOUT = 8

# Increase default connection pool size to avoid "Connection pool is full" warnings
# Also patch the global default adapter so third-party libs (easyquotation) benefit
_adapter = HTTPAdapter(pool_connections=50, pool_maxsize=50)
requests_session = requests.Session()
requests_session.mount('https://', _adapter)
requests_session.mount('http://', _adapter)

# Patch requests.Session default so easyquotation etc. also use larger pool
_orig_session_init = requests.Session.__init__
def _patched_session_init(self, *args, **kwargs):
    _orig_session_init(self, *args, **kwargs)
    self.mount('https://', HTTPAdapter(pool_connections=50, pool_maxsize=50))
    self.mount('http://', HTTPAdapter(pool_connections=50, pool_maxsize=50))
requests.Session.__init__ = _patched_session_init

# --- Module-level cache for stock code updates ---
_last_code_update_date = None


def _is_trading_session():
    """Check if current time falls within A-share trading session.
    Returns True only during active trading hours on a trading day.
    After 15:05, returns False so we use daily-kline fallback (which is
    equivalent to real-time data after close, and avoids edge-case issues).
    """
    from datetime import datetime, timezone, timedelta, time as dt_time
    CST = timezone(timedelta(hours=8))
    now = datetime.now(CST)
    if now.weekday() >= 5:
        return False
    t = now.time()
    return dt_time(9, 15) <= t <= dt_time(15, 5)

# --- Step 0: Get all A-share stock codes ---
def get_all_codes():
    """Get all A-share codes, categorized by board.
    Uses broad prefix matching to be future-proof for new code ranges.
    """
    global _last_code_update_date
    from datetime import date
    today = date.today()
    if _last_code_update_date != today:
        helpers.update_stock_codes()
        _last_code_update_date = today
    else:
        print("  Stock codes already updated today, skipping.")
    codes = helpers.get_stock_codes()
    result = []
    for c in codes:
        if not c.isdigit() or len(c) != 6:
            continue  # Skip index codes (sh000xxx, zzxxxx, etc.)
        if c.startswith('6'):
            # 上交所: 68xxxx=科创板, 其余=主板
            board = '科创板' if c.startswith('68') else '主板'
            result.append(('sh', c, board))
        elif c.startswith(('0', '1')):
            # 深交所主板: 000/001/002/003... 及未来可能的1开头
            result.append(('sz', c, '主板'))
        elif c.startswith('3'):
            # 深交所创业板: 300/301/302...
            result.append(('sz', c, '创业板'))
        elif c.startswith(('4', '8', '9')):
            # 北交所: 腾讯接口不支持大部分北交所股票的K线数据，跳过
            continue
        else:
            print(f"  [WARN] 未识别的股票代码: {c}")
    return result

# --- Step 1: Fetch monthly kline to get historical high ---
def fetch_monthly_kline(prefix, code, retries=2):
    """Fetch monthly kline for a stock.
    Returns dict with both full ATH and ATH excluding current month.
    """
    symbol = f'{prefix}{code}'
    url = f'https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={symbol},month,,,800,qfq'
    for attempt in range(retries):
        try:
            r = requests_session.get(url, timeout=TIMEOUT)
            data = json.loads(r.text)
            stock_data = (data.get('data') or {}).get(symbol, {})
            klines = stock_data.get('qfqmonth') or stock_data.get('month')
            if not klines or len(klines) < 2:
                return None

            ipo_date = klines[0][0]
            first_open = float(klines[0][1])

            # Scan all bars for full ATH and low
            all_time_high = -999999
            high_date = ''
            all_time_low = 999999
            low_date = ''
            for k in klines:
                try:
                    h = float(k[3])
                    l = float(k[4])
                    if h > all_time_high:
                        all_time_high = h
                        high_date = k[0]
                    if l < all_time_low:
                        all_time_low = l
                        low_date = k[0]
                except (ValueError, IndexError):
                    continue

            # Scan excluding current month (last bar) for pre-month ATH
            ath_excl_current = -999999
            ath_excl_date = ''
            for k in klines[:-1]:
                try:
                    h = float(k[3])
                    if h > ath_excl_current:
                        ath_excl_current = h
                        ath_excl_date = k[0]
                except (ValueError, IndexError):
                    continue

            return {
                'code': code,
                'prefix': prefix,
                'all_time_high': all_time_high,
                'high_date': high_date,
                'ath_excl_current_month': ath_excl_current,
                'ath_excl_current_month_date': ath_excl_date,
                'all_time_low': all_time_low,
                'low_date': low_date,
                'ipo_date': ipo_date,
                'first_open': first_open,
                'month_count': len(klines)
            }
        except Exception as e:
            if attempt < retries - 1:
                time.sleep(0.3)
    return None

def fetch_all_historical_highs(stock_list):
    """Fetch historical highs for all stocks using monthly klines"""
    # Check cache for incremental mode
    cached = {}
    if os.path.exists(CACHE_FILE):
        with open(CACHE_FILE, 'r') as f:
            cached = json.load(f)
        print(f"Loaded {len(cached)} cached entries")

    results = dict(cached)
    to_fetch = [(p, c, b) for p, c, b in stock_list if c not in cached]

    if not to_fetch:
        print("All stocks cached, skipping full fetch")
        return results

    print(f"Fetching monthly klines for {len(to_fetch)} stocks...")
    done = 0
    total = len(to_fetch)

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {}
        for prefix, code, board in to_fetch:
            f = executor.submit(fetch_monthly_kline, prefix, code)
            futures[f] = (code, board)

        for future in as_completed(futures):
            code, board = futures[future]
            done += 1
            if done % 200 == 0:
                print(f"  Progress: {done}/{total}")
            try:
                res = future.result()
                if res:
                    res['board'] = board
                    results[code] = res
            except Exception:
                pass

    # Save cache
    with open(CACHE_FILE, 'w') as f:
        json.dump(results, f, ensure_ascii=False)
    print(f"Cached {len(results)} stocks to {CACHE_FILE}")

    return results

# --- Step 2: Get real-time data using easyquotation tencent ---
def get_realtime_data(stock_list):
    """Get real-time quotes for all stocks"""
    import easyquotation
    q = easyquotation.use('tencent')

    codes = [c for _, c, _ in stock_list]
    print(f"Fetching real-time data for {len(codes)} stocks...")
    data = q.real(codes)
    print(f"Got real-time data for {len(data)} stocks")
    return data

# --- Step 3: Fetch daily kline for new-high stocks ---
def fetch_daily_kline(prefix, code, days=60):
    """Fetch daily kline, return list of [date, open, close, high, low, volume, ...]"""
    symbol = f'{prefix}{code}'
    url = f'https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={symbol},day,,,{days},qfq'
    try:
        r = requests_session.get(url, timeout=TIMEOUT)
        data = json.loads(r.text)
        stock_data = (data.get('data') or {}).get(symbol, {})
        klines = stock_data.get('qfqday') or stock_data.get('day')
        return klines
    except Exception:
        return None

# --- Step 4: Find new-high stocks and calculate metrics ---
def find_new_high_stocks(historical, realtime, stock_list, offline_mode=False):
    """Find stocks that hit all-time high today.
    Two-pass approach:
      Pass 1: Use cached ATH for quick filtering (candidates)
      Pass 2: Re-fetch monthly klines for candidates to verify & update cache

    When offline_mode=True (non-trading session), the realtime data from
    easyquotation is stale (= last trading day).  In that case, daily kline's
    LAST bar is the reference day; we exclude it from ATH calculation so the
    comparison today_high > true_ath can succeed.
    """
    board_map = {c: b for _, c, b in stock_list}
    prefix_map = {c: p for p, c, _ in stock_list}

    # --- Pass 1: Quick filter using cached ATH ---
    candidates = []
    for code, rt in realtime.items():
        if code not in historical:
            continue

        hist = historical[code]
        name = rt.get('name', '')

        # Exclude new stocks (IPO < 3 months, less than 3 monthly bars)
        if hist.get('month_count', 0) < 4:
            continue

        today_high = rt.get('high', 0)
        if today_high <= 0:
            continue

        prev_ath = hist.get('all_time_high', 0)

        # Use cached ATH as initial filter (>= because cache may include today's high)
        if today_high >= prev_ath:
            candidates.append((code, rt, hist))

    if not candidates:
        return []

    # --- Pass 2: Re-fetch monthly + daily klines to verify ---
    # Monthly kline (exclude current month) + Daily kline (exclude today) = true ATH before today
    print(f"  Pass 1: {len(candidates)} candidates from cache, verifying with fresh klines...")

    # Load cache for updating
    cached = {}
    if os.path.exists(CACHE_FILE):
        with open(CACHE_FILE, 'r') as f:
            cached = json.load(f)

    from datetime import date
    today_str = date.today().strftime('%Y-%m-%d')

    # If caller didn't explicitly set offline_mode, auto-detect:
    # fetch a reference stock's daily kline and check if last bar = today.
    # This handles holidays (weekday but market closed) automatically.
    if not offline_mode:
        ref_klines = fetch_daily_kline('sh', '000001', days=5)
        if ref_klines and ref_klines[-1][0] < today_str:
            offline_mode = True
            print(f"  Auto-detected offline: last kline date={ref_klines[-1][0]}, today={today_str}")
        elif not ref_klines:
            print("  Warning: could not fetch reference kline for auto-detection")

    def verify_stock(item):
        code, rt, hist = item
        prefix = prefix_map.get(code, hist.get('prefix', 'sz'))

        # 1) Monthly kline (one request, returns both full ATH and excl-current-month ATH)
        fresh = fetch_monthly_kline(prefix, code)

        # 2) Daily kline for recent 30 days → fill current month gap
        daily_ath = 0
        daily_ath_date = ''
        daily_klines = fetch_daily_kline(prefix, code, days=30)
        if daily_klines:
            if offline_mode:
                # Non-trading session: last bar IS our reference day.
                # Exclude it so we compare its high against the ATH before it.
                bars_to_scan = daily_klines[:-1]
            else:
                # Trading session: exclude today's bar by date string.
                bars_to_scan = [k for k in daily_klines if k[0] < today_str]

            for k in bars_to_scan:
                try:
                    h = float(k[3])
                    if h > daily_ath:
                        daily_ath = h
                        daily_ath_date = k[0]
                except (ValueError, IndexError):
                    continue

        return code, rt, hist, fresh, daily_ath, daily_ath_date

    verified_results = {}
    with ThreadPoolExecutor(max_workers=20) as executor:
        futures = [executor.submit(verify_stock, c) for c in candidates]
        for f in as_completed(futures):
            try:
                code, rt, hist, fresh, daily_ath, daily_ath_date = f.result()
                verified_results[code] = (rt, hist, fresh, daily_ath, daily_ath_date)
            except:
                pass

    new_highs = []
    cache_updated = False
    for code, (rt, hist, fresh, daily_ath, daily_ath_date) in verified_results.items():
        if fresh:
            monthly_ath = fresh['ath_excl_current_month']
            monthly_ath_date = fresh['ath_excl_current_month_date']
            all_time_low = fresh['all_time_low']
            low_date = fresh['low_date']
            ipo_date = fresh['ipo_date']
            first_open = fresh['first_open']
            # Update cache with full data (including current month)
            fresh['board'] = board_map.get(code, hist.get('board', ''))
            cached[code] = fresh
            cache_updated = True
        else:
            monthly_ath = hist.get('all_time_high', 0)
            monthly_ath_date = hist.get('high_date', '')
            all_time_low = hist.get('all_time_low', 0)
            low_date = hist.get('low_date', '')
            ipo_date = hist.get('ipo_date', '')
            first_open = hist.get('first_open', 0)

        # True ATH before today = max(monthly ATH excluding current month, daily ATH excluding today)
        if daily_ath > monthly_ath:
            true_ath = daily_ath
            ath_date = daily_ath_date
        else:
            true_ath = monthly_ath
            ath_date = monthly_ath_date

        today_high = rt.get('high', 0)

        # Verify against true pre-today ATH
        if today_high > true_ath:
            name = rt.get('name', '')
            new_highs.append({
                'code': code,
                'prefix': prefix_map.get(code, 'sz'),
                'name': name,
                'board': board_map.get(code, ''),
                'today_high': today_high,
                'prev_ath': true_ath,
                'prev_ath_date': ath_date,
                'now_price': rt.get('now', 0),
                'close_yesterday': rt.get('close', 0),
                'open': rt.get('open', 0),
                'low': rt.get('low', 0),
                'volume': rt.get('成交量(手)', 0),
                'turnover': rt.get('turnover', 0),
                'pe': rt.get('PE', 0),
                'pb': rt.get('PB', 0),
                'market_cap': rt.get('总市值', 0),
                'float_cap': rt.get('流通市值', 0),
                'amplitude': rt.get('振幅', 0),
                'all_time_low': all_time_low,
                'low_date': low_date,
                'ipo_date': ipo_date,
                'first_open': first_open,
                'change_pct': rt.get('涨跌(%)', 0),
                '_monthly_ath_excl': monthly_ath,
                '_monthly_ath_excl_date': monthly_ath_date,
            })
        else:
            print(f"  [FILTERED] {code} {rt.get('name','')} - cached ATH={hist.get('all_time_high',0):.2f}, "
                  f"fresh ATH={true_ath:.2f}, today_high={today_high:.2f}")

    # Save updated cache
    if cache_updated:
        with open(CACHE_FILE, 'w') as f:
            json.dump(cached, f, ensure_ascii=False)
        print(f"  Cache updated ({len(cached)} stocks)")

    print(f"  Pass 2: {len(new_highs)} verified new-high stocks")
    return new_highs

def prefetch_daily_klines(new_highs, days=250):
    """Pre-fetch daily klines for all new-high stocks in parallel.
    Returns dict {code: klines_list}.
    """
    print(f"Pre-fetching daily klines ({days} days) for {len(new_highs)} stocks...")

    def fetch_one(stock):
        klines = fetch_daily_kline(stock['prefix'], stock['code'], days=days)
        return stock['code'], klines

    cache = {}
    with ThreadPoolExecutor(max_workers=20) as executor:
        futures = [executor.submit(fetch_one, s) for s in new_highs]
        for f in as_completed(futures):
            try:
                code, klines = f.result()
                if klines:
                    cache[code] = klines
            except:
                pass

    print(f"  Pre-fetched daily klines for {len(cache)}/{len(new_highs)} stocks")
    return cache


def _fetch_hfq_monthly(prefix, code):
    """Fetch hfq (backward-adjusted) monthly kline. Returns klines list or None."""
    symbol = f'{prefix}{code}'
    url = f'https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={symbol},month,,,800,hfq'
    try:
        r = requests_session.get(url, timeout=TIMEOUT)
        data = json.loads(r.text)
        stock_data = (data.get('data') or {}).get(symbol, {})
        klines = stock_data.get('hfqmonth') or stock_data.get('month')
        if not klines or len(klines) < 2:
            return None
        return klines
    except Exception as e:
        print(f"  hfq fetch failed for {symbol}: {e}")
        return None


# Per-scan cache so the same stock doesn't get fetched twice in one run
_hfq_cache = {}


def _get_hfq_monthly(prefix, code):
    """Get hfq monthly klines with per-scan caching."""
    key = f'{prefix}{code}'
    if key not in _hfq_cache:
        _hfq_cache[key] = _fetch_hfq_monthly(prefix, code)
    return _hfq_cache[key]


def _gain_from_low_hfq(prefix, code):
    """Compute gain from historical low using hfq data.
    Returns the percentage gain, or None on failure."""
    klines = _get_hfq_monthly(prefix, code)
    if not klines:
        return None
    try:
        min_low = min(float(k[4]) for k in klines)
        current_close = float(klines[-1][2])
        if min_low <= 0 or current_close <= 0:
            return None
        return round((current_close - min_low) / min_low * 100, 2)
    except Exception:
        return None


def _ipo_price_hfq(prefix, code):
    """Get IPO price (first bar open) from hfq data. Returns float or None."""
    klines = _get_hfq_monthly(prefix, code)
    if not klines:
        return None
    try:
        return float(klines[0][1])
    except Exception:
        return None


def calculate_metrics(new_highs, daily_klines_cache=None):
    """For each new-high stock, fetch daily kline and calculate detailed metrics"""
    print(f"Calculating metrics for {len(new_highs)} new-high stocks...")
    if daily_klines_cache is None:
        daily_klines_cache = {}

    def process_stock(stock):
        klines = daily_klines_cache.get(stock['code'])
        if not klines:
            klines = fetch_daily_kline(stock['prefix'], stock['code'], days=120)
        if not klines or len(klines) < 5:
            return stock

        # Parse kline data
        closes = []
        highs = []
        dates = []
        volumes = []
        for k in klines:
            try:
                dates.append(k[0])
                closes.append(float(k[2]))  # close
                highs.append(float(k[3]))   # high
                volumes.append(float(k[5]))
            except (ValueError, IndexError):
                continue

        if len(closes) < 5:
            return stock

        # Current price (last close in kline or realtime)
        current_close = closes[-1]
        today_high = stock['today_high']

        # 1. Pullback from high (新高后回落%)
        pullback_pct = round((today_high - current_close) / today_high * 100, 2)
        stock['pullback_pct'] = pullback_pct

        # 2. Consecutive new high days: from today backwards, find the longest
        #    unbroken streak where every day's high > its preceding day's high.
        #    A day where high < previous day's high breaks the streak, even if the
        #    day after it resumes higher.
        n_h = len(highs)
        # First, mark each day: is this day's high > yesterday's high?
        # Then count backwards from end while all marks are True.
        consecutive_days = 1  # today always counts
        for i in range(n_h - 1, 0, -1):
            # Check: did day i have high > day i-1?
            if highs[i] > highs[i - 1]:
                # Also check: did day i-1 have high > day i-2? (if i-2 exists)
                # We need the streak to be unbroken, so day i-1 must also be part of it
                consecutive_days += 1
            else:
                # Day i's high dropped vs day i-1, streak ends here
                break
        # But the above still has the same issue: it counts day i-1 in the streak
        # even if day i-1's high < day i-2's high.
        # Correct approach: walk backwards, each day in the streak must have
        # high > the day before it.
        consecutive_days = 1
        i = n_h - 1
        while i > 0:
            if highs[i] > highs[i - 1]:
                # day i is higher than day i-1, but is day i-1 also higher than i-2?
                # We include day i-1 in the streak only if it's also > i-2
                if i - 1 == 0 or highs[i - 1] > highs[i - 2]:
                    consecutive_days += 1
                    i -= 1
                else:
                    # day i-1 was a dip (lower than i-2), streak stops at day i
                    break
            else:
                break
        stock['consecutive_new_high_days'] = consecutive_days

        # 3. MA5 deviation
        ma5 = sum(closes[-5:]) / 5
        ma5_deviation = round((current_close - ma5) / ma5 * 100, 2)
        stock['ma5_deviation'] = ma5_deviation
        stock['ma5'] = round(ma5, 2)

        # 4. Next day gain needed to hit new high again
        gap_to_new_high = round((today_high - current_close) / current_close * 100, 2)
        stock['gap_to_new_high'] = gap_to_new_high

        # 5. Next day drop to break MA5
        drop_to_ma5 = round((current_close - ma5) / current_close * 100, 2)
        stock['drop_to_break_ma5'] = drop_to_ma5

        # 6. Gain from all-time low
        atl = stock.get('all_time_low', 0)
        if atl > 0 and atl < 999999:
            gain_from_low = round((current_close - atl) / atl * 100, 2)
            stock['gain_from_low'] = gain_from_low
        elif atl < 0:
            # qfq price went negative due to heavy dividends – use hfq to compute
            gfl = _gain_from_low_hfq(stock.get('prefix', ''), stock.get('code', ''))
            stock['gain_from_low'] = gfl if gfl is not None else 0
        else:
            stock['gain_from_low'] = 0

        # 7. Gain since 2024-09-24 bull market
        # Only calculate if not already set by pre-fetched 924 prices (which is more accurate)
        if 'gain_since_924' not in stock or 'price_at_924' not in stock:
            bull_start_close = None
            for i, d in enumerate(dates):
                if d >= '2024-09-24':
                    bull_start_close = closes[i]
                    break
            if bull_start_close is None and len(closes) > 0:
                bull_start_close = closes[0]
                stock['bull_start_note'] = f'earliest: {dates[0]}'

            if bull_start_close and bull_start_close > 0:
                stock['gain_since_924'] = round((current_close - bull_start_close) / bull_start_close * 100, 2)
                stock['price_at_924'] = bull_start_close
            else:
                stock['gain_since_924'] = 0

        # 8. Real turnover rate (use realtime data)
        # Already have stock['turnover']

        # 9. IPO price approximation (first_open from monthly data)
        fo = stock.get('first_open', 0)
        if fo < 0:
            hfq_price = _ipo_price_hfq(stock.get('prefix', ''), stock.get('code', ''))
            stock['ipo_price'] = hfq_price if hfq_price and hfq_price > 0 else 0
        else:
            stock['ipo_price'] = fo

        # 10. Recent price trend for scoring
        if len(closes) >= 20:
            ma20 = sum(closes[-20:]) / 20
            stock['ma20'] = round(ma20, 2)
            stock['ma20_deviation'] = round((current_close - ma20) / ma20 * 100, 2)

        if len(closes) >= 10:
            ma10 = sum(closes[-10:]) / 10
            stock['ma10'] = round(ma10, 2)

        # Volume ratio (today vs 5-day avg)
        if len(volumes) >= 6:
            avg_vol_5 = sum(volumes[-6:-1]) / 5
            if avg_vol_5 > 0:
                stock['volume_ratio'] = round(volumes[-1] / avg_vol_5, 2)

        # Strength score (composite)
        score = 0
        score += min(consecutive_days * 5, 30)  # Consecutive days: max 30
        score += min(max(0, -pullback_pct) * 2, 10)  # Less pullback = stronger
        if ma5_deviation > 0:
            score += min(ma5_deviation * 2, 15)  # Above MA5
        if stock.get('ma20_deviation', 0) > 0:
            score += min(stock['ma20_deviation'], 20)  # Above MA20
        score += min(stock.get('volume_ratio', 1) * 5, 15)  # Volume expansion
        if stock.get('gain_since_924', 0) > 50:
            score += 10  # Strong bull market performance
        stock['strength_score'] = round(min(score, 100), 1)

        return stock

    with ThreadPoolExecutor(max_workers=20) as executor:
        futures = [executor.submit(process_stock, s) for s in new_highs]
        results = []
        for f in as_completed(futures):
            try:
                results.append(f.result())
            except:
                pass

    return results


def add_extra_metrics(new_highs, daily_klines_cache=None):
    """Add extra metrics: days since prev ATH, MA breaks, consecutive streaks"""
    from datetime import datetime
    print("Calculating extra metrics (ATH streaks, MA breaks)...")
    if daily_klines_cache is None:
        daily_klines_cache = {}

    def process(stock):
        code = stock['code']
        prefix = stock['prefix']

        # Use pre-fetched daily klines (250 days) from cache
        klines = daily_klines_cache.get(code)
        if not klines:
            klines = fetch_daily_kline(prefix, code, days=250)
        if not klines or len(klines) < 5:
            stock.update({'days_since_prev_ath': -1, 'true_consecutive_ath_days': 0,
                          'longest_daily_higher_high': stock.get('consecutive_new_high_days', 0),
                          'broke_ma5_after_ath': False, 'broke_ma10_after_ath': False, 'broke_ma20_after_ath': False})
            return stock

        dates, closes, highs = [], [], []
        for k in klines:
            try:
                dates.append(k[0])
                closes.append(float(k[2]))
                highs.append(float(k[3]))
            except:
                continue

        n = len(highs)
        if n < 5:
            return stock

        # Use pre-stored monthly ATH (from verify step) instead of re-fetching
        prev_ath_from_monthly = stock.get('_monthly_ath_excl', 0)

        # --- A. True consecutive ATH days ---
        # Track running max from prev monthly ATH (before current month)
        running_max = prev_ath_from_monthly if prev_ath_from_monthly > 0 else 0
        ath_day_indices = []
        for i in range(n):
            if highs[i] > running_max:
                running_max = highs[i]
                ath_day_indices.append(i)

        # Count backwards from today: consecutive ATH days
        true_consec = 0
        if ath_day_indices and ath_day_indices[-1] == n - 1:
            true_consec = 1
            for j in range(len(ath_day_indices) - 2, -1, -1):
                if ath_day_indices[j + 1] - ath_day_indices[j] == 1:
                    true_consec += 1
                else:
                    break
        stock['true_consecutive_ath_days'] = true_consec

        # --- B. Days since previous ATH ---
        if len(ath_day_indices) > true_consec:
            prev_idx = ath_day_indices[len(ath_day_indices) - true_consec - 1]
            prev_date_str = dates[prev_idx]
            try:
                today_dt = datetime.strptime(dates[-1], '%Y-%m-%d')
                prev_dt = datetime.strptime(prev_date_str, '%Y-%m-%d')
                stock['days_since_prev_ath'] = (today_dt - prev_dt).days
                stock['prev_ath_date'] = prev_date_str
            except:
                stock['days_since_prev_ath'] = -1
        else:
            # Fallback: use monthly ATH date from verify step
            prev_ath_month = stock.get('_monthly_ath_excl_date', '')
            if prev_ath_month:
                try:
                    today_dt = datetime.strptime(dates[-1], '%Y-%m-%d')
                    prev_dt = datetime.strptime(prev_ath_month, '%Y-%m-%d')
                    stock['days_since_prev_ath'] = (today_dt - prev_dt).days
                    stock['prev_ath_date'] = prev_ath_month
                except:
                    stock['days_since_prev_ath'] = -1
            else:
                stock['days_since_prev_ath'] = -1

        # --- C. Longest consecutive daily higher-high streak ---
        # Each day's high > previous day's high (not necessarily ATH)
        longest = 1
        current = 1
        for i in range(1, n):
            if highs[i] > highs[i - 1]:
                current += 1
                longest = max(longest, current)
            else:
                current = 1
        stock['longest_daily_higher_high'] = longest

        # --- D. After previous ATH, did price break below MA5/10/20? ---
        broke_ma5 = False
        broke_ma10 = False
        broke_ma20 = False

        if len(ath_day_indices) > true_consec:
            check_start = ath_day_indices[len(ath_day_indices) - true_consec - 1] + 1
            check_end = ath_day_indices[len(ath_day_indices) - true_consec] if true_consec > 0 else n
            for i in range(check_start, check_end):
                if i >= 4:
                    ma5_i = sum(closes[i - 4:i + 1]) / 5
                    if closes[i] < ma5_i:
                        broke_ma5 = True
                if i >= 9:
                    ma10_i = sum(closes[i - 9:i + 1]) / 10
                    if closes[i] < ma10_i:
                        broke_ma10 = True
                if i >= 19:
                    ma20_i = sum(closes[i - 19:i + 1]) / 20
                    if closes[i] < ma20_i:
                        broke_ma20 = True

        stock['broke_ma5_after_ath'] = broke_ma5
        stock['broke_ma10_after_ath'] = broke_ma10
        stock['broke_ma20_after_ath'] = broke_ma20

        return stock

    with ThreadPoolExecutor(max_workers=14) as executor:
        futures = [executor.submit(process, s) for s in new_highs]
        results = []
        for f in as_completed(futures):
            try:
                results.append(f.result())
            except:
                pass
    return results

# --- Step 6: Fetch industry & concept from Eastmoney ---
# Non-meaningful board tags to filter out (adapted for THS naming conventions)
BOARD_BLACKLIST = {
    # --- 交易通道 / 指数成分 ---
    '融资融券', '深股通', '沪股通', '港股通', '富时罗素', '标准普尔', 'MSCI中国',
    'HS300_', '上证180_', '上证50_', '科创50', '北证50',
    '沪深300', '中证500', '中证1000', '中证2000', '创业板综', '深成500', '深证100R',
    # --- THS specific index / misc (883xxx) ---
    '同花顺全A(沪深)', '同花顺全A(沪深京)', '同花顺情绪指数',
    '上证180', '上证50', '沪深300成份',
    # --- 盘面/时效标签 ---
    '最近多板', '东方财富热股', '昨日高振幅', '昨日涨停', '昨日连板',
    '昨日触板', '今日热门', '近期热门', '近端次新', '百元股',
    '昨日涨停_连板', '强势股', '超跌', '反包',
    '昨日打板表现', '昨日打首板表现', '昨日非ST打板', '昨日非ST炸板',
    '昨日炸板股', '近期新高', '近期强势', '百日新高', '创历史新高',
    '龙虎榜指数', '沪股通成交前十', '深股通成交前十',
    # --- 财务特征 / 事件驱动(静态) ---
    '转债标的', '股权激励', '高送转', '送转填权', '定增破发',
    '预盈预增', '预亏预减', '资产重组', '举牌', '股权转让',
    '业绩爆雷', '扭亏为盈', '盈利预期好', '减持', '增持回购',
    '股东增持', '高管增持', '回购', '分红', '派息',
    '年报预增', '中报预增', '季报预增', '业绩预告',
    '2025一季报预增', '2025年报预增', '2025中报预增',
    # --- 持仓 / 机构标签 ---
    '机构重仓', '基金重仓', '社保重仓', 'QFII重仓', '险资重仓',
    '北向资金重仓', '券商重仓', '外资重仓', '社保新进',
    # --- 盘型 / 估值 / 价格标签 ---
    '大盘股', '中盘股', '小盘股', '微盘股', '次新股', '新股与次新股', 'ST股',
    '低价股', '高价股', '百元股', '破净股', '破发股',
    '高股息', '高市盈率', '低市盈率', '低估值', '高估值',
    '白马股', '蓝筹股', '绩优股', '壳资源',
    '高贝塔值', '高ROE股',
    # --- THS thematic index tags ---
    '消费', '先进制造', '科技(TMT)',
    # --- 地域概念 ---
    '北京', '上海', '广东', '深圳', '浙江', '江苏', '山东', '四川', '湖北',
    '湖南', '福建', '安徽', '河南', '河北', '辽宁', '天津', '重庆',
    '陕西', '云南', '广西', '江西', '吉林', '黑龙江', '贵州', '甘肃',
    '内蒙古', '新疆', '海南', '宁夏', '青海', '西藏', '山西',
}
# Substrings to filter out from concept tags
CONCEPT_BLACKLIST_KEYWORDS = [
    '板块', '指数', '成份', '上证', '深证', '中证', '沪深',
    'MSCI', '标普', '富时', '罗素',
    '省', '自治区', '直辖',
    '昨日', '今日', '近期', '重仓',
    '同花顺', '龙虎榜', '打板',
]

def fetch_stock_concepts(code):
    """Fetch industry & concept tags from THS (同花顺) for a single stock code.
    Uses d.10jqka.com.cn/v2/stockblock API which returns all board memberships
    with real-time change_pct in a single JSONP call.
    ID prefix convention:
      881xxx = industry (行业), 884xxx = sub-industry (细分行业)
      885xxx / 886xxx = concept (概念)
      882xxx = region (地域), 883xxx = index/misc
    Returns (industry, concept_str, concept_codes, concept_chg_map) where:
      concept_codes: list of THS board IDs like ['885525', '885700']
      concept_chg_map: dict {board_id_str: change_pct} for all returned boards
    """
    url = f'https://d.10jqka.com.cn/v2/stockblock/hs_{code}/last.js'
    ths_headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
        'Referer': 'https://stockpage.10jqka.com.cn/',
    }
    try:
        r = requests_session.get(url, timeout=TIMEOUT, headers=ths_headers)
        txt = r.text
        # Strip JSONP wrapper: quotebridge_v2_stockblock_hs_XXXXXX_last({...})
        start = txt.index('(') + 1
        end = txt.rindex(')')
        data = json.loads(txt[start:end])

        industries = []
        industry_codes = []
        concepts = []
        concept_codes = []
        concept_chg_map = {}  # {board_id_str: change_pct}

        for item in data.get('items', []):
            bid = item.get('id', 0)
            name = item.get('name', '')
            chg_str = item.get('199112', '')
            if not name:
                continue

            prefix = str(bid)[:3]
            chg = float(chg_str) if chg_str else 0.0
            concept_chg_map[str(bid)] = chg

            if prefix in ('881', '884'):
                # Industry / sub-industry — track separately by prefix
                if name not in BOARD_BLACKLIST and not any(kw in name for kw in CONCEPT_BLACKLIST_KEYWORDS):
                    industries.append((name, str(bid)))
            elif prefix in ('885', '886'):
                # Concept board
                if name in BOARD_BLACKLIST:
                    continue
                if any(kw in name for kw in CONCEPT_BLACKLIST_KEYWORDS):
                    continue
                concepts.append(name)
                concept_codes.append(str(bid))
            # 882 (region) and 883 (index/misc) are skipped

        # Prefer 884 (sub-industry, more specific) over 881 (broad industry)
        # Sort: 884 first, then 881, stable within same prefix
        industries.sort(key=lambda x: (0 if x[1][:3] == '884' else 1))
        industry = industries[0][0] if industries else ''
        industry_codes = [ic[1] for ic in industries]
        concept_str = '/'.join(concepts) if concepts else ''
        return industry, concept_str, concept_codes, concept_chg_map, industry_codes
    except Exception as e:
        print(f"  [THS] Failed to fetch concepts for {code}: {e}")
        return None, None, [], {}, []


def fetch_all_concepts(new_highs):
    """Fetch industry & concept for all new-high stocks from THS (同花顺)."""
    print(f"Fetching industry/concept from THS for {len(new_highs)} stocks...")

    def fetch_one(stock):
        industry, concept, concept_codes, concept_chg_map, industry_codes = fetch_stock_concepts(stock['code'])
        return stock['code'], industry, concept, concept_codes, concept_chg_map, industry_codes

    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = [executor.submit(fetch_one, s) for s in new_highs]
        results = {}
        for f in as_completed(futures):
            try:
                code, industry, concept, concept_codes, concept_chg_map, industry_codes = f.result()
                results[code] = (industry, concept, concept_codes, concept_chg_map, industry_codes)
            except:
                pass

    updated = 0
    for s in new_highs:
        if s['code'] in results:
            ind, con, codes, chg_map, ind_codes = results[s['code']]
            if ind is not None:
                s['industry'] = ind
                updated += 1
            if con is not None:
                s['concept'] = con
            if codes:
                s['_concept_codes'] = codes
            if chg_map:
                s['_concept_chg_map'] = chg_map
            if ind_codes:
                s['_industry_codes'] = ind_codes

    print(f"  Updated industry/concept for {updated}/{len(new_highs)} stocks")
    return new_highs


def fetch_free_float_turnover(new_highs):
    """Fetch actual turnover rate based on free-float shares from Eastmoney.
    For each stock:
      1. Get total circulating A-shares from RPT_F10_EH_EQUITY
      2. Get top shareholders with >5% holding from RPT_F10_EH_FREEHOLDERS
      3. actual_free_float = circulating_shares - major_holder_shares
      4. actual_turnover = volume / actual_free_float * 100
    Falls back to easyquotation turnover if Eastmoney data is unavailable.
    """
    print(f"Fetching actual turnover (free-float) for {len(new_highs)} stocks...")

    def fetch_one(stock):
        code = stock['code']
        headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'}

        # 1. Get total circulating A-shares
        equity_url = (
            'https://datacenter.eastmoney.com/securities/api/data/v1/get'
            '?reportName=RPT_F10_EH_EQUITY'
            '&columns=SECURITY_CODE,LISTED_A_SHARES,TOTAL_SHARES,FREE_SHARES'
            f'&filter=(SECURITY_CODE=%22{code}%22)'
            '&pageSize=1&sortColumns=END_DATE&sortTypes=-1'
            '&source=HSF10&client=PC'
        )
        try:
            r = requests_session.get(equity_url, timeout=TIMEOUT, headers=headers)
            eq_data = r.json()
            if not eq_data.get('success') or not eq_data.get('result', {}).get('data'):
                return code, None
            eq_item = eq_data['result']['data'][0]
            circulating = eq_item.get('LISTED_A_SHARES') or eq_item.get('TOTAL_SHARES') or 0
        except Exception:
            return code, None

        if not circulating or circulating <= 0:
            return code, None

        # 2. Get top shareholders with >5% holding
        holder_url = (
            'https://datacenter.eastmoney.com/securities/api/data/v1/get'
            '?reportName=RPT_F10_EH_FREEHOLDERS'
            '&columns=SECURITY_CODE,HOLD_NUM,FREE_HOLDNUM_RATIO,HOLDER_RANK'
            f'&filter=(SECURITY_CODE=%22{code}%22)(IS_MAX_REPORTDATE=%221%22)'
            '&pageSize=20&sortColumns=HOLDER_RANK&sortTypes=1'
            '&source=HSF10&client=PC'
        )
        major_shares = 0
        try:
            r = requests_session.get(holder_url, timeout=TIMEOUT, headers=headers)
            h_data = r.json()
            if h_data.get('success') and h_data.get('result', {}).get('data'):
                for holder in h_data['result']['data']:
                    ratio = holder.get('FREE_HOLDNUM_RATIO', 0) or 0
                    hold_num = holder.get('HOLD_NUM', 0) or 0
                    # Only subtract holders with >5% of free float
                    if ratio > 5:
                        major_shares += hold_num
        except Exception:
            pass

        # 3. Calculate actual free float and turnover
        actual_free_float = circulating - major_shares
        if actual_free_float <= 0:
            actual_free_float = circulating  # fallback to total circulating

        # Get volume in shares (from sina-style data or back-calculate)
        # easyquotation tencent 'volume' field is unreliable, use market_cap / price for shares
        # Volume: turnover_pct / 100 * circulating (reverse from existing turnover)
        existing_turnover = stock.get('turnover', 0)
        if existing_turnover > 0 and circulating > 0:
            volume_shares = existing_turnover / 100 * circulating
        else:
            return code, None

        actual_turnover = round(volume_shares / actual_free_float * 100, 2)
        return code, actual_turnover

    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = [executor.submit(fetch_one, s) for s in new_highs]
        results = {}
        for f in as_completed(futures):
            try:
                code, turnover = f.result()
                if turnover is not None:
                    results[code] = turnover
            except:
                pass

    updated = 0
    for s in new_highs:
        if s['code'] in results:
            s['turnover'] = results[s['code']]
            updated += 1

    print(f"  Updated actual turnover for {updated}/{len(new_highs)} stocks")
    return new_highs


# Day-level cache for news/announcements (avoid repeated API calls within same day)
_news_cache = {'date': '', 'data': {}}


def fetch_stock_announcements(new_highs, days=14):
    """Fetch recent announcements AND news for each new-high stock from Eastmoney.
    - Announcements from np-anotice-stock API (past `days` days)
    - News from search-api-web (latest 5 articles)
    Results are cached per day; only new stock codes trigger API calls.
    Adds 'recent_announcements' (list of {text, url} dicts) to each stock.
    """
    from datetime import date, timedelta
    today = date.today().strftime('%Y-%m-%d')
    end_date = today
    start_date = (date.today() - timedelta(days=days)).strftime('%Y-%m-%d')

    # Invalidate cache if date changed
    if _news_cache['date'] != today:
        _news_cache['date'] = today
        _news_cache['data'] = {}

    cached = _news_cache['data']
    to_fetch = [s for s in new_highs if s['code'] not in cached]

    if not to_fetch:
        print(f"News/announcements: all {len(new_highs)} stocks cached for today, skipping fetch")
        for s in new_highs:
            s['recent_announcements'] = cached.get(s['code'], [])
        return new_highs

    print(f"Fetching announcements + news ({start_date} ~ {end_date}) for {len(to_fetch)} stocks "
          f"({len(new_highs) - len(to_fetch)} cached)...")

    # Announcement type priority for sorting (lower = more important)
    ANN_PRIORITY_KEYWORDS = [
        ('业绩', 1), ('利润', 1), ('营收', 1), ('盈利', 1), ('预增', 1), ('预盈', 1),
        ('重组', 2), ('并购', 2), ('收购', 2), ('合并', 2),
        ('回购', 3), ('增持', 3), ('减持', 3),
        ('合同', 4), ('中标', 4), ('订单', 4),
        ('分红', 5), ('派息', 5), ('送转', 5),
        ('异常波动', 6), ('风险提示', 6),
    ]

    def get_priority(title):
        for keyword, priority in ANN_PRIORITY_KEYWORDS:
            if keyword in title:
                return priority
        return 99

    def _fetch_em_news(code):
        """Fetch latest news for a stock from Eastmoney search API."""
        import urllib.parse
        param = json.dumps({
            "uid": "", "keyword": code,
            "type": ["cmsArticleWebOld"],
            "client": "web", "clientType": "web", "clientVersion": "curr",
            "param": {"cmsArticleWebOld": {
                "searchScope": "default", "sort": "default",
                "pageIndex": 1, "pageSize": 3,
                "preTag": "", "postTag": ""
            }}
        }, separators=(',', ':'))
        url = f'https://search-api-web.eastmoney.com/search/jsonp?cb=x&param={urllib.parse.quote(param)}'
        try:
            r = requests_session.get(url, timeout=TIMEOUT,
                             headers={'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'})
            txt = r.text
            if txt.startswith('x(') and txt.endswith(')'):
                txt = txt[2:-1]
            articles = json.loads(txt).get('result', {}).get('cmsArticleWebOld', [])
            news_items = []
            for a in articles:
                title = a.get('title', '').strip()
                dt = a.get('date', '')[:10]
                source = a.get('mediaName', '')
                link = a.get('url', '')
                if title:
                    label = f'[{source}] {title}' if source else title
                    news_items.append({'date': dt, 'label': label, 'url': link})
            return news_items
        except Exception:
            return []

    def fetch_one(stock):
        code = stock['code']
        # 1) Announcements
        ann_url = (
            f'https://np-anotice-stock.eastmoney.com/api/security/ann'
            f'?page_size=10&page_index=1&stock_list={code}'
            f'&ann_type=A&begin_time={start_date}&end_time={end_date}'
        )
        announcements = []
        try:
            r = requests_session.get(ann_url, timeout=TIMEOUT,
                             headers={'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'})
            data = r.json()
            items = (data.get('data') or {}).get('list', [])
            for item in items:
                title = item.get('title', '')
                ann_date = item.get('notice_date', '')[:10]
                art_code = item.get('art_code', '')
                if title:
                    for sep in [':', '：']:
                        if sep in title:
                            title = title.split(sep, 1)[-1]
                    ann_link = f'https://data.eastmoney.com/notices/detail/{code}/{art_code}.html' if art_code else ''
                    announcements.append({
                        'title': title.strip(),
                        'date': ann_date,
                        'priority': get_priority(title),
                        'url': ann_link,
                    })
            announcements.sort(key=lambda x: (x['priority'], x['date']))
        except Exception:
            pass

        # 2) News
        news = _fetch_em_news(code)

        # Combine: news first (5), then top announcements (5)
        # Each item is a dict {text, url} for frontend rendering
        combined = []
        for n in news[:5]:
            combined.append({
                'text': n['label'],
                'url': n.get('url', ''),
            })
        for a in announcements[:5]:
            combined.append({
                'text': f"[公告] {a['title']}",
                'url': a.get('url', ''),
            })

        return code, combined

    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = [executor.submit(fetch_one, s) for s in to_fetch]
        for f in as_completed(futures):
            try:
                code, items = f.result()
                cached[code] = items
            except:
                pass

    # Apply cached results to all stocks (including previously cached ones)
    updated = 0
    for s in new_highs:
        items = cached.get(s['code'], [])
        s['recent_announcements'] = items
        if items:
            updated += 1

    print(f"  Found news/announcements for {updated}/{len(new_highs)} stocks")
    return new_highs


def fetch_concept_board_rankings():
    """Fetch today's concept board rankings from Eastmoney H5 data API.
    Uses emdatah5.eastmoney.com which is accessible from cloud environments
    (push2.eastmoney.com blocks non-residential IPs).
    Returns (by_name, by_code) where:
      by_name: {board_name: {'rank': int, 'change_pct': float, 'code': str}}
      by_code: {board_code: {'rank': int, 'change_pct': float, 'name': str}}
    """
    all_items = []
    page_size = 100
    max_pages = 6  # ~600 boards max, typically ~483

    for pn in range(1, max_pages + 1):
        url = (f'https://emdatah5.eastmoney.com/dc/ZJLX/getZDYLBData'
               f'?fields=f2,f3,f12,f14&pn={pn}&pz={page_size}'
               f'&fid=f3&po=1&fs=m:90+t:3')
        try:
            r = requests_session.get(url, timeout=15)
            data = r.json()
            items = (data.get('data') or {}).get('diff', [])
            if isinstance(items, dict):
                items = list(items.values())
            if not items:
                break
            all_items.extend(items)
            total = (data.get('data') or {}).get('total', 0)
            if len(all_items) >= total:
                break
        except Exception as e:
            print(f"  [WARN] Board rankings page {pn} failed: {e}")
            break

    if not all_items:
        print("  [WARN] Failed to fetch concept board rankings (0 items)")
        return {}, {}

    # Sort by change_pct descending
    all_items.sort(key=lambda x: x.get('f3', 0) or 0, reverse=True)
    by_name = {}
    by_code = {}
    for rank, it in enumerate(all_items, 1):
        name = it.get('f14', '')
        code = it.get('f12', '')  # e.g. "BK0877"
        pct = float(it.get('f3', 0) or 0)
        if name:
            by_name[name] = {'rank': rank, 'change_pct': pct, 'code': code}
        if code:
            by_code[code] = {'rank': rank, 'change_pct': pct, 'name': name}

    print(f"  Loaded {len(by_name)} concept board rankings "
          f"(top: {all_items[0].get('f14','')} {by_name.get(all_items[0].get('f14',''),{}).get('change_pct','?')}%, "
          f"bottom: {all_items[-1].get('f14','')} {by_name.get(all_items[-1].get('f14',''),{}).get('change_pct','?')}%)")
    return by_name, by_code


def fetch_ths_concept_heat():
    """Fetch concept board heat rankings from THS limit-up data API.
    Fetches today's data AND the union of the last 10 trading days.
    Returns (by_code, by_name, history_names) where:
      by_code/by_name: today's heat data keyed by code/name
      history_names: set of concept names that appeared on heat list in last 10 trading days
    heat_score is a composite: limit_up_num * 3 + continuous_num * 5 + min(days, 10)
    """
    base_url = 'https://data.10jqka.com.cn/dataapi/limit_up/block_top/?filter=HS'
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)',
        'Referer': 'https://data.10jqka.com.cn/',
    }
    by_code = {}
    by_name = {}
    history_names = set()  # union of concept names from last 10 trading days

    # --- Fetch today's heat data ---
    try:
        r = requests_session.get(base_url, timeout=15, headers=headers)
        data = r.json()
        boards = data.get('data', [])
        if not boards:
            print("  [WARN] THS concept heat: empty response")
            return by_code, by_name, history_names

        for b in boards:
            code = str(b.get('code', ''))
            name = b.get('name', '')
            lu = b.get('limit_up_num', 0)
            cn = b.get('continuous_plate_num', 0)
            days = b.get('days', 0)
            chg = b.get('change', 0)
            high = b.get('high', '')
            heat_score = lu * 3 + cn * 5 + min(days, 10)
            info = {
                'name': name, 'limit_up_num': lu, 'continuous_num': cn,
                'days': days, 'change': chg, 'high': high, 'heat_score': heat_score,
            }
            if code:
                by_code[code] = info
            if name:
                by_name[name] = info
                history_names.add(name)

        print(f"  THS concept heat: {len(boards)} boards "
              f"(top: {boards[0]['name']} LU={boards[0]['limit_up_num']} "
              f"CN={boards[0]['continuous_plate_num']} days={boards[0]['days']})")
    except Exception as e:
        print(f"  [WARN] THS concept heat fetch failed: {e}")

    # --- Fetch last 10 trading days to build history union ---
    from datetime import date, timedelta
    today = date.today()
    fetched_days = 0
    day_cursor = today - timedelta(days=1)
    max_lookback = 20  # look back up to 20 calendar days to find 10 trading days

    for _ in range(max_lookback):
        if fetched_days >= 10:
            break
        # Skip weekends
        if day_cursor.weekday() >= 5:
            day_cursor -= timedelta(days=1)
            continue
        date_str = day_cursor.strftime('%Y%m%d')
        try:
            r = requests_session.get(f'{base_url}&date={date_str}', timeout=10, headers=headers)
            data = r.json()
            boards = data.get('data', [])
            if boards:
                for b in boards:
                    name = b.get('name', '')
                    if name:
                        history_names.add(name)
                fetched_days += 1
        except Exception:
            pass
        day_cursor -= timedelta(days=1)

    print(f"  THS heat history: {len(history_names)} unique concepts from {fetched_days}+1 days")

    return by_code, by_name, history_names


def assign_driving_concept(new_highs):
    """For each stock, determine the most relevant 'driving concept' today
    using a composite score (4 factors):
      concept_score = recent_heat_presence × 0.35   (in top-20 heat list within last 10 trading days)
                    + today_heat_score     × 0.30   (today's heat score if on today's list)
                    + peer_clustering      × 0.20   (how many new-high stocks share this concept)
                    + direction_match      × 0.15   (stock and board moving same direction)
    THS block_top API provides heat rankings (today + last 10 days union).
    Also reorders each stock's concept list by this score.
    Adds 'driving_concept' and 'driving_concept_rank' to each stock.
    """
    print("Determining driving concept for each stock...")

    # --- Fetch THS concept heat rankings (涨停强度) + 10-day history ---
    heat_by_code, heat_by_name, heat_history_names = fetch_ths_concept_heat()
    max_heat = max((v['heat_score'] for v in heat_by_code.values()), default=1.0) or 1.0

    # --- Build board rankings from THS data across all stocks ---
    # Collect concept boards (885/886) AND industry boards (881/884) with change_pct
    ths_board_pool = {}  # {board_id_str: {'name': str, 'chg': float}}
    ths_industry_pool = {}  # {board_id_str: {'name': str, 'chg': float}}
    board_id_to_name = {}
    for s in new_highs:
        tags = [t.strip() for t in (s.get('concept', '') or '').split('/') if t.strip()]
        codes = s.get('_concept_codes', [])
        chg_map = s.get('_concept_chg_map', {})
        ind_codes = s.get('_industry_codes', [])
        industry_name = s.get('industry', '')
        # Map concept tag -> code
        for i, tag in enumerate(tags):
            if i < len(codes):
                board_id_to_name[codes[i]] = tag
        # Map industry codes -> industry name
        for ic in ind_codes:
            if ic not in board_id_to_name:
                board_id_to_name[ic] = industry_name
        # Collect concept boards
        for bid_str, chg in chg_map.items():
            prefix = bid_str[:3]
            if prefix in ('885', '886') and bid_str not in ths_board_pool:
                name = board_id_to_name.get(bid_str, '')
                if name:
                    ths_board_pool[bid_str] = {'name': name, 'chg': chg}
            elif prefix in ('881', '884') and bid_str not in ths_industry_pool:
                name = board_id_to_name.get(bid_str, '')
                if name:
                    ths_industry_pool[bid_str] = {'name': name, 'chg': chg}

    # Sort by change_pct descending to derive rank
    sorted_boards = sorted(ths_board_pool.items(), key=lambda x: x[1]['chg'], reverse=True)
    # Build lookup dicts: by_name and by_id
    board_ranks_by_name = {}  # {name: {'rank': int, 'change_pct': float, 'id': str}}
    board_ranks_by_id = {}    # {id_str: {'rank': int, 'change_pct': float, 'name': str}}
    for rank, (bid, info) in enumerate(sorted_boards, 1):
        board_ranks_by_name[info['name']] = {'rank': rank, 'change_pct': info['chg'], 'id': bid}
        board_ranks_by_id[bid] = {'rank': rank, 'change_pct': info['chg'], 'name': info['name']}

    total_boards = max(len(board_ranks_by_name), 1)
    print(f"  Built THS board rankings: {len(board_ranks_by_name)} concept boards from new-high stocks")

    # Count concept frequency among new-high stocks (peer clustering)
    concept_peer_count = {}
    for s in new_highs:
        for tag in (s.get('concept', '') or '').split('/'):
            tag = tag.strip()
            if tag:
                concept_peer_count[tag] = concept_peer_count.get(tag, 0) + 1
    max_peer = max(concept_peer_count.values()) if concept_peer_count else 1

    def _get_ths_chg(tag, concept_codes, tag_idx, chg_map):
        """Get change_pct for a concept tag from THS data (stored per-stock)."""
        if concept_codes and 0 <= tag_idx < len(concept_codes):
            bc = concept_codes[tag_idx]
            if bc in chg_map:
                return chg_map[bc]
        return None

    def _score_concept(tag, tag_idx, concept_codes, stock_chg, chg_map):
        """Compute composite score for a concept tag relative to a stock.
        Component 1 (35%): Recent heat presence — whether this concept appeared
            on THS top-20 heat list in the last 10 trading days (binary 0/1).
        Component 2 (25%): Today heat score — if on today's heat list, normalized
            heat_score; otherwise 0.
        Component 3 (20%): Peer clustering — how many other new-high stocks
            share this concept.
        Component 4 (20%): Direction consistency — stock and board moving in
            the same direction is a strong signal.
        """
        ths_chg = _get_ths_chg(tag, concept_codes, tag_idx, chg_map)
        bid = concept_codes[tag_idx] if concept_codes and 0 <= tag_idx < len(concept_codes) else ''

        # --- Component 1: Recent heat presence (0 or 1) ---
        in_history = 1.0 if tag in heat_history_names else 0.0

        # --- Component 2: Today heat score (0~1) ---
        heat_info = heat_by_name.get(tag) or heat_by_code.get(bid)
        if heat_info:
            today_heat = min(heat_info['heat_score'] / max_heat, 1.0)
        else:
            today_heat = 0.0

        # --- Component 3: Peer clustering (0~1) ---
        peer = concept_peer_count.get(tag, 0)
        peer_score = peer / max_peer

        # --- Component 4: Direction consistency (0~1) ---
        if ths_chg is not None:
            board_chg = ths_chg
            if (stock_chg >= 0 and board_chg >= 0) or (stock_chg < 0 and board_chg < 0):
                dir_score = 1.0
            elif abs(stock_chg) < 0.5 or abs(board_chg) < 0.5:
                dir_score = 0.6
            else:
                dir_score = 0.2
        else:
            dir_score = 0.5

        return in_history * 0.35 + today_heat * 0.25 + peer_score * 0.20 + dir_score * 0.20

    scored_driving = 0

    for s in new_highs:
        tags = [t.strip() for t in (s.get('concept', '') or '').split('/') if t.strip()]
        concept_codes = s.get('_concept_codes', [])
        chg_map = s.get('_concept_chg_map', {})
        stock_chg = s.get('change_pct', 0) or 0

        if not tags and not concept_codes:
            s['driving_concept'] = s.get('industry', '')
            s['driving_concept_rank'] = -1
            continue

        # Score each concept tag
        scored_tags = []
        for i, tag in enumerate(tags):
            score = _score_concept(tag, i, concept_codes, stock_chg, chg_map)
            ths_chg = _get_ths_chg(tag, concept_codes, i, chg_map)
            orig_code = concept_codes[i] if i < len(concept_codes) else ''
            scored_tags.append((tag, score, ths_chg, orig_code))

        # Sort by score descending
        scored_tags.sort(key=lambda x: x[1], reverse=True)

        # Reorder by score descending, keep all concepts (no trim)
        tags = [t[0] for t in scored_tags]
        s['concept'] = '/'.join(tags)

        # Reorder concept_codes to match new tag order
        s['_concept_codes'] = [t[3] for t in scored_tags]

        # Store board change_pct for each kept concept (from THS directly)
        board_chgs = []
        for tag_name, _sc, ths_chg, _code in scored_tags:
            if ths_chg is not None:
                board_chgs.append(str(round(ths_chg, 2)))
            else:
                board_chgs.append('')
        s['concept_board_chg'] = '/'.join(board_chgs)

        # Driving concept = highest scoring tag
        if scored_tags:
            best_tag, best_score, best_ths_chg, best_code = scored_tags[0]
            s['driving_concept'] = best_tag
            # Use THS-derived rank
            rank_info = board_ranks_by_name.get(best_tag)
            s['driving_concept_rank'] = rank_info['rank'] if rank_info else -1
            scored_driving += 1
        else:
            s['driving_concept'] = s.get('industry', '')
            s['driving_concept_rank'] = -1

    # Debug stats
    board_matched = 0
    board_unmatched = 0
    for s in new_highs:
        chgs = (s.get('concept_board_chg', '') or '').split('/')
        for c in chgs:
            if c and c != '':
                board_matched += 1
            else:
                board_unmatched += 1

    total = len(new_highs)
    print(f"  Driving concepts assigned: {scored_driving}/{total} "
          f"(THS boards: {len(board_ranks_by_name)}, "
          f"peer concepts: {len(concept_peer_count)}, "
          f"board_chg matched: {board_matched}, unmatched: {board_unmatched})")

    # --- Compute ATH "hottest" summary values ---
    # Market hottest industry: now fetched via fetch_ths_industry_ranking() in fetch_market_sentiment()

    # ATH hottest industry: most new-high stocks
    industry_count = {}
    for s in new_highs:
        ind = (s.get('industry', '') or '').strip()
        if ind:
            industry_count[ind] = industry_count.get(ind, 0) + 1
    ath_hot_industry = max(industry_count, key=industry_count.get) if industry_count else ''
    ath_hot_industry_cnt = industry_count.get(ath_hot_industry, 0)

    # ATH hottest concept: most new-high stocks
    ath_hot_concept = max(concept_peer_count, key=concept_peer_count.get) if concept_peer_count else ''
    ath_hot_concept_cnt = concept_peer_count.get(ath_hot_concept, 0)

    hottest = {
        'ath_hot_industry': ath_hot_industry,
        'ath_hot_industry_cnt': ath_hot_industry_cnt,
        'ath_hot_concept': ath_hot_concept,
        'ath_hot_concept_cnt': ath_hot_concept_cnt,
    }
    print(f"  Hottest: ATH industry={ath_hot_industry}({ath_hot_industry_cnt}), "
          f"ATH concept={ath_hot_concept}({ath_hot_concept_cnt})")

    # Return board_ranks for frontend treemap (keyed by name, with id and change_pct)
    return new_highs, board_ranks_by_name, hottest


# --- Step 11: Fetch popularity rankings from Eastmoney & THS ---
def _fetch_eastmoney_popularity():
    """Fetch Eastmoney popularity ranking. Returns dict {code: {rank, rank_change}}."""
    result = {}
    try:
        url = 'https://emappdata.eastmoney.com/stockrank/getAllCurrentList'
        payload = {
            'appId': 'appId01', 'pageNo': 1, 'pageSize': 100,
            'globalId': '786e4c21-70dc-435a-93bb-38'
        }
        r = requests_session.post(url, json=payload, timeout=TIMEOUT)
        data = r.json().get('data', [])
        for item in data:
            sc = item.get('sc', '')  # e.g. "SH600396" or "SZ000815"
            code = sc[2:]  # strip prefix
            result[code] = {
                'em_rank': item.get('rk', 0),
                'em_rank_change': -item.get('rc', 0),  # rc>0 means dropped, negate for intuitive display
            }
    except Exception as e:
        print(f"  Eastmoney popularity fetch failed: {e}")
    return result


def _fetch_em_stock_rank(prefix, code):
    """Fetch Eastmoney per-stock rank (fallback for stocks not covered by THS).
    Returns dict with em_rank and em_rank_change.
    """
    sc = f'{"SH" if prefix == "sh" else "SZ"}{code}'
    try:
        url = 'https://emappdata.eastmoney.com/stockrank/getCurrentList'
        payload = {
            'appId': 'appId01',
            'globalId': '786e4c21-70dc-435a-93bb-38',
            'srcSecurityCode': sc
        }
        r = requests_session.post(url, json=payload, timeout=TIMEOUT)
        data = r.json().get('data', [])
        if not data:
            return {}
        latest_rank = data[-1].get('rank', 0)
        first_rank = data[0].get('rank', 0)
        rank_change = first_rank - latest_rank  # positive = improved
        return {'em_rank': latest_rank, 'em_rank_change': rank_change}
    except Exception:
        return {}


def _fetch_ths_stock_rank(code, today_str, yesterday_str, yesterday_rank_cached=None):
    """Fetch THS hot rank for a single stock (today + yesterday for rank change).
    Uses https://eq.10jqka.com.cn/earlyInterpret API.
    If yesterday_rank_cached is provided, skip the yesterday API call.
    Returns dict with ths_rank, ths_rank_change, ths_hot_value, ths_news.
    """
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Referer': 'https://www.10jqka.com.cn/',
    }
    result = {'ths_rank': 0, 'ths_rank_change': 0, 'ths_hot_value': '0',
              'ths_analysis': '', 'ths_news': []}

    try:
        url = (f'https://eq.10jqka.com.cn/earlyInterpret/index.php'
               f'?con=index&act=getIndexData&stockCode={code}&date={today_str}')
        r = requests_session.get(url, headers=headers, timeout=TIMEOUT)
        data = r.json().get('data', {})
        info = data.get('stockInfo', {})
        today_rank = int(info.get('hotRank', 0))
        result['ths_rank'] = today_rank
        result['ths_hot_value'] = info.get('volume', '0')

        # Extract news titles
        news_section = data.get('news', {})
        news_items = []
        for n in news_section.get('news', []):
            title = n.get('title', '').strip()
            source = n.get('source', '').strip()
            if title:
                news_items.append(f'[{source}] {title}' if source else title)
        for e in news_section.get('event', []):
            title = e.get('title', '').strip()
            cate = e.get('cateName', '').strip()
            if title:
                news_items.append(f'[{cate}] {title}' if cate else title)
        result['ths_news'] = news_items
    except Exception:
        return result

    # Rank change: use cached yesterday rank if available, otherwise fetch
    if today_rank > 0 and yesterday_str:
        if yesterday_rank_cached is not None and yesterday_rank_cached > 0:
            result['ths_rank_change'] = yesterday_rank_cached - today_rank
        else:
            try:
                url2 = (f'https://eq.10jqka.com.cn/earlyInterpret/index.php'
                        f'?con=index&act=getIndexData&stockCode={code}&date={yesterday_str}')
                r2 = requests_session.get(url2, headers=headers, timeout=TIMEOUT)
                info2 = (r2.json().get('data') or {}).get('stockInfo', {})
                yesterday_rank = int(info2.get('hotRank', 0))
                if yesterday_rank > 0:
                    result['ths_rank_change'] = yesterday_rank - today_rank
                    result['_yesterday_rank'] = yesterday_rank
            except Exception:
                pass

    return result


# Day-level cache for THS yesterday ranks (date never changes intraday)
_ths_yesterday_cache = {'date': '', 'data': {}}


def _fetch_ths_popularity_for_stocks(codes):
    """Fetch THS hot rank for a list of stock codes in parallel.
    Yesterday's ranks are cached per day to avoid repeated API calls.
    Returns dict {code: {ths_rank, ths_rank_change, ths_hot_value}}.
    """
    from datetime import date, timedelta

    # Determine today and yesterday date strings (YYYYMMDD)
    ref_klines = fetch_daily_kline('sh', '000001', days=5)
    if ref_klines and len(ref_klines) >= 2:
        today_str = ref_klines[-1][0].replace('-', '')
        yesterday_str = ref_klines[-2][0].replace('-', '')
    else:
        today_str = date.today().strftime('%Y%m%d')
        yesterday_str = (date.today() - timedelta(days=1)).strftime('%Y%m%d')

    # Invalidate yesterday cache if date changed
    if _ths_yesterday_cache['date'] != today_str:
        _ths_yesterday_cache['date'] = today_str
        _ths_yesterday_cache['data'] = {}

    yd_cache = _ths_yesterday_cache['data']
    cached_count = sum(1 for c in codes if c in yd_cache)
    print(f"  THS per-stock query: {len(codes)} stocks, date={today_str}, prev={yesterday_str} "
          f"({cached_count} yesterday-ranks cached)")

    result = {}
    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = {
            executor.submit(
                _fetch_ths_stock_rank, code, today_str, yesterday_str,
                yesterday_rank_cached=yd_cache.get(code)
            ): code
            for code in codes
        }
        for f in as_completed(futures):
            code = futures[f]
            try:
                res = f.result()
                result[code] = res
                # Store yesterday rank in cache for future use
                if '_yesterday_rank' in res and code not in yd_cache:
                    yd_cache[code] = res['_yesterday_rank']
            except Exception:
                pass

    return result


def fetch_popularity(new_highs):
    """Attach popularity rankings from Eastmoney (per-stock, primary) and THS (supplementary)."""
    print("Fetching popularity rankings ...")
    ths_data = {}

    codes = [s['code'] for s in new_highs]
    stock_pairs = [(s['prefix'], s['code']) for s in new_highs]

    # Fetch EM per-stock + THS per-stock in parallel
    with ThreadPoolExecutor(max_workers=2) as executor:
        f_ths = executor.submit(_fetch_ths_popularity_for_stocks, codes)

        # EM per-stock for ALL stocks (primary data source)
        def fetch_all_em():
            result = {}
            with ThreadPoolExecutor(max_workers=10) as inner_ex:
                futures = {inner_ex.submit(_fetch_em_stock_rank, p, c): c
                           for p, c in stock_pairs}
                for f in as_completed(futures):
                    code = futures[f]
                    try:
                        res = f.result()
                        if res:
                            result[code] = res
                    except Exception:
                        pass
            return result

        f_em = executor.submit(fetch_all_em)
        em_data = f_em.result()
        ths_data = f_ths.result()

    print(f"  Eastmoney per-stock: {len(em_data)} stocks, THS per-stock: {len(ths_data)} stocks")

    matched = 0
    for stock in new_highs:
        code = stock['code']
        em = em_data.get(code, {})
        ths = ths_data.get(code, {})

        # Primary: EM per-stock rank
        stock['em_rank'] = em.get('em_rank', 0)
        stock['em_rank_change'] = em.get('em_rank_change', 0)

        # Supplementary: THS (for tooltip)
        stock['ths_rank'] = ths.get('ths_rank', 0)
        stock['ths_rank_change'] = ths.get('ths_rank_change', 0)
        stock['ths_hot_value'] = ths.get('ths_hot_value', '0')
        stock['ths_analysis'] = ths.get('ths_analysis', '')

        # THS news as fallback: only append if EM news/announcements are empty
        existing = stock.get('recent_announcements', [])
        if not existing:
            ths_news = ths.get('ths_news', [])
            if ths_news:
                # Convert THS news strings to {text, url} format
                stock['recent_announcements'] = [{'text': t, 'url': ''} for t in ths_news]

        # Display rank = EM rank (primary)
        stock['popularity_rank'] = stock['em_rank']

        if stock['popularity_rank'] > 0:
            matched += 1

    print(f"  Matched {matched}/{len(new_highs)} new-high stocks with popularity data")
    return new_highs


def fetch_ths_industry_ranking():
    """Fetch all THS industry boards (881xxx) and return sorted by change_pct.
    Uses concurrent requests to d.10jqka.com.cn/v4/time/bk_{code}/last.js.
    Returns list of (code, name, change_pct) sorted descending by change_pct.
    """
    THS_INDUSTRY_CODES = [
        '881101','881102','881103','881105','881107','881108','881109','881112',
        '881114','881115','881116','881117','881118','881121','881122','881123',
        '881124','881125','881126','881128','881129','881130','881131','881132',
        '881133','881134','881135','881136','881137','881138','881139','881140',
        '881141','881142','881143','881144','881145','881146','881148','881149',
        '881151','881152','881153','881155','881156','881157','881158','881159',
        '881160','881162','881164','881165','881166','881167','881168','881169',
        '881170','881171','881172','881173','881174','881175','881177','881178',
        '881179','881180','881181','881182','881263','881264','881265','881266',
        '881267','881268','881269','881270','881271','881272','881273','881274',
        '881275','881276','881277','881278','881279','881280','881281','881282',
        '881283','881284',
    ]
    ths_headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
        'Referer': 'https://stockpage.10jqka.com.cn/',
    }

    def _fetch_one(code):
        try:
            url = f'https://d.10jqka.com.cn/v4/time/bk_{code}/last.js'
            r = requests_session.get(url, headers=ths_headers, timeout=10)
            m = re.search(r'\((\{.*)\)', r.text)
            if m:
                data = json.loads(m.group(1))
                info = data.get(f'bk_{code}', {})
                name = info.get('name', '')
                pre = float(info.get('pre', 0))
                data_str = info.get('data', '')
                if data_str and pre:
                    last_entry = data_str.split(';')[-1]
                    last_price = float(last_entry.split(',')[1])
                    chg_pct = (last_price - pre) / pre * 100
                    return (code, name, round(chg_pct, 2))
        except Exception:
            pass
        return None

    results = []
    with ThreadPoolExecutor(max_workers=15) as pool:
        results = list(pool.map(_fetch_one, THS_INDUSTRY_CODES))
    results = [r for r in results if r]
    results.sort(key=lambda x: x[2], reverse=True)
    print(f"  [THS] 行业板块排名: 获取{len(results)}/{len(THS_INDUSTRY_CODES)}个行业")
    if results:
        print(f"  [THS] Top3: {results[0][1]}({results[0][2]:+.2f}%), "
              f"{results[1][1]}({results[1][2]:+.2f}%), "
              f"{results[2][1]}({results[2][2]:+.2f}%)")
    return results


def fetch_market_sentiment():
    """Fetch market sentiment indicators.
    Primary source: THS (同花顺) limit-up/down/broken/continuous pools.
    Fallback: Eastmoney APIs if THS fails.
    Advance/decline counts: Eastmoney only (THS has no direct API).
    Returns dict with limit-up/down stats, advance/decline counts, and cycle phase.
    """
    from datetime import date
    today_str = date.today().strftime('%Y%m%d')
    ths_headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
        'Referer': 'https://data.10jqka.com.cn/',
    }
    em_headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'}
    sentiment = {
        'limit_up': 0,
        'limit_down': 0,
        'broken_limit_up': 0,
        'broken_rate': 0,
        'consecutive_limit_up': 0,  # stocks with 2+ consecutive limit-up days
        'advance': 0,
        'decline': 0,
        'flat': 0,
        'advance_decline_ratio': 0,
        'cycle_phase': '',
        'cycle_description': '',
    }

    # 1. Limit-up pool (涨停) — THS primary, Eastmoney fallback
    try:
        url = 'https://data.10jqka.com.cn/dataapi/limit_up/limit_up_pool/?page=1&limit=500&filter=HS'
        r = requests_session.get(url, timeout=TIMEOUT, headers=ths_headers)
        data = r.json()
        items = (data.get('data') or {}).get('info', [])
        if items:
            sentiment['limit_up'] = len(items)
            # Count consecutive: high_days contains e.g. "2天2板", "首板"
            consecutive = [s for s in items if s.get('high_days', '首板') != '首板']
            sentiment['consecutive_limit_up'] = len(consecutive)
            print(f"  [THS] 涨停池: {len(items)}只, 连板: {len(consecutive)}只")
        else:
            raise ValueError("THS limit-up pool returned empty")
    except Exception as e:
        print(f"  [THS] 涨停池失败: {e}, 尝试东方财富...")
        try:
            url = f'https://push2ex.eastmoney.com/getTopicZTPool?ut=7eea3edcaed734bea9c3&dpt=wz.ztzt&Sessionl=&sort=fbt:asc&date={today_str}'
            r = requests_session.get(url, timeout=TIMEOUT, headers=em_headers)
            pool = (r.json().get('data') or {}).get('pool', [])
            sentiment['limit_up'] = len(pool)
            consecutive = [s for s in pool if s.get('zbc', 0) >= 2]
            sentiment['consecutive_limit_up'] = len(consecutive)
            print(f"  [EM fallback] 涨停池: {len(pool)}只, 连板: {len(consecutive)}只")
        except Exception as e2:
            print(f"  [WARN] 涨停池获取全部失败: {e2}")

    # 2. Limit-down pool (跌停) — THS primary, Eastmoney fallback
    try:
        url = 'https://data.10jqka.com.cn/dataapi/limit_up/lower_limit_pool/?page=1&limit=500&filter=HS'
        r = requests_session.get(url, timeout=TIMEOUT, headers=ths_headers)
        data = r.json()
        items = (data.get('data') or {}).get('info', [])
        if items is not None:
            sentiment['limit_down'] = len(items)
            print(f"  [THS] 跌停池: {len(items)}只")
        else:
            raise ValueError("THS limit-down pool returned None")
    except Exception as e:
        print(f"  [THS] 跌停池失败: {e}, 尝试东方财富...")
        try:
            url = f'https://push2ex.eastmoney.com/getTopicDTPool?ut=7eea3edcaed734bea9c3&dpt=wz.ztzt&Sessionl=&sort=fund:asc&date={today_str}'
            r = requests_session.get(url, timeout=TIMEOUT, headers=em_headers)
            pool = (r.json().get('data') or {}).get('pool', [])
            sentiment['limit_down'] = len(pool)
            print(f"  [EM fallback] 跌停池: {len(pool)}只")
        except Exception as e2:
            print(f"  [WARN] 跌停池获取全部失败: {e2}")

    # 3. Broken limit-up pool (炸板) — THS primary, Eastmoney fallback
    try:
        url = 'https://data.10jqka.com.cn/dataapi/limit_up/open_limit_pool/?page=1&limit=500&filter=HS'
        r = requests_session.get(url, timeout=TIMEOUT, headers=ths_headers)
        data = r.json()
        items = (data.get('data') or {}).get('info', [])
        if items is not None:
            sentiment['broken_limit_up'] = len(items)
            print(f"  [THS] 炸板池: {len(items)}只")
        else:
            raise ValueError("THS broken pool returned None")
    except Exception as e:
        print(f"  [THS] 炸板池失败: {e}, 尝试东方财富...")
        try:
            url = f'https://push2ex.eastmoney.com/getTopicZBPool?ut=7eea3edcaed734bea9c3&dpt=wz.ztzt&Sessionl=&sort=fbt:asc&date={today_str}'
            r = requests_session.get(url, timeout=TIMEOUT, headers=em_headers)
            pool = (r.json().get('data') or {}).get('pool', [])
            sentiment['broken_limit_up'] = len(pool)
            print(f"  [EM fallback] 炸板池: {len(pool)}只")
        except Exception as e2:
            print(f"  [WARN] 炸板池获取全部失败: {e2}")

    # Calculate broken rate
    total_attempted = sentiment['limit_up'] + sentiment['broken_limit_up']
    if total_attempted > 0:
        sentiment['broken_rate'] = round(sentiment['broken_limit_up'] / total_attempted * 100, 1)

    # 4. Advance/Decline counts (Eastmoney only)
    try:
        base_url = ('https://push2.eastmoney.com/api/qt/clist/get'
                    '?pn=1&pz=1&po=1&np=1&fltt=2&invt=2&fid=f3'
                    '&fs=m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23&fields=f3')

        # Total count
        r = requests_session.get(base_url, timeout=TIMEOUT, headers=em_headers)
        total = (r.json().get('data') or {}).get('total', 0)

        # Advance count (f3 > 0)
        r = requests_session.get(base_url + '&filter=(f3>0)', timeout=TIMEOUT, headers=em_headers)
        advance = (r.json().get('data') or {}).get('total', 0)

        # Decline count (f3 < 0)
        r = requests_session.get(base_url + '&filter=(f3<0)', timeout=TIMEOUT, headers=em_headers)
        decline = (r.json().get('data') or {}).get('total', 0)

        sentiment['advance'] = advance
        sentiment['decline'] = decline
        sentiment['flat'] = total - advance - decline

        if decline > 0:
            sentiment['advance_decline_ratio'] = round(advance / decline, 2)
        elif advance > 0:
            sentiment['advance_decline_ratio'] = 99.0
        else:
            sentiment['advance_decline_ratio'] = 1.0
    except Exception as e:
        print(f"  [WARN] Failed to fetch advance/decline counts: {e}")

    # 5. Top heat theme from THS block_top
    try:
        ths_heat_url = 'https://data.10jqka.com.cn/dataapi/limit_up/block_top/?filter=HS'
        r = requests_session.get(ths_heat_url, timeout=10, headers=ths_headers)
        heat_boards = r.json().get('data', [])
        if heat_boards:
            top = heat_boards[0]
            lu = top.get('limit_up_num', 0)
            cn = top.get('continuous_plate_num', 0)
            days = top.get('days', 0)
            heat_score = lu * 3 + cn * 5 + min(days, 10)
            sentiment['top_heat_theme'] = top.get('name', '')
            sentiment['top_heat_score'] = heat_score
            sentiment['top_heat_detail'] = f"涨停{lu} 连板{cn} 持续{days}天"
    except Exception as e:
        print(f"  [WARN] Failed to fetch top heat theme: {e}")

    # 6. Market hottest concept from THS block_top (sorted by change_pct)
    #    Market hottest industry: deferred to assign_driving_concept (from ATH stocks' THS board data)
    try:
        ths_heat_url2 = 'https://data.10jqka.com.cn/dataapi/limit_up/block_top/?filter=HS'
        r = requests_session.get(ths_heat_url2, timeout=10, headers=ths_headers)
        heat_boards = r.json().get('data', [])
        if heat_boards:
            # Filter to concept boards only (885/886), exclude industry (881/884)
            concept_boards = [b for b in heat_boards
                              if str(b.get('code', ''))[:3] in ('885', '886')]
            if concept_boards:
                top_by_chg = max(concept_boards, key=lambda b: b.get('change', -999))
            else:
                top_by_chg = max(heat_boards, key=lambda b: b.get('change', -999))
            sentiment['market_hot_concept'] = top_by_chg.get('name', '')
            sentiment['market_hot_concept_chg'] = round(top_by_chg.get('change', 0), 2)
            print(f"  [THS] 市场最热题材: {sentiment['market_hot_concept']} ({sentiment['market_hot_concept_chg']:+.2f}%)")
    except Exception as e:
        print(f"  [WARN] Failed to fetch market hottest concept: {e}")

    # 7. Market hottest industry from THS full-market industry ranking
    try:
        industry_ranking = fetch_ths_industry_ranking()
        if industry_ranking:
            top = industry_ranking[0]
            sentiment['market_hot_industry'] = top[1]
            sentiment['market_hot_industry_chg'] = top[2]
            print(f"  [THS] 市场最热行业: {top[1]} ({top[2]:+.2f}%)")
    except Exception as e:
        print(f"  [WARN] Failed to fetch THS industry ranking: {e}")

    # 8. Detect cycle phase
    phase, description = detect_market_cycle(sentiment)
    sentiment['cycle_phase'] = phase
    sentiment['cycle_description'] = description

    print(f"  Market sentiment: 涨停={sentiment['limit_up']}, 跌停={sentiment['limit_down']}, "
          f"炸板率={sentiment['broken_rate']}%, 连板={sentiment['consecutive_limit_up']}, "
          f"涨/跌={sentiment['advance']}/{sentiment['decline']}, "
          f"周期={phase}")

    return sentiment


def detect_market_cycle(sentiment):
    """Detect short-term market cycle phase based on sentiment indicators.
    Returns (phase_name, description) tuple.
    Phases: 冰点 / 回暖 / 高潮 / 退潮
    """
    score = 0

    # Factor 1: Limit-up count
    lu = sentiment.get('limit_up', 0)
    if lu < 20:
        score -= 3
    elif lu < 40:
        score -= 1
    elif lu < 70:
        score += 1
    elif lu < 120:
        score += 3
    else:
        score += 4

    # Factor 2: Advance/Decline ratio
    adr = sentiment.get('advance_decline_ratio', 1.0)
    if adr < 0.4:
        score -= 3
    elif adr < 0.7:
        score -= 1
    elif adr < 1.3:
        score += 0
    elif adr < 2.5:
        score += 2
    else:
        score += 3

    # Factor 3: Broken limit-up rate (lower is better)
    br = sentiment.get('broken_rate', 0)
    if br > 50:
        score -= 2
    elif br > 35:
        score -= 1
    elif br < 20:
        score += 1

    # Factor 4: Consecutive limit-up stocks
    clu = sentiment.get('consecutive_limit_up', 0)
    if clu == 0:
        score -= 2
    elif clu <= 3:
        score += 0
    elif clu <= 8:
        score += 2
    else:
        score += 3

    # Factor 5: Limit-down count (fewer = better)
    ld = sentiment.get('limit_down', 0)
    if ld > 30:
        score -= 2
    elif ld > 15:
        score -= 1
    elif ld < 5:
        score += 1

    # Map score to phase
    if score >= 7:
        phase = '高潮'
        desc = '市场情绪亢奋，涨停数量多，赚钱效应强，注意追高风险'
    elif score >= 2:
        phase = '回暖'
        desc = '市场情绪回升中，赚钱效应逐步修复，可适度参与'
    elif score >= -3:
        phase = '退潮'
        desc = '市场情绪降温，高位股分歧加大，注意控制仓位'
    else:
        phase = '冰点'
        desc = '市场情绪极度低迷，亏钱效应明显，但往往酝酿反转机会'

    return phase, desc


# --- Main ---
def main():
    print("=" * 60)
    print("A股历史新高股票筛选器")
    print("=" * 60)

    # Clear per-scan hfq cache
    _hfq_cache.clear()

    # Step 0a: Fetch market sentiment
    print("Fetching market sentiment...")
    sentiment = fetch_market_sentiment()

    # Track consecutive ice days using history file
    from datetime import date
    history_file = os.path.join(_DIR, 'sentiment_history.json')
    today_date = date.today().strftime('%Y-%m-%d')
    history = []
    if os.path.exists(history_file):
        try:
            with open(history_file, 'r') as f:
                history = json.load(f)
        except Exception:
            history = []

    # If sentiment data looks empty (non-trading day / API returned nothing),
    # reuse the most recent valid record from history instead of recording junk.
    sentiment_is_empty = (sentiment['limit_up'] == 0 and sentiment['advance'] == 0
                          and sentiment['decline'] == 0)
    if sentiment_is_empty and history:
        last_valid = history[-1]
        print(f"  Sentiment data empty (likely non-trading day), "
              f"reusing last record from {last_valid.get('date')}")
        sentiment['cycle_phase'] = last_valid.get('cycle_phase', '')
        sentiment['limit_up'] = last_valid.get('limit_up', 0)
        sentiment['limit_down'] = last_valid.get('limit_down', 0)
        sentiment['advance_decline_ratio'] = last_valid.get('advance_decline_ratio', 0)

    # Count consecutive days for current phase (works for all phases, not just ice)
    current_phase = sentiment['cycle_phase']
    phase_consecutive = 0
    if current_phase:
        phase_consecutive = 1  # today counts as 1
        # Walk backwards through history
        for entry in reversed(history):
            if entry.get('date') == today_date:
                continue  # skip today if already recorded
            if entry.get('cycle_phase') == current_phase:
                phase_consecutive += 1
            else:
                break

    sentiment['phase_consecutive'] = phase_consecutive
    # Keep ice_consecutive for backward compat
    sentiment['ice_consecutive'] = phase_consecutive if current_phase == '冰点' else 0

    # display_phase kept for backward compat (二冰/三冰 style)
    if current_phase == '冰点' and phase_consecutive >= 2:
        num_map = {2: '二', 3: '三', 4: '四', 5: '五', 6: '六', 7: '七', 8: '八', 9: '九', 10: '十'}
        prefix = num_map.get(phase_consecutive, str(phase_consecutive))
        sentiment['display_phase'] = f'{prefix}冰'
    else:
        sentiment['display_phase'] = current_phase

    print(f"  Phase: {current_phase}, consecutive: {phase_consecutive}")

    # Only record to history if this is a valid trading-day record (not empty weekend data)
    if not sentiment_is_empty:
        history = [e for e in history if e.get('date') != today_date]
        history.append({
            'date': today_date,
            'cycle_phase': sentiment['cycle_phase'],
            'limit_up': sentiment['limit_up'],
            'limit_down': sentiment['limit_down'],
            'advance_decline_ratio': sentiment['advance_decline_ratio'],
        })
        # Keep last 60 days only
        history = history[-60:]
        with open(history_file, 'w') as f:
            json.dump(history, f, ensure_ascii=False, indent=2)

    sentiment_file = os.path.join(_DIR, 'market_sentiment.json')
    with open(sentiment_file, 'w') as f:
        json.dump(sentiment, f, ensure_ascii=False, indent=2)
    print(f"Market sentiment saved to {sentiment_file}")

    # Step 0: Get stock list
    stock_list = get_all_codes()
    print(f"Total A-share stocks: {len(stock_list)}")

    # Step 1: Historical highs (monthly kline)
    historical = fetch_all_historical_highs(stock_list)
    print(f"Got historical data for {len(historical)} stocks")

    # Step 2: Real-time data
    realtime = get_realtime_data(stock_list)

    # Detect trading session to choose comparison mode
    trading_now = _is_trading_session()
    offline_mode = not trading_now
    if offline_mode:
        print("*** Non-trading session detected: using last-trading-day fallback ***")
    else:
        print("Trading session active: using real-time data")

    # Step 3: Find new-high stocks
    new_highs = find_new_high_stocks(historical, realtime, stock_list, offline_mode=offline_mode)
    print(f"\nFound {len(new_highs)} stocks hitting all-time highs today")

    if not new_highs:
        print("No stocks found hitting all-time highs today.")
        # Save empty result
        with open(RESULT_FILE, 'w') as f:
            json.dump([], f)
        return

    # Step 4: Pre-fetch daily klines (250 days) for all new-high stocks once
    # First, set default values for fields that may not be populated by later steps
    for s in new_highs:
        s.setdefault('industry', '')
        s.setdefault('concept', '')
        s.setdefault('driving_concept', '')
        s.setdefault('driving_concept_rank', -1)
        s.setdefault('recent_announcements', [])
        s.setdefault('em_rank', 0)
        s.setdefault('em_rank_change', 0)
        s.setdefault('ths_rank', 0)
        s.setdefault('ths_hot_value', '0')
        s.setdefault('ths_analysis', '')
        s.setdefault('popularity_rank', 0)

    daily_klines_cache = prefetch_daily_klines(new_highs, days=250)

    # Step 4b: Extract 924 reference prices from pre-fetched daily klines
    print("Extracting 924 bull market reference prices from cached klines...")
    prices_924_count = 0
    for s in new_highs:
        klines = daily_klines_cache.get(s['code'])
        if not klines:
            continue
        p924 = None
        for k in klines:
            if k[0] >= '2024-09-24':
                try:
                    p924 = float(k[2])
                except (ValueError, IndexError):
                    pass
                break
        if p924 is None and klines:
            try:
                p924 = float(klines[0][2])
                s['bull_start_note'] = f'earliest: {klines[0][0]}'
            except (ValueError, IndexError):
                pass
        if p924 and p924 > 0:
            s['price_at_924'] = p924
            s['gain_since_924'] = round((s['now_price'] - p924) / p924 * 100, 2)
            prices_924_count += 1
    print(f"  Extracted 924 prices for {prices_924_count}/{len(new_highs)} stocks")

    # Step 5: Calculate detailed metrics
    new_highs = calculate_metrics(new_highs, daily_klines_cache)

    # Step 6: Extra metrics (ATH streaks, MA breaks, days since prev ATH)
    new_highs = add_extra_metrics(new_highs, daily_klines_cache)

    # Step 7-10: Fetch data in parallel (THS concepts + EM turnover + EM announcements)
    print("Fetching data (THS concepts, EM turnover, EM announcements) in parallel...")
    with ThreadPoolExecutor(max_workers=3) as executor:
        future_concepts = executor.submit(fetch_all_concepts, list(new_highs))
        future_turnover = executor.submit(fetch_free_float_turnover, list(new_highs))
        future_announcements = executor.submit(fetch_stock_announcements, list(new_highs), 14)

        concepts_result = future_concepts.result()
        turnover_result = future_turnover.result()
        announcements_result = future_announcements.result()

    # Merge results back: build lookup dicts from parallel results
    concepts_map = {s['code']: s for s in concepts_result}
    turnover_map = {s['code']: s for s in turnover_result}
    announcements_map = {s['code']: s for s in announcements_result}
    for s in new_highs:
        code = s['code']
        if code in concepts_map:
            s['industry'] = concepts_map[code].get('industry', s.get('industry', ''))
            s['concept'] = concepts_map[code].get('concept', s.get('concept', ''))
            if concepts_map[code].get('_concept_codes'):
                s['_concept_codes'] = concepts_map[code]['_concept_codes']
            if concepts_map[code].get('_concept_chg_map'):
                s['_concept_chg_map'] = concepts_map[code]['_concept_chg_map']
        if code in turnover_map:
            s['turnover'] = turnover_map[code].get('turnover', s.get('turnover', 0))
        if code in announcements_map:
            s['recent_announcements'] = announcements_map[code].get('recent_announcements', [])

    # Assign driving concept (depends on concepts being available)
    new_highs, board_ranks, hottest = assign_driving_concept(new_highs)

    # Add hottest info to sentiment and re-save
    sentiment.update(hottest)
    sentiment_file = os.path.join(_DIR, 'market_sentiment.json')
    with open(sentiment_file, 'w') as f:
        json.dump(sentiment, f, ensure_ascii=False, indent=2)
    print(f"  Sentiment updated with hottest data and re-saved")

    # Save board rankings for frontend treemap (from THS data)
    # Keyed by BOTH board name AND THS board ID for flexible frontend lookup
    board_ranks_file = os.path.join(os.path.dirname(__file__), 'board_ranks.json')
    board_ranks_output = {}
    for name, info in board_ranks.items():
        chg = round(info['change_pct'], 2)
        board_ranks_output[name] = chg
        if info.get('id'):
            board_ranks_output[info['id']] = chg
    with open(board_ranks_file, 'w') as f:
        json.dump(board_ranks_output, f, ensure_ascii=False, separators=(',', ':'))
    print(f"  Board rankings saved (THS): {len(board_ranks)} boards ({len(board_ranks_output)} keys incl. IDs)")

    # Step 11: Fetch popularity rankings
    new_highs = fetch_popularity(new_highs)

    # Sort by strength score
    new_highs.sort(key=lambda x: x.get('strength_score', 0), reverse=True)

    # Print summary
    print(f"\n{'='*80}")
    print(f"今日创历史新高股票: {len(new_highs)} 只")
    print(f"{'='*80}")
    for i, s in enumerate(new_highs[:20]):
        print(f"{i+1:3d}. {s['code']} {s['name']:8s} | 新高:{s['today_high']:8.2f} | "
              f"回落:{s.get('pullback_pct',0):5.2f}% | 连续:{s.get('consecutive_new_high_days',0)}天 | "
              f"强度:{s.get('strength_score',0):5.1f}")

    # Save results (strip internal fields prefixed with _, except expose concept_codes)
    output = []
    for s in new_highs:
        row = {k: v for k, v in s.items() if not k.startswith('_')}
        # Expose concept_codes as slash-separated string aligned with concept
        if s.get('_concept_codes'):
            codes = s['_concept_codes']
            # Trim to same length as concept tags (top 5 after scoring)
            n_tags = len((s.get('concept', '') or '').split('/'))
            row['concept_codes'] = '/'.join(codes[:n_tags])
        output.append(row)
    with open(RESULT_FILE, 'w') as f:
        json.dump(output, f, ensure_ascii=False, indent=2)
    print(f"\nResults saved to {RESULT_FILE}")

if __name__ == '__main__':
    main()
