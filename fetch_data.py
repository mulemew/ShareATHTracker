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
import time

from concurrent.futures import ThreadPoolExecutor, as_completed

# --- Datasource imports ---
from datasources import MAX_WORKERS, TIMEOUT
from datasources.tencent import (
    fetch_monthly_kline, fetch_daily_kline, clear_hfq_cache,
    gain_from_low_hfq, ipo_price_hfq,
)
from datasources.easyquotation_ds import get_all_codes, get_realtime_data
from datasources.ths import (
    fetch_stock_concepts, fetch_concept_heat,
    fetch_popularity_for_stocks as _fetch_ths_popularity_for_stocks,
    fetch_industry_ranking as fetch_ths_industry_ranking,
    fetch_limit_up_pool as ths_fetch_limit_up_pool,
    fetch_limit_down_pool as ths_fetch_limit_down_pool,
    fetch_broken_pool as ths_fetch_broken_pool,
    fetch_top_heat_theme as ths_fetch_top_heat_theme,
    fetch_market_hot_concept as ths_fetch_market_hot_concept,
)
from datasources.eastmoney import (
    fetch_free_float_turnover_for_stock,
    fetch_announcements_for_stock, get_news_cache,
    fetch_concept_board_rankings,
    fetch_stock_rank as _fetch_em_stock_rank,
    fetch_advance_decline,
    fetch_limit_up_pool_fallback as em_fetch_limit_up_pool,
    fetch_limit_down_pool_fallback as em_fetch_limit_down_pool,
    fetch_broken_pool_fallback as em_fetch_broken_pool,
)

# --- Config ---
_DIR = os.path.dirname(os.path.abspath(__file__))
CACHE_FILE = os.path.join(_DIR, 'historical_highs.json')
RESULT_FILE = os.path.join(_DIR, 'new_high_stocks.json')


def _is_trading_session():
    """Check if current time falls within A-share trading session."""
    from datetime import datetime, timezone, timedelta, time as dt_time
    CST = timezone(timedelta(hours=8))
    now = datetime.now(CST)
    if now.weekday() >= 5:
        return False
    t = now.time()
    return dt_time(9, 15) <= t <= dt_time(15, 5)


def fetch_all_historical_highs(stock_list):
    """Fetch historical highs for all stocks using monthly klines"""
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

    with open(CACHE_FILE, 'w') as f:
        json.dump(results, f, ensure_ascii=False)
    print(f"Cached {len(results)} stocks to {CACHE_FILE}")

    return results
def find_new_high_stocks(historical, realtime, stock_list, offline_mode=False):
    """Find stocks that hit all-time high today.
    Two-pass approach:
      Pass 1: Use cached ATH for quick filtering (candidates)
      Pass 2: Re-fetch monthly klines for candidates to verify & update cache
    """
    board_map = {c: b for _, c, b in stock_list}
    prefix_map = {c: p for p, c, _ in stock_list}

    # --- Pass 1: Quick filter using cached ATH ---
    candidates = []
    for code, rt in realtime.items():
        if code not in historical:
            continue
        hist = historical[code]
        if hist.get('month_count', 0) < 4:
            continue
        today_high = rt.get('high', 0)
        if today_high <= 0:
            continue
        prev_ath = hist.get('all_time_high', 0)
        if today_high >= prev_ath:
            candidates.append((code, rt, hist))

    if not candidates:
        return []

    # --- Pass 2: Re-fetch monthly + daily klines to verify ---
    print(f"  Pass 1: {len(candidates)} candidates from cache, verifying with fresh klines...")

    cached = {}
    if os.path.exists(CACHE_FILE):
        with open(CACHE_FILE, 'r') as f:
            cached = json.load(f)

    from datetime import date
    today_str = date.today().strftime('%Y-%m-%d')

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
        fresh = fetch_monthly_kline(prefix, code)
        daily_ath = 0
        daily_ath_date = ''
        daily_klines = fetch_daily_kline(prefix, code, days=30)
        if daily_klines:
            if offline_mode:
                bars_to_scan = daily_klines[:-1]
            else:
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

        if daily_ath > monthly_ath:
            true_ath = daily_ath
            ath_date = daily_ath_date
        else:
            true_ath = monthly_ath
            ath_date = monthly_ath_date

        today_high = rt.get('high', 0)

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

    if cache_updated:
        with open(CACHE_FILE, 'w') as f:
            json.dump(cached, f, ensure_ascii=False)
        print(f"  Cache updated ({len(cached)} stocks)")

    print(f"  Pass 2: {len(new_highs)} verified new-high stocks")
    return new_highs
def prefetch_daily_klines(new_highs, days=250):
    """Pre-fetch daily klines for all new-high stocks in parallel."""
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

        closes, highs, dates, volumes = [], [], [], []
        for k in klines:
            try:
                dates.append(k[0])
                closes.append(float(k[2]))
                highs.append(float(k[3]))
                volumes.append(float(k[5]))
            except (ValueError, IndexError):
                continue

        if len(closes) < 5:
            return stock

        current_close = closes[-1]
        today_high = stock['today_high']

        # 1. Pullback from high
        pullback_pct = round((today_high - current_close) / today_high * 100, 2)
        stock['pullback_pct'] = pullback_pct

        # 2. Consecutive new high days
        n_h = len(highs)
        consecutive_days = 1
        i = n_h - 1
        while i > 0:
            if highs[i] > highs[i - 1]:
                if i - 1 == 0 or highs[i - 1] > highs[i - 2]:
                    consecutive_days += 1
                    i -= 1
                else:
                    break
            else:
                break
        stock['consecutive_new_high_days'] = consecutive_days

        # 3. MA5 deviation
        ma5 = sum(closes[-5:]) / 5
        ma5_deviation = round((current_close - ma5) / ma5 * 100, 2)
        stock['ma5_deviation'] = ma5_deviation
        stock['ma5'] = round(ma5, 2)

        # 4. Gap to new high
        gap_to_new_high = round((today_high - current_close) / current_close * 100, 2)
        stock['gap_to_new_high'] = gap_to_new_high

        # 5. Drop to break MA5
        drop_to_ma5 = round((current_close - ma5) / current_close * 100, 2)
        stock['drop_to_break_ma5'] = drop_to_ma5

        # 6. Gain from all-time low
        atl = stock.get('all_time_low', 0)
        if atl > 0 and atl < 999999:
            stock['gain_from_low'] = round((current_close - atl) / atl * 100, 2)
        elif atl < 0:
            gfl = gain_from_low_hfq(stock.get('prefix', ''), stock.get('code', ''))
            stock['gain_from_low'] = gfl if gfl is not None else 0
        else:
            stock['gain_from_low'] = 0

        # 7. Gain since 924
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

        # 9. IPO price
        fo = stock.get('first_open', 0)
        if fo < 0:
            hfq_price = ipo_price_hfq(stock.get('prefix', ''), stock.get('code', ''))
            stock['ipo_price'] = hfq_price if hfq_price and hfq_price > 0 else 0
        else:
            stock['ipo_price'] = fo

        # 10. MAs
        if len(closes) >= 20:
            ma20 = sum(closes[-20:]) / 20
            stock['ma20'] = round(ma20, 2)
            stock['ma20_deviation'] = round((current_close - ma20) / ma20 * 100, 2)
        if len(closes) >= 10:
            ma10 = sum(closes[-10:]) / 10
            stock['ma10'] = round(ma10, 2)

        # Volume ratio
        if len(volumes) >= 6:
            avg_vol_5 = sum(volumes[-6:-1]) / 5
            if avg_vol_5 > 0:
                stock['volume_ratio'] = round(volumes[-1] / avg_vol_5, 2)

        # Strength score
        score = 0
        score += min(consecutive_days * 5, 30)
        score += min(max(0, -pullback_pct) * 2, 10)
        if ma5_deviation > 0:
            score += min(ma5_deviation * 2, 15)
        if stock.get('ma20_deviation', 0) > 0:
            score += min(stock['ma20_deviation'], 20)
        score += min(stock.get('volume_ratio', 1) * 5, 15)
        if stock.get('gain_since_924', 0) > 50:
            score += 10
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

        prev_ath_from_monthly = stock.get('_monthly_ath_excl', 0)

        # --- A. True consecutive ATH days ---
        running_max = prev_ath_from_monthly if prev_ath_from_monthly > 0 else 0
        ath_day_indices = []
        for i in range(n):
            if highs[i] > running_max:
                running_max = highs[i]
                ath_day_indices.append(i)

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
def fetch_all_concepts(new_highs):
    """Fetch industry & concept for all new-high stocks from THS."""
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
    """Fetch actual turnover rate based on free-float shares from Eastmoney."""
    print(f"Fetching actual turnover (free-float) for {len(new_highs)} stocks...")

    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = [executor.submit(fetch_free_float_turnover_for_stock, s) for s in new_highs]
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
def fetch_stock_announcements(new_highs, days=14):
    """Fetch recent announcements AND news for each new-high stock from Eastmoney."""
    from datetime import date, timedelta
    today = date.today().strftime('%Y-%m-%d')
    end_date = today
    start_date = (date.today() - timedelta(days=days)).strftime('%Y-%m-%d')

    news_cache = get_news_cache()
    if news_cache['date'] != today:
        news_cache['date'] = today
        news_cache['data'] = {}

    cached = news_cache['data']
    to_fetch = [s for s in new_highs if s['code'] not in cached]

    if not to_fetch:
        print(f"News/announcements: all {len(new_highs)} stocks cached for today, skipping fetch")
        for s in new_highs:
            s['recent_announcements'] = cached.get(s['code'], [])
        return new_highs

    print(f"Fetching announcements + news ({start_date} ~ {end_date}) for {len(to_fetch)} stocks "
          f"({len(new_highs) - len(to_fetch)} cached)...")

    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = [executor.submit(fetch_announcements_for_stock, s, start_date, end_date) for s in to_fetch]
        for f in as_completed(futures):
            try:
                code, items = f.result()
                cached[code] = items
            except:
                pass

    updated = 0
    for s in new_highs:
        items = cached.get(s['code'], [])
        s['recent_announcements'] = items
        if items:
            updated += 1

    print(f"  Found news/announcements for {updated}/{len(new_highs)} stocks")
    return new_highs
def assign_driving_concept(new_highs):
    """For each stock, determine the most relevant 'driving concept' today."""
    print("Determining driving concept for each stock...")

    # --- Fetch THS concept heat rankings ---
    heat_by_code, heat_by_name, heat_history_names = fetch_concept_heat()
    max_heat = max((v['heat_score'] for v in heat_by_code.values()), default=1.0) or 1.0

    # --- Build board rankings from THS data across all stocks ---
    ths_board_pool = {}
    ths_industry_pool = {}
    board_id_to_name = {}
    for s in new_highs:
        tags = [t.strip() for t in (s.get('concept', '') or '').split('/') if t.strip()]
        codes = s.get('_concept_codes', [])
        chg_map = s.get('_concept_chg_map', {})
        ind_codes = s.get('_industry_codes', [])
        industry_name = s.get('industry', '')
        for i, tag in enumerate(tags):
            if i < len(codes):
                board_id_to_name[codes[i]] = tag
        for ic in ind_codes:
            if ic not in board_id_to_name:
                board_id_to_name[ic] = industry_name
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

    sorted_boards = sorted(ths_board_pool.items(), key=lambda x: x[1]['chg'], reverse=True)
    board_ranks_by_name = {}
    board_ranks_by_id = {}
    for rank, (bid, info) in enumerate(sorted_boards, 1):
        board_ranks_by_name[info['name']] = {'rank': rank, 'change_pct': info['chg'], 'id': bid}
        board_ranks_by_id[bid] = {'rank': rank, 'change_pct': info['chg'], 'name': info['name']}

    total_boards = max(len(board_ranks_by_name), 1)
    print(f"  Built THS board rankings: {len(board_ranks_by_name)} concept boards from new-high stocks")

    # Count concept frequency among new-high stocks
    concept_peer_count = {}
    for s in new_highs:
        for tag in (s.get('concept', '') or '').split('/'):
            tag = tag.strip()
            if tag:
                concept_peer_count[tag] = concept_peer_count.get(tag, 0) + 1
    max_peer = max(concept_peer_count.values()) if concept_peer_count else 1

    def _get_ths_chg(tag, concept_codes, tag_idx, chg_map):
        if concept_codes and 0 <= tag_idx < len(concept_codes):
            bc = concept_codes[tag_idx]
            if bc in chg_map:
                return chg_map[bc]
        return None

    def _score_concept(tag, tag_idx, concept_codes, stock_chg, chg_map):
        ths_chg = _get_ths_chg(tag, concept_codes, tag_idx, chg_map)
        bid = concept_codes[tag_idx] if concept_codes and 0 <= tag_idx < len(concept_codes) else ''

        in_history = 1.0 if tag in heat_history_names else 0.0

        heat_info = heat_by_name.get(tag) or heat_by_code.get(bid)
        today_heat = min(heat_info['heat_score'] / max_heat, 1.0) if heat_info else 0.0

        peer = concept_peer_count.get(tag, 0)
        peer_score = peer / max_peer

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

        scored_tags = []
        for i, tag in enumerate(tags):
            score = _score_concept(tag, i, concept_codes, stock_chg, chg_map)
            ths_chg = _get_ths_chg(tag, concept_codes, i, chg_map)
            orig_code = concept_codes[i] if i < len(concept_codes) else ''
            scored_tags.append((tag, score, ths_chg, orig_code))

        scored_tags.sort(key=lambda x: x[1], reverse=True)

        tags = [t[0] for t in scored_tags]
        s['concept'] = '/'.join(tags)
        s['_concept_codes'] = [t[3] for t in scored_tags]

        board_chgs = []
        for tag_name, _sc, ths_chg, _code in scored_tags:
            if ths_chg is not None:
                board_chgs.append(str(round(ths_chg, 2)))
            else:
                board_chgs.append('')
        s['concept_board_chg'] = '/'.join(board_chgs)

        if scored_tags:
            best_tag, best_score, best_ths_chg, best_code = scored_tags[0]
            s['driving_concept'] = best_tag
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
    industry_count = {}
    for s in new_highs:
        ind = (s.get('industry', '') or '').strip()
        if ind:
            industry_count[ind] = industry_count.get(ind, 0) + 1
    ath_hot_industry = max(industry_count, key=industry_count.get) if industry_count else ''
    ath_hot_industry_cnt = industry_count.get(ath_hot_industry, 0)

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

    return new_highs, board_ranks_by_name, hottest
def fetch_popularity(new_highs):
    """Attach popularity rankings from Eastmoney (primary) and THS (supplementary)."""
    print("Fetching popularity rankings ...")
    ths_data = {}

    codes = [s['code'] for s in new_highs]
    stock_pairs = [(s['prefix'], s['code']) for s in new_highs]

    with ThreadPoolExecutor(max_workers=2) as executor:
        f_ths = executor.submit(_fetch_ths_popularity_for_stocks, codes, fetch_daily_kline)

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

        stock['em_rank'] = em.get('em_rank', 0)
        stock['em_rank_change'] = em.get('em_rank_change', 0)

        stock['ths_rank'] = ths.get('ths_rank', 0)
        stock['ths_rank_change'] = ths.get('ths_rank_change', 0)
        stock['ths_hot_value'] = ths.get('ths_hot_value', '0')
        stock['ths_analysis'] = ths.get('ths_analysis', '')

        existing = stock.get('recent_announcements', [])
        if not existing:
            ths_news = ths.get('ths_news', [])
            if ths_news:
                stock['recent_announcements'] = [{'text': t, 'url': ''} for t in ths_news]

        stock['popularity_rank'] = stock['em_rank']

        if stock['popularity_rank'] > 0:
            matched += 1

    print(f"  Matched {matched}/{len(new_highs)} new-high stocks with popularity data")
    return new_highs
def fetch_market_sentiment():
    """Fetch market sentiment indicators.
    Primary source: THS. Fallback: Eastmoney.
    """
    from datetime import date
    today_str = date.today().strftime('%Y%m%d')
    sentiment = {
        'limit_up': 0, 'limit_down': 0, 'broken_limit_up': 0, 'broken_rate': 0,
        'consecutive_limit_up': 0, 'advance': 0, 'decline': 0, 'flat': 0,
        'advance_decline_ratio': 0, 'cycle_phase': '', 'cycle_description': '',
    }

    # 1. Limit-up pool — THS primary, EM fallback
    try:
        count, consecutive = ths_fetch_limit_up_pool()
        sentiment['limit_up'] = count
        sentiment['consecutive_limit_up'] = consecutive
    except Exception as e:
        print(f"  [THS] 涨停池失败: {e}, 尝试东方财富...")
        try:
            count, consecutive = em_fetch_limit_up_pool(today_str)
            sentiment['limit_up'] = count
            sentiment['consecutive_limit_up'] = consecutive
        except Exception as e2:
            print(f"  [WARN] 涨停池获取全部失败: {e2}")

    # 2. Limit-down pool — THS primary, EM fallback
    try:
        sentiment['limit_down'] = ths_fetch_limit_down_pool()
    except Exception as e:
        print(f"  [THS] 跌停池失败: {e}, 尝试东方财富...")
        try:
            sentiment['limit_down'] = em_fetch_limit_down_pool(today_str)
        except Exception as e2:
            print(f"  [WARN] 跌停池获取全部失败: {e2}")

    # 3. Broken limit-up pool — THS primary, EM fallback
    try:
        sentiment['broken_limit_up'] = ths_fetch_broken_pool()
    except Exception as e:
        print(f"  [THS] 炸板池失败: {e}, 尝试东方财富...")
        try:
            sentiment['broken_limit_up'] = em_fetch_broken_pool(today_str)
        except Exception as e2:
            print(f"  [WARN] 炸板池获取全部失败: {e2}")

    # Calculate broken rate
    total_attempted = sentiment['limit_up'] + sentiment['broken_limit_up']
    if total_attempted > 0:
        sentiment['broken_rate'] = round(sentiment['broken_limit_up'] / total_attempted * 100, 1)

    # 4. Advance/Decline counts (Eastmoney only)
    try:
        advance, decline, flat = fetch_advance_decline()
        sentiment['advance'] = advance
        sentiment['decline'] = decline
        sentiment['flat'] = flat
        if decline > 0:
            sentiment['advance_decline_ratio'] = round(advance / decline, 2)
        elif advance > 0:
            sentiment['advance_decline_ratio'] = 99.0
        else:
            sentiment['advance_decline_ratio'] = 1.0
    except Exception as e:
        print(f"  [WARN] Failed to fetch advance/decline counts: {e}")

    # 5. Top heat theme from THS
    heat_info = ths_fetch_top_heat_theme()
    if heat_info:
        sentiment['top_heat_theme'] = heat_info['name']
        sentiment['top_heat_score'] = heat_info['heat_score']
        sentiment['top_heat_detail'] = heat_info['detail']

    # 6. Market hottest concept from THS
    hot_name, hot_chg = ths_fetch_market_hot_concept()
    if hot_name:
        sentiment['market_hot_concept'] = hot_name
        sentiment['market_hot_concept_chg'] = hot_chg

    # 7. Market hottest industry from THS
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

    br = sentiment.get('broken_rate', 0)
    if br > 50:
        score -= 2
    elif br > 35:
        score -= 1
    elif br < 20:
        score += 1

    clu = sentiment.get('consecutive_limit_up', 0)
    if clu == 0:
        score -= 2
    elif clu <= 3:
        score += 0
    elif clu <= 8:
        score += 2
    else:
        score += 3

    ld = sentiment.get('limit_down', 0)
    if ld > 30:
        score -= 2
    elif ld > 15:
        score -= 1
    elif ld < 5:
        score += 1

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
def main():
    print("=" * 60)
    print("A股历史新高股票筛选器")
    print("=" * 60)

    # Clear per-scan hfq cache
    clear_hfq_cache()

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

    current_phase = sentiment['cycle_phase']
    phase_consecutive = 0
    if current_phase:
        phase_consecutive = 1
        for entry in reversed(history):
            if entry.get('date') == today_date:
                continue
            if entry.get('cycle_phase') == current_phase:
                phase_consecutive += 1
            else:
                break

    sentiment['phase_consecutive'] = phase_consecutive
    sentiment['ice_consecutive'] = phase_consecutive if current_phase == '冰点' else 0

    if current_phase == '冰点' and phase_consecutive >= 2:
        num_map = {2: '二', 3: '三', 4: '四', 5: '五', 6: '六', 7: '七', 8: '八', 9: '九', 10: '十'}
        prefix = num_map.get(phase_consecutive, str(phase_consecutive))
        sentiment['display_phase'] = f'{prefix}冰'
    else:
        sentiment['display_phase'] = current_phase

    print(f"  Phase: {current_phase}, consecutive: {phase_consecutive}")

    if not sentiment_is_empty:
        history = [e for e in history if e.get('date') != today_date]
        history.append({
            'date': today_date,
            'cycle_phase': sentiment['cycle_phase'],
            'limit_up': sentiment['limit_up'],
            'limit_down': sentiment['limit_down'],
            'advance_decline_ratio': sentiment['advance_decline_ratio'],
        })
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

    # Step 1: Historical highs
    historical = fetch_all_historical_highs(stock_list)
    print(f"Got historical data for {len(historical)} stocks")

    # Step 2: Real-time data
    realtime = get_realtime_data(stock_list)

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
        with open(RESULT_FILE, 'w') as f:
            json.dump([], f)
        return

    # Step 4: Pre-fetch daily klines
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

    # Step 4b: Extract 924 reference prices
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

    # Step 6: Extra metrics
    new_highs = add_extra_metrics(new_highs, daily_klines_cache)

    # Step 7-10: Fetch data in parallel
    print("Fetching data (THS concepts, EM turnover, EM announcements) in parallel...")
    with ThreadPoolExecutor(max_workers=3) as executor:
        future_concepts = executor.submit(fetch_all_concepts, list(new_highs))
        future_turnover = executor.submit(fetch_free_float_turnover, list(new_highs))
        future_announcements = executor.submit(fetch_stock_announcements, list(new_highs), 14)

        concepts_result = future_concepts.result()
        turnover_result = future_turnover.result()
        announcements_result = future_announcements.result()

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

    # Assign driving concept
    new_highs, board_ranks, hottest = assign_driving_concept(new_highs)

    # Update sentiment with hottest data
    sentiment.update(hottest)
    sentiment_file = os.path.join(_DIR, 'market_sentiment.json')
    with open(sentiment_file, 'w') as f:
        json.dump(sentiment, f, ensure_ascii=False, indent=2)
    print(f"  Sentiment updated with hottest data and re-saved")

    # Save board rankings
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

    # Save results
    output = []
    for s in new_highs:
        row = {k: v for k, v in s.items() if not k.startswith('_')}
        if s.get('_concept_codes'):
            codes = s['_concept_codes']
            n_tags = len((s.get('concept', '') or '').split('/'))
            row['concept_codes'] = '/'.join(codes[:n_tags])
        output.append(row)
    with open(RESULT_FILE, 'w') as f:
        json.dump(output, f, ensure_ascii=False, indent=2)
    print(f"\nResults saved to {RESULT_FILE}")

if __name__ == '__main__':
    main()
