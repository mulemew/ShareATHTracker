#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据聚合层 - 封装所有数据源调用、并发调度、降级逻辑

fetch_data.py 只通过此模块访问数据，不直接调用任何具体数据源。
新增数据源时只需：1) 创建新的 datasources/xxx.py  2) 在此文件中接入调用。
"""

from concurrent.futures import ThreadPoolExecutor, as_completed, TimeoutError

from datasources import MAX_WORKERS, logger, session, TIMEOUT
from datasources import BATCH_TIMEOUT_LARGE, BATCH_TIMEOUT_MEDIUM, BATCH_TIMEOUT_SMALL, BATCH_TIMEOUT_MINI
from datasources import tencent, ths, eastmoney, easyquotation_ds

# 数据源健康状态 (每轮扫描由 check_datasource_health 更新)
_source_health = {'eastmoney': False, 'tencent': False, 'ths': False}


# =====================================================================
#  数据源连通性检查
# =====================================================================

def check_datasource_health():
    """检查关键数据源的可达性，返回 {source: bool} 和统一的 is_trading_day 判断。

    检测逻辑：
      1. 东方财富 (上证指数日K) — 必须可达，同时用于判断交易日
      2. 腾讯 (上证指数日K) — K线数据核心来源
      3. 同花顺 (涨停池) — 情绪数据主源，不可达时降级到 EM

    Returns:
        (health_dict, is_trading_day, last_trade_date)
        health_dict: {'eastmoney': bool, 'tencent': bool, 'ths': bool}
        is_trading_day: bool — 今天是否为交易日
        last_trade_date: str — 最近一个交易日日期 (YYYY-MM-DD)，用于统一引用
    """
    from datetime import date
    today_str = date.today().strftime('%Y-%m-%d')
    health = {'eastmoney': False, 'tencent': False, 'ths': False}
    is_trading = False
    last_trade_date = ''

    # 1. 东方财富 — 同时判断交易日
    try:
        url = ("https://push2his.eastmoney.com/api/qt/stock/kline/get"
               "?secid=1.000001&fields1=f1&fields2=f51&klt=101&fqt=0"
               "&end=20991231&lmt=1")
        r = session.get(url, timeout=TIMEOUT)
        last_trade_date = r.json()["data"]["klines"][-1].split(",")[0]
        is_trading = (last_trade_date == today_str)
        health['eastmoney'] = True
        logger.info(f"[health] 东方财富 OK, 最近交易日={last_trade_date}, 今日{'是' if is_trading else '非'}交易日")
    except Exception as e:
        logger.warning(f"[health] 东方财富不可达: {e}")

    # 2. 腾讯 — 快速拉取上证指数日K验证
    try:
        ref = tencent.fetch_daily_kline('sh', '000001', days=1)
        if ref and len(ref) > 0:
            health['tencent'] = True
            logger.info(f"[health] 腾讯 OK, 最近K线日期={ref[-1][0]}")
        else:
            logger.warning("[health] 腾讯返回空数据")
    except Exception as e:
        logger.warning(f"[health] 腾讯不可达: {e}")

    # 3. 同花顺 — 尝试拉取涨停池
    try:
        count, _ = ths.fetch_limit_up_pool()
        health['ths'] = True
        logger.info(f"[health] 同花顺 OK, 涨停数={count}")
    except Exception as e:
        logger.warning(f"[health] 同花顺不可达: {e}")

    # 周末快速判断 (EM 不可达时的后备)
    if not health['eastmoney']:
        weekday = date.today().weekday()
        if weekday >= 5:
            is_trading = False
            logger.info(f"[health] EM不可达但今天是周末，判定非交易日")
        elif health['tencent']:
            # 尝试用腾讯日K日期判断交易日
            try:
                ref = tencent.fetch_daily_kline('sh', '000001', days=1)
                if ref and len(ref) > 0:
                    last_trade_date = ref[-1][0]
                    is_trading = (last_trade_date == today_str)
                    logger.info(f"[health] 用腾讯判断交易日: 最近K线={last_trade_date}, 今日{'是' if is_trading else '非'}交易日")
                else:
                    is_trading = True
                    logger.warning("[health] 腾讯返回空K线，保守假定交易日")
            except Exception:
                is_trading = True
                logger.warning("[health] 腾讯交易日判断失败，保守假定交易日")
        else:
            # EM 和腾讯都不可达且非周末 → 保守假定为交易日
            is_trading = True
            logger.warning("[health] EM+腾讯均不可达且非周末，保守假定交易日")

    # 更新模块级健康状态，供 fallback 函数使用
    global _source_health
    _source_health = dict(health)

    total_ok = sum(health.values())
    logger.info(f"[health] 数据源检查完成: {total_ok}/3 可达, 交易日={is_trading}")
    return health, is_trading, last_trade_date


# =====================================================================
#  股票代码 & 实时行情
# =====================================================================

def get_all_codes():
    """获取全部 A 股代码列表。"""
    return easyquotation_ds.get_all_codes()


def get_realtime_data(stock_list):
    """获取实时行情。"""
    return easyquotation_ds.get_realtime_data(stock_list)


# =====================================================================
#  K 线数据 (东方财富主 → 腾讯备)
# =====================================================================

def clear_hfq_cache():
    """清除后复权月 K 缓存，每轮扫描开始时调用。"""
    tencent.clear_hfq_cache()
    eastmoney.clear_hfq_cache()


def _fetch_monthly_kline_with_fallback(prefix, code):
    """单只股票月K线: EM → Tencent (跳过已知不可达的数据源)"""
    if _source_health.get('eastmoney', False):
        res = eastmoney.fetch_monthly_kline(prefix, code)
        if res:
            return res
    return tencent.fetch_monthly_kline(prefix, code)


def _fetch_daily_kline_with_fallback(prefix, code, days=60):
    """单只股票日K线: EM → Tencent (跳过已知不可达的数据源)"""
    if _source_health.get('eastmoney', False):
        res = eastmoney.fetch_daily_kline(prefix, code, days)
        if res:
            return res
    return tencent.fetch_daily_kline(prefix, code, days)


def fetch_monthly_klines_batch(to_fetch):
    """批量获取月 K 线历史最高价。

    Args:
        to_fetch: [(prefix, code, board), ...]
    Returns:
        {code: result_dict}
    """
    results = {}
    total = len(to_fetch)
    done = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {}
        for prefix, code, board in to_fetch:
            f = executor.submit(_fetch_monthly_kline_with_fallback, prefix, code)
            futures[f] = (code, board)
        try:
            for future in as_completed(futures, timeout=BATCH_TIMEOUT_LARGE):
                code, board = futures[future]
                done += 1
                if done % 200 == 0:
                    print(f"  Progress: {done}/{total}")
                try:
                    res = future.result()
                    if res:
                        res['board'] = board
                        results[code] = res
                except Exception as e:
                    logger.warning(f"Monthly kline failed for {code}: {e}")
        except TimeoutError:
            print(f"  [WARN] fetch_monthly_klines_batch timeout ({BATCH_TIMEOUT_LARGE}s): {done}/{total} completed")
            for f in futures:
                if not f.done():
                    f.cancel()
    return results


def fetch_daily_kline(prefix, code, days=60):
    """获取单只股票日 K 线 (EM → Tencent)。"""
    return _fetch_daily_kline_with_fallback(prefix, code, days)


def prefetch_daily_klines(stocks, days=250):
    """批量预取日 K 线。

    Args:
        stocks: [{'prefix': ..., 'code': ...}, ...]
    Returns:
        {code: klines_list}
    """
    print(f"Pre-fetching daily klines ({days} days) for {len(stocks)} stocks...")
    cache = {}
    with ThreadPoolExecutor(max_workers=20) as executor:
        futures = {
            executor.submit(_fetch_daily_kline_with_fallback, s['prefix'], s['code'], days): s['code']
            for s in stocks
        }
        try:
            for f in as_completed(futures, timeout=BATCH_TIMEOUT_SMALL):
                code = futures[f]
                try:
                    klines = f.result()
                    if klines:
                        cache[code] = klines
                except Exception as e:
                    logger.warning(f"Daily kline prefetch failed for {code}: {e}")
        except TimeoutError:
            print(f"  [WARN] prefetch_daily_klines timeout ({BATCH_TIMEOUT_SMALL}s): {len(cache)}/{len(stocks)} fetched")
            for f in futures:
                if not f.done():
                    f.cancel()
    print(f"  Pre-fetched daily klines for {len(cache)}/{len(stocks)} stocks")
    return cache


def verify_candidates_batch(candidates, prefix_map, offline_mode=False):
    """批量验证创新高候选股票（重新拉取月 K + 日 K）。

    Args:
        candidates: [(code, rt_dict, hist_dict), ...]
        prefix_map: {code: prefix}
        offline_mode: 是否非交易时段
    Returns:
        (verified_dict, offline_mode)
        verified_dict: {code: (rt, hist, fresh, daily_ath, daily_ath_date)}
    """
    from datetime import date
    today_str = date.today().strftime('%Y-%m-%d')

    # offline_mode 由调用方 (fetch_data.py) 基于 preflight 结果统一决定，
    # 此处仅在 online 模式下做一次快速验证，避免盘前数据未更新的误判
    if not offline_mode:
        ref_klines = _fetch_daily_kline_with_fallback('sh', '000001', days=5)
        if ref_klines and ref_klines[-1][0] < today_str:
            offline_mode = True
            print(f"  Auto-corrected to offline: last kline date={ref_klines[-1][0]}, today={today_str}")
        elif not ref_klines:
            print("  Warning: could not fetch reference kline for verification")

    def _verify_one(item):
        code, rt, hist = item
        prefix = prefix_map.get(code, hist.get('prefix', 'sz'))
        fresh = _fetch_monthly_kline_with_fallback(prefix, code)
        daily_ath = 0
        daily_ath_date = ''
        daily_klines = _fetch_daily_kline_with_fallback(prefix, code, days=30)
        if daily_klines:
            bars = daily_klines[:-1] if offline_mode else [k for k in daily_klines if k[0] < today_str]
            for k in bars:
                try:
                    h = float(k[3])
                    if h > daily_ath:
                        daily_ath = h
                        daily_ath_date = k[0]
                except (ValueError, IndexError):
                    continue
        return code, rt, hist, fresh, daily_ath, daily_ath_date

    results = {}
    with ThreadPoolExecutor(max_workers=20) as executor:
        futures = [executor.submit(_verify_one, c) for c in candidates]
        try:
            for f in as_completed(futures, timeout=BATCH_TIMEOUT_MEDIUM):
                try:
                    code, rt, hist, fresh, daily_ath, daily_ath_date = f.result()
                    results[code] = (rt, hist, fresh, daily_ath, daily_ath_date)
                except Exception as e:
                    logger.warning(f"Verify candidate failed: {e}")
        except TimeoutError:
            print(f"  [WARN] verify_candidates_batch timeout ({BATCH_TIMEOUT_MEDIUM}s): {len(results)}/{len(candidates)} verified")
            for f in futures:
                if not f.done():
                    f.cancel()
    return results, offline_mode


def gain_from_low_hfq(prefix, code):
    """后复权计算距历史低点涨幅 (EM → Tencent，跳过已知不可达)。"""
    if _source_health.get('eastmoney', False):
        res = eastmoney.gain_from_low_hfq(prefix, code)
        if res is not None:
            return res
    return tencent.gain_from_low_hfq(prefix, code)


def ipo_price_hfq(prefix, code):
    """后复权 IPO 价格 (EM → Tencent，跳过已知不可达)。"""
    if _source_health.get('eastmoney', False):
        res = eastmoney.ipo_price_hfq(prefix, code)
        if res is not None:
            return res
    return tencent.ipo_price_hfq(prefix, code)


# =====================================================================
#  概念 & 行业 (同花顺 / 东方财富)
# =====================================================================

def fetch_all_concepts_batch(stocks):
    """批量获取 THS 行业 & 概念标签。

    Args:
        stocks: [{'code': ...}, ...]
    Returns:
        {code: (industry, concept, concept_codes, concept_chg_map, industry_codes)}
    """
    print(f"Fetching industry/concept from THS for {len(stocks)} stocks...")
    results = {}
    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = {
            executor.submit(ths.fetch_stock_concepts, s['code']): s['code']
            for s in stocks
        }
        try:
            for f in as_completed(futures, timeout=BATCH_TIMEOUT_SMALL):
                code = futures[f]
                try:
                    results[code] = f.result()
                except Exception as e:
                    logger.warning(f"THS concepts failed for {code}: {e}")
        except TimeoutError:
            print(f"  [WARN] fetch_all_concepts_batch timeout ({BATCH_TIMEOUT_SMALL}s): {len(results)}/{len(stocks)} fetched")
            for f in futures:
                if not f.done():
                    f.cancel()
    updated = sum(1 for v in results.values() if v[0] is not None)
    print(f"  Updated industry/concept for {updated}/{len(stocks)} stocks")
    return results


def fetch_concept_heat():
    """获取 THS 概念板块热度排名。
    Returns: (by_code, by_name, history_names)
    """
    return ths.fetch_concept_heat()


def fetch_concept_board_rankings():
    """获取东方财富概念板块涨跌排名。
    Returns: (by_name, by_code)
    """
    return eastmoney.fetch_concept_board_rankings()


def fetch_industry_ranking():
    """获取 THS 行业板块涨跌排名。
    Returns: [(code, name, change_pct), ...] sorted desc
    """
    return ths.fetch_industry_ranking()


# =====================================================================
#  换手率 & 公告 (东方财富)
# =====================================================================

def fetch_free_float_turnover_batch(stocks):
    """批量获取实际换手率（自由流通股本口径）。

    Args:
        stocks: [{'code': ..., 'turnover': ...}, ...]
    Returns:
        {code: actual_turnover}
    """
    print(f"Fetching actual turnover (free-float) for {len(stocks)} stocks...")
    results = {}
    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = [executor.submit(eastmoney.fetch_free_float_turnover_for_stock, s) for s in stocks]
        try:
            for f in as_completed(futures, timeout=BATCH_TIMEOUT_MEDIUM):
                try:
                    code, turnover = f.result()
                    if turnover is not None:
                        results[code] = turnover
                except Exception as e:
                    logger.warning(f"EM turnover failed: {e}")
        except TimeoutError:
            print(f"  [WARN] fetch_free_float_turnover_batch timeout ({BATCH_TIMEOUT_MEDIUM}s): {len(results)}/{len(stocks)} fetched")
            for f in futures:
                if not f.done():
                    f.cancel()
    print(f"  Updated actual turnover for {len(results)}/{len(stocks)} stocks")
    return results


def fetch_announcements_batch(stocks, days=14):
    """批量获取近期公告 + 新闻。

    Args:
        stocks: [{'code': ...}, ...]
        days: 公告回溯天数
    Returns:
        {code: combined_list}
    """
    from datetime import date, timedelta
    today = date.today().strftime('%Y-%m-%d')
    start_date = (date.today() - timedelta(days=days)).strftime('%Y-%m-%d')

    news_cache = eastmoney.get_news_cache()
    if news_cache['date'] != today:
        news_cache['date'] = today
        news_cache['data'] = {}

    cached = news_cache['data']
    to_fetch = [s for s in stocks if s['code'] not in cached]

    if not to_fetch:
        print(f"News/announcements: all {len(stocks)} stocks cached for today, skipping fetch")
        return {s['code']: cached.get(s['code'], []) for s in stocks}

    print(f"Fetching announcements + news ({start_date} ~ {today}) for {len(to_fetch)} stocks "
          f"({len(stocks) - len(to_fetch)} cached)...")

    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = [
            executor.submit(eastmoney.fetch_announcements_for_stock, s, start_date, today)
            for s in to_fetch
        ]
        try:
            for f in as_completed(futures, timeout=BATCH_TIMEOUT_SMALL):
                try:
                    code, items = f.result()
                    cached[code] = items
                except Exception as e:
                    logger.warning(f"EM announcements failed: {e}")
        except TimeoutError:
            fetched = sum(1 for s in to_fetch if s['code'] in cached)
            print(f"  [WARN] fetch_announcements_batch timeout ({BATCH_TIMEOUT_SMALL}s): {fetched}/{len(to_fetch)} fetched")
            for f in futures:
                if not f.done():
                    f.cancel()

    results = {}
    updated = 0
    for s in stocks:
        items = cached.get(s['code'], [])
        results[s['code']] = items
        if items:
            updated += 1
    print(f"  Found news/announcements for {updated}/{len(stocks)} stocks")
    return results


# =====================================================================
#  批量enrichment并行调度 (概念 + 换手率 + 公告)
# =====================================================================

def fetch_enrichment_parallel(stocks, ann_days=14):
    """并行获取概念、换手率、公告三类数据。

    Args:
        stocks: [{'code': ..., 'turnover': ..., ...}, ...]
        ann_days: 公告回溯天数
    Returns:
        (concepts_result, turnover_result, announcements_result)
    """
    print("Fetching concepts, turnover, announcements in parallel...")
    with ThreadPoolExecutor(max_workers=3) as executor:
        f_concepts = executor.submit(fetch_all_concepts_batch, stocks)
        f_turnover = executor.submit(fetch_free_float_turnover_batch, stocks)
        f_ann = executor.submit(fetch_announcements_batch, stocks, ann_days)

        try:
            concepts_result = f_concepts.result(timeout=BATCH_TIMEOUT_LARGE)
        except Exception as e:
            print(f"  [WARN] Concepts batch failed/timeout: {e}")
            concepts_result = {}
        try:
            turnover_result = f_turnover.result(timeout=BATCH_TIMEOUT_LARGE)
        except Exception as e:
            print(f"  [WARN] Turnover batch failed/timeout: {e}")
            turnover_result = {}
        try:
            announcements_result = f_ann.result(timeout=BATCH_TIMEOUT_LARGE)
        except Exception as e:
            print(f"  [WARN] Announcements batch failed/timeout: {e}")
            announcements_result = {}

    return concepts_result, turnover_result, announcements_result


# =====================================================================
#  人气排名 (东方财富 + 同花顺)
# =====================================================================

def fetch_popularity_batch(stocks):
    """批量获取人气排名：东方财富逐只 + 同花顺逐只，双源并行。

    Args:
        stocks: [{'prefix': ..., 'code': ...}, ...]
    Returns:
        (em_data, ths_data) — 各为 {code: {rank_info}}
    """
    print("Fetching popularity rankings ...")
    codes = [s['code'] for s in stocks]
    stock_pairs = [(s['prefix'], s['code']) for s in stocks]

    with ThreadPoolExecutor(max_workers=2) as executor:
        f_ths = executor.submit(
            ths.fetch_popularity_for_stocks, codes, tencent.fetch_daily_kline,
        )

        def _fetch_all_em():
            result = {}
            with ThreadPoolExecutor(max_workers=10) as inner:
                futures = {
                    inner.submit(eastmoney.fetch_stock_rank, p, c): c
                    for p, c in stock_pairs
                }
                try:
                    for f in as_completed(futures, timeout=BATCH_TIMEOUT_SMALL):
                        code = futures[f]
                        try:
                            res = f.result()
                            if res:
                                result[code] = res
                        except Exception as e:
                            logger.warning(f"EM stock rank failed for {code}: {e}")
                except TimeoutError:
                    print(f"  [WARN] EM popularity timeout ({BATCH_TIMEOUT_SMALL}s): {len(result)}/{len(stock_pairs)} fetched")
                    for f in futures:
                        if not f.done():
                            f.cancel()
            return result

        f_em = executor.submit(_fetch_all_em)
        try:
            em_data = f_em.result(timeout=BATCH_TIMEOUT_MEDIUM)
        except Exception as e:
            print(f"  [WARN] EM popularity batch failed/timeout: {e}")
            em_data = {}
        try:
            ths_data = f_ths.result(timeout=BATCH_TIMEOUT_MEDIUM)
        except Exception as e:
            print(f"  [WARN] THS popularity batch failed/timeout: {e}")
            ths_data = {}

    print(f"  Eastmoney per-stock: {len(em_data)} stocks, THS per-stock: {len(ths_data)} stocks")
    return em_data, ths_data


# =====================================================================
#  市场情绪 (同花顺主 + 东方财富备)
# =====================================================================

def fetch_market_sentiment_data():
    """获取市场情绪原始数据（涨跌停池、涨跌家数、热门题材等）。

    降级逻辑：涨跌停池以同花顺为主，失败时自动切换东方财富。
    Returns:
        dict — 原始情绪指标，不含周期判断
    """
    from datetime import date
    today_str = date.today().strftime('%Y%m%d')

    sentiment = {
        'limit_up': 0, 'limit_down': 0, 'broken_limit_up': 0,
        'consecutive_limit_up': 0, 'advance': 0, 'decline': 0, 'flat': 0,
    }

    # 1. 涨停池 — THS primary, EM fallback
    try:
        count, consecutive = ths.fetch_limit_up_pool()
        sentiment['limit_up'] = count
        sentiment['consecutive_limit_up'] = consecutive
    except Exception as e:
        if _source_health.get('eastmoney', False):
            print(f"  [THS] 涨停池失败: {e}, 尝试东方财富...")
            try:
                count, consecutive = eastmoney.fetch_limit_up_pool_fallback(today_str)
                sentiment['limit_up'] = count
                sentiment['consecutive_limit_up'] = consecutive
            except Exception as e2:
                print(f"  [WARN] 涨停池获取全部失败: {e2}")
        else:
            print(f"  [WARN] 涨停池获取失败 (THS: {e}, EM不可达)")

    # 2. 跌停池 — THS primary, EM fallback
    try:
        sentiment['limit_down'] = ths.fetch_limit_down_pool()
    except Exception as e:
        if _source_health.get('eastmoney', False):
            print(f"  [THS] 跌停池失败: {e}, 尝试东方财富...")
            try:
                sentiment['limit_down'] = eastmoney.fetch_limit_down_pool_fallback(today_str)
            except Exception as e2:
                print(f"  [WARN] 跌停池获取全部失败: {e2}")
        else:
            print(f"  [WARN] 跌停池获取失败 (THS: {e}, EM不可达)")

    # 3. 炸板池 — THS primary, EM fallback
    try:
        sentiment['broken_limit_up'] = ths.fetch_broken_pool()
    except Exception as e:
        if _source_health.get('eastmoney', False):
            print(f"  [THS] 炸板池失败: {e}, 尝试东方财富...")
            try:
                sentiment['broken_limit_up'] = eastmoney.fetch_broken_pool_fallback(today_str)
            except Exception as e2:
                print(f"  [WARN] 炸板池获取全部失败: {e2}")
        else:
            print(f"  [WARN] 炸板池获取失败 (THS: {e}, EM不可达)")

    # 4. 涨跌家数 (EM only)
    if _source_health.get('eastmoney', False):
        try:
            advance, decline, flat = eastmoney.fetch_advance_decline()
            sentiment['advance'] = advance
            sentiment['decline'] = decline
            sentiment['flat'] = flat
        except Exception as e:
            print(f"  [WARN] Failed to fetch advance/decline counts: {e}")
    else:
        print("  [INFO] 涨跌家数跳过 (EM不可达)")

    # 5. 最热题材 (THS)
    heat_info = ths.fetch_top_heat_theme()
    if heat_info:
        sentiment['top_heat_theme'] = heat_info['name']
        sentiment['top_heat_score'] = heat_info['heat_score']
        sentiment['top_heat_detail'] = heat_info['detail']

    # 6. 市场最热概念 (THS)
    hot_name, hot_chg, hot_lu_num = ths.fetch_market_hot_concept()
    if hot_name:
        sentiment['market_hot_concept'] = hot_name
        sentiment['market_hot_concept_chg'] = hot_chg
        sentiment['market_hot_concept_lu_num'] = hot_lu_num

    # 7. 市场最热行业 (THS)
    try:
        industry_ranking = ths.fetch_industry_ranking()
        if industry_ranking:
            top = industry_ranking[0]
            sentiment['market_hot_industry'] = top[1]
            sentiment['market_hot_industry_chg'] = top[2]
            print(f"  [THS] 市场最热行业: {top[1]} ({top[2]:+.2f}%)")
    except Exception as e:
        print(f"  [WARN] Failed to fetch THS industry ranking: {e}")

    return sentiment


def fetch_sentiment_for_date(date_str):
    """获取指定日期的涨停/跌停/炸板数据（仅东方财富，用于历史回补）。

    Args:
        date_str: 日期字符串，格式 YYYYMMDD
    Returns:
        dict with limit_up, limit_down, broken_limit_up, consecutive_limit_up
        or None if the date has no data (non-trading day).
    """
    try:
        zt_pool = []
        try:
            url = f'https://push2ex.eastmoney.com/getTopicZTPool?ut=7eea3edcaed734bea9c3&dpt=wz.ztzt&Sessionl=&sort=fbt:asc&date={date_str}'
            from datasources import session, TIMEOUT
            headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'}
            r = session.get(url, timeout=TIMEOUT, headers=headers)
            zt_pool = (r.json().get('data') or {}).get('pool', [])
        except Exception:
            pass

        limit_up = len(zt_pool)

        # Non-trading day check
        if limit_up == 0:
            return None

        consecutive_limit_up = len([s for s in zt_pool if s.get('zbc', 0) >= 2])

        limit_down = 0
        try:
            limit_down = eastmoney.fetch_limit_down_pool_fallback(date_str)
        except Exception:
            pass

        broken_limit_up = 0
        try:
            broken_limit_up = eastmoney.fetch_broken_pool_fallback(date_str)
        except Exception:
            pass

        return {
            'limit_up': limit_up,
            'limit_down': limit_down,
            'broken_limit_up': broken_limit_up,
            'consecutive_limit_up': consecutive_limit_up,
        }
    except Exception as e:
        logger.warning(f"fetch_sentiment_for_date({date_str}) failed: {e}")
        return None
