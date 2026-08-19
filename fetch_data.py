#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
A股历史新高股票筛选器 - 主流水线

Pipeline:
  Step 0:  获取市场情绪指标 (涨停/跌停/连板/涨跌比)
  Step 1:  获取全部A股代码
  Step 2:  获取历史月K线最高价 (带增量缓存)
  Step 3:  获取实时行情, 与历史最高价比较
  Step 4:  两阶段筛选: 缓存快筛 → 重新拉取K线验证
  Step 5:  预取日K线 (250天, 并行)
  Step 6:  计算11项指标 (回落/连板/MA偏离/牛市涨幅/强度评分等)
  Step 7:  计算扩展指标 (ATH连续天数/MA跌破分析/前高间隔等)
  Step 8-10: 并行获取概念行业/换手率/公告新闻
  Step 11: 匹配驱动题材 (多因子评分)
  Step 12: 获取人气排名 (东财+同花顺)
"""

import json
import os
import logging

# 确保 logging 在模块导入前配置 (standalone 运行时需要)
if not logging.root.handlers:
    import log_config
    log_config.configure()

from datasources import aggregator

logger = logging.getLogger('fetch_data')

# 单行摘要走独立 logger —— 非 verbose 模式下 'fetch_data' 会被压到 WARNING，
# 但每轮的结论必须始终可见 (见 log_config.py)
summary = logging.getLogger('scan')

# --- Config ---
_DIR = os.path.dirname(os.path.abspath(__file__))
CACHE_FILE = os.path.join(_DIR, 'historical_highs.json')
RESULT_FILE = os.path.join(_DIR, 'new_high_stocks.json')
SENTIMENT_HISTORY_FILE = os.path.join(_DIR, 'sentiment_history.json')

# 情绪历史回补的墙钟预算 (秒)。回补是逐日串行请求，冷启动最坏要补 ~30 个交易日；
# 超预算就停下，剩余日期下轮继续，避免把首轮扫描拖到被超时杀掉。
BACKFILL_BUDGET_SECONDS = 90

# 单轮扫描的硬预算 (秒)。这是**约束**，不是观测值 —— 扫描一开始就定下
# 截止时刻，之后每个批次能用的时间是 min(自己的预算, 距截止还剩多少)，
# 富化类的可选阶段在时间不够时整段跳过。核心链路 (实时行情 -> 筛新高 ->
# 算指标 -> 落检查点) 受保护，永远会跑完。
# 月K缓存重建**整段不计入**这个预算 —— 它只在冷启动/新股上市时才有活干，
# 跑多久都不影响稳态。用"缓存覆盖数够不够"这种阈值来切换预算是错的:
# 总有几百只票 (次新/停牌/退市) 永远拉不到月K，覆盖数到不了阈值，
# 于是每轮都走宽预算，稳态就再也回不到每分钟了。
PIPELINE_BUDGET_SECONDS = float(os.environ.get('PIPELINE_BUDGET', '50'))
# 可选阶段至少要剩这么多秒才启动，否则直接跳过
OPTIONAL_STAGE_MIN_SECONDS = 6

_initialized = False          # 情绪回补仅首次成功后置 True
_last_health = None           # 最近一次健康检查结果 (dict)
_last_is_trading_day = None   # 最近一次交易日判断 (bool)
_last_trade_date = ''         # 最近交易日日期 (YYYY-MM-DD)


def _log_summary(new_high_count, sentiment=None, note='', coverage=None,
                 core_sec=None, total_sec=None):
    """每轮扫描的单行结论。非 verbose 模式下这是唯一一行 INFO。

    coverage=(已缓存, 全市场): 月K缓存没建满时必须显式标出 —— Pass 1 只在
    已缓存的股票里筛候选，缓存不全时"新高 0 只"是缓存的问题而不是行情的
    问题。线上因为没这个信息，排查花了很久。

    core_sec/total_sec: 核心链路耗时 / 整轮耗时。分开报是因为这两个数
    回答的是不同的问题 —— 报告多久刷新一次由**核心**决定 (检查点一落盘
    发布线程就出报告)，整轮耗时里的差额全是富化，慢了也只是少几个字段。
    只看总耗时会把"报告更新慢"和"附加信息慢"混为一谈。
    这行摘要走 'scan' logger，非 verbose 模式下也不会被压掉。
    """
    parts = [f"新高 {new_high_count} 只"]
    if core_sec is not None:
        timing = f"核心 {core_sec:.1f}s"
        if total_sec is not None:
            timing += f"/总 {total_sec:.1f}s"
        parts.append(timing)
    if coverage and coverage[0] < coverage[1] * 0.95:
        parts.insert(0, f"⚠ 月K缓存仅 {coverage[0]}/{coverage[1]} 只，结果不完整")
    if sentiment:
        parts.append(f"涨停 {sentiment.get('limit_up', 0)} "
                     f"跌停 {sentiment.get('limit_down', 0)} "
                     f"炸板 {sentiment.get('broken_rate', 0)}%")
        phase = sentiment.get('display_phase') or sentiment.get('cycle_phase')
        if phase:
            parts.append(f"周期 {phase}")
    if _last_health:
        ok = sum(1 for v in _last_health.values() if v)
        parts.append(f"数据源 {ok}/{len(_last_health)}")
    if note:
        parts.append(note)
    summary.info("扫描完成 | " + " | ".join(parts))


def _serialize(new_highs):
    """新高列表 -> 可写盘的 JSON 结构 (剔除下划线开头的内部字段)。

    检查点和终版共用同一份序列化逻辑，保证两者字段完全一致。
    """
    output = []
    for s in new_highs:
        row = {k: v for k, v in s.items() if not k.startswith('_')}
        if s.get('_concept_codes'):
            codes = s['_concept_codes']
            n_tags = len((s.get('concept', '') or '').split('/'))
            row['concept_codes'] = '/'.join(codes[:n_tags])
        output.append(row)
    return output


def _write_json_atomic(path, data, **dump_kwargs):
    """先写临时文件再 os.replace — 避免写到一半被中断留下损坏的 JSON。

    historical_highs.json 尤其重要: 它是全市场 ~5000 只的月K缓存，
    损坏后要重跑一次全量扫描才能重建。
    """
    import tempfile
    dump_kwargs.setdefault('ensure_ascii', False)
    directory = os.path.dirname(os.path.abspath(path))
    fd, tmp_path = tempfile.mkstemp(dir=directory, suffix='.tmp')
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as f:
            json.dump(data, f, **dump_kwargs)
        os.replace(tmp_path, path)
    except Exception:
        if os.path.exists(tmp_path):
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
        raise


def preflight_check():
    """启动前检查数据源连通性，缓存交易日判断。

    Returns:
        (health, is_trading_day, last_trade_date)
    """
    global _last_health, _last_is_trading_day, _last_trade_date
    health, is_td, ltd, warnings = aggregator.check_datasource_health()
    _last_health = health
    _last_is_trading_day = is_td
    _last_trade_date = ltd

    for w in warnings:
        logger.warning(f"[preflight] {w}")

    return health, is_td, ltd


def _is_in_trading_hours():
    """判断当前是否在交易时段 (09:15 ~ 15:05 CST)。

    仅判断时间窗口，不判断是否为交易日。
    交易日判断统一使用 preflight_check 的结果。
    """
    from datetime import datetime, timezone, timedelta, time as dt_time
    CST = timezone(timedelta(hours=8))
    t = datetime.now(CST).time()
    return dt_time(9, 15) <= t <= dt_time(15, 5)


def fetch_all_historical_highs(stock_list):
    """Fetch historical highs for all stocks using monthly klines"""
    cached = {}
    if os.path.exists(CACHE_FILE):
        with open(CACHE_FILE, 'r') as f:
            cached = json.load(f)
        logger.info(f"Loaded {len(cached)} cached entries")

    results = dict(cached)
    to_fetch = [(p, c, b) for p, c, b in stock_list if c not in cached]

    if not to_fetch:
        logger.info("All stocks cached, skipping full fetch")
        return results

    logger.info(f"Fetching monthly klines for {len(to_fetch)} stocks...")
    fresh = aggregator.fetch_monthly_klines_batch(to_fetch)
    results.update(fresh)

    _write_json_atomic(CACHE_FILE, results)
    logger.info(f"Cached {len(results)} stocks to {CACHE_FILE}")

    return results
def find_new_high_stocks(historical, realtime, stock_list, offline_mode=False):
    """Find stocks that hit all-time high today.
    Two-pass approach:
      Pass 1: Use cached ATH for quick filtering (candidates)
      Pass 2: Re-fetch monthly klines for candidates to verify & update cache
    Returns:
      (new_highs, daily_klines_cache, verify_cov)
      daily_klines_cache: 来自 verify 阶段，供后续直接使用
      verify_cov: (已验证数, 候选数) —— 调用方据此区分"真的没有新高"和
                  "候选一个都没验完"。空列表在这两种情况下长得一模一样，
                  但前者该写盘、后者绝不能写盘 (会覆盖掉上一轮的正确结果)。
    """
    board_map = {c: b for _, c, b in stock_list}
    prefix_map = {c: p for p, c, _ in stock_list}

    # --- Pass 1: Quick filter using cached ATH ---
    candidates = []
    for code, rt in realtime.items():
        if code not in historical:
            continue
        hist = historical[code]
        if hist.get('month_count', 0) < 6:
            continue
        today_high = rt.get('high', 0)
        if today_high <= 0:
            continue
        prev_ath = hist.get('all_time_high', 0)
        if today_high >= prev_ath:
            candidates.append((code, rt, hist))

    if not candidates:
        return [], {}, (0, 0)

    # --- Pass 2: Re-fetch monthly + daily klines to verify ---
    logger.info(f"Pass 1: {len(candidates)} candidates from cache, verifying with fresh klines...")

    cached = {}
    if os.path.exists(CACHE_FILE):
        with open(CACHE_FILE, 'r') as f:
            cached = json.load(f)

    verified_results, offline_mode, daily_klines_cache = aggregator.verify_candidates_batch(
        candidates, prefix_map, offline_mode,
    )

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
            # 过滤 ST / *ST 股票
            if name.upper().startswith('ST') or name.upper().startswith('*ST'):
                logger.debug(f"[FILTERED] {code} {name} - ST股票，跳过")
                continue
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
            logger.debug(f"[FILTERED] {code} {rt.get('name','')} - cached ATH={hist.get('all_time_high',0):.2f}, "
                  f"fresh ATH={true_ath:.2f}, today_high={today_high:.2f}")

    if cache_updated:
        _write_json_atomic(CACHE_FILE, cached)
        logger.info(f"Cache updated ({len(cached)} stocks)")

    logger.info(f"Pass 2: {len(new_highs)} verified new-high stocks "
                f"({len(verified_results)}/{len(candidates)} 候选完成验证)")
    return new_highs, daily_klines_cache, (len(verified_results), len(candidates))
def prefetch_daily_klines(new_highs, days=250):
    """Pre-fetch daily klines for all new-high stocks in parallel."""
    return aggregator.prefetch_daily_klines(new_highs, days)
def calculate_metrics(new_highs, daily_klines_cache=None):
    """For each new-high stock, calculate detailed metrics from pre-fetched klines."""
    logger.info(f"Calculating metrics for {len(new_highs)} new-high stocks...")
    if daily_klines_cache is None:
        daily_klines_cache = {}

    results = []
    for stock in new_highs:
      try:
        klines = daily_klines_cache.get(stock['code'])
        if not klines:
            klines = aggregator.fetch_daily_kline(stock['prefix'], stock['code'], days=120)
        if not klines or len(klines) < 5:
            results.append(stock)
            continue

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
            results.append(stock)
            continue

        current_close = closes[-1]
        today_high = stock['today_high']

        # 1. Pullback from high (使用实时价格，K线收盘价盘中可能滞后)
        now_price = stock.get('now_price', 0) or current_close
        pullback_pct = round((today_high - now_price) / today_high * 100, 2)
        stock['pullback_pct'] = pullback_pct

        # 2. Consecutive new high days
        #    确保最后一根K线使用实时最高价（盘中K线可能滞后）
        #    注意：如果K线不含当天（如THS盘后），需要追加而非覆盖
        from datetime import datetime as _dt, timezone as _tz, timedelta as _td
        _today_str = _dt.now(_tz(_td(hours=8))).strftime('%Y-%m-%d')
        if dates[-1] == _today_str:
            # 当天K线已存在，用实时最高价更新
            if today_high > highs[-1]:
                highs[-1] = today_high
        else:
            # 当天K线缺失（盘后THS等源不含当天），追加当天数据
            dates.append(_today_str)
            closes.append(now_price)
            highs.append(today_high)
            volumes.append(0)
        # 每天高点比前一天高即算"新高日"，从末尾往前数连续新高日天数
        n_h = len(highs)
        consecutive_days = 0
        i = n_h - 1
        while i > 0:
            if highs[i] > highs[i - 1]:
                consecutive_days += 1
                i -= 1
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
            gfl = aggregator.gain_from_low_hfq(stock.get('prefix', ''), stock.get('code', ''))
            stock['gain_from_low'] = gfl if gfl is not None else 0
        else:
            stock['gain_from_low'] = 0

        # 7. Gain since 924
        if 'gain_since_924' not in stock or 'price_at_924' not in stock:
            bull_start_close = None
            for idx, d in enumerate(dates):
                if d >= '2024-09-24':
                    bull_start_close = closes[idx]
                    break
            if bull_start_close is None and len(closes) > 0:
                bull_start_close = closes[0]
                stock['bull_start_note'] = f'earliest: {dates[0]}'
            if bull_start_close and bull_start_close > 0:
                stock['gain_since_924'] = round((current_close - bull_start_close) / bull_start_close * 100, 2)
                stock['price_at_924'] = bull_start_close
            else:
                stock['gain_since_924'] = 0

        # 8. IPO price
        fo = stock.get('first_open', 0)
        if fo < 0:
            hfq_price = aggregator.ipo_price_hfq(stock.get('prefix', ''), stock.get('code', ''))
            stock['ipo_price'] = hfq_price if hfq_price and hfq_price > 0 else 0
        else:
            stock['ipo_price'] = fo

        # 9. MAs
        if len(closes) >= 20:
            ma20 = sum(closes[-20:]) / 20
            stock['ma20'] = round(ma20, 2)
            stock['ma20_deviation'] = round((current_close - ma20) / ma20 * 100, 2)
        if len(closes) >= 10:
            ma10 = sum(closes[-10:]) / 10
            stock['ma10'] = round(ma10, 2)

        # 10. Volume ratio
        if len(volumes) >= 6:
            avg_vol_5 = sum(volumes[-6:-1]) / 5
            if avg_vol_5 > 0:
                stock['volume_ratio'] = round(volumes[-1] / avg_vol_5, 2)

        # 11. Strength score (composite)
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

        results.append(stock)
      except Exception as e:
        logger.warning(f"calculate_metrics failed for {stock.get('code', '?')}: {e}")

    return results
def add_extra_metrics(new_highs, daily_klines_cache=None):
    """Add extra metrics: days since prev ATH, MA breaks, consecutive streaks"""
    from datetime import datetime
    logger.info("Calculating extra metrics (ATH streaks, MA breaks)...")
    if daily_klines_cache is None:
        daily_klines_cache = {}

    results = []
    for stock in new_highs:
      try:
        code = stock['code']
        prefix = stock['prefix']

        klines = daily_klines_cache.get(code)
        if not klines:
            klines = aggregator.fetch_daily_kline(prefix, code, days=250)
        if not klines or len(klines) < 5:
            stock.update({'days_since_prev_ath': -1, 'true_consecutive_ath_days': 0,
                          'longest_daily_higher_high': stock.get('consecutive_new_high_days', 0),
                          'broke_ma5_after_ath': False, 'broke_ma10_after_ath': False, 'broke_ma20_after_ath': False})
            results.append(stock)
            continue

        dates, closes, highs = [], [], []
        for k in klines:
            try:
                dates.append(k[0])
                closes.append(float(k[2]))
                highs.append(float(k[3]))
            except Exception as e:
                logger.debug(f"Bad kline data for {code}: {e}")
                continue

        n = len(highs)
        if n < 5:
            results.append(stock)
            continue

        prev_ath_from_monthly = stock.get('_monthly_ath_excl', 0)

        # 确保最后一根K线使用实时最高价（盘中K线可能滞后于实时行情）
        # 注意：如果K线不含当天（如THS盘后），需要追加而非覆盖
        today_high = stock.get('today_high', 0)
        from datetime import datetime as _dt, timezone as _tz, timedelta as _td
        _today_str = _dt.now(_tz(_td(hours=8))).strftime('%Y-%m-%d')
        if today_high > 0:
            if dates[-1] == _today_str:
                if today_high > highs[-1]:
                    highs[-1] = today_high
            else:
                dates.append(_today_str)
                closes.append(stock.get('now_price', 0) or closes[-1])
                highs.append(today_high)
        n = len(highs)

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
            except Exception as e:
                logger.warning(f"Date parse failed for {code} prev_ath: {e}")
                stock['days_since_prev_ath'] = -1
        else:
            prev_ath_month = stock.get('_monthly_ath_excl_date', '')
            if prev_ath_month:
                try:
                    today_dt = datetime.strptime(dates[-1], '%Y-%m-%d')
                    prev_dt = datetime.strptime(prev_ath_month, '%Y-%m-%d')
                    stock['days_since_prev_ath'] = (today_dt - prev_dt).days
                    stock['prev_ath_date'] = prev_ath_month
                except Exception as e:
                    logger.warning(f"Date parse failed for {code} monthly_ath: {e}")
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

        results.append(stock)
      except Exception as e:
        logger.warning(f"add_extra_metrics failed for {stock.get('code', '?')}: {e}")

    return results
def _apply_concepts(new_highs, results):
    """Apply fetched concept data to new-high stocks."""
    updated = 0
    for s in new_highs:
        if s['code'] in results:
            ind, con, codes, chg_map, ind_codes, _ind_names = results[s['code']]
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
    return new_highs


def _apply_turnover(new_highs, results):
    """Apply fetched turnover data to new-high stocks."""
    for s in new_highs:
        if s['code'] in results:
            s['turnover'] = results[s['code']]
    return new_highs


def _apply_announcements(new_highs, results):
    """Apply fetched announcement data to new-high stocks."""
    for s in new_highs:
        s['recent_announcements'] = results.get(s['code'], [])
    return new_highs


def fetch_all_concepts(new_highs):
    """Fetch industry & concept for all new-high stocks from THS."""
    results = aggregator.fetch_all_concepts_batch(new_highs)
    return _apply_concepts(new_highs, results)


def fetch_free_float_turnover(new_highs):
    """Fetch actual turnover rate based on free-float shares."""
    results = aggregator.fetch_free_float_turnover_batch(new_highs)
    return _apply_turnover(new_highs, results)


def fetch_stock_announcements(new_highs, days=14):
    """Fetch recent announcements AND news for each new-high stock."""
    results = aggregator.fetch_announcements_batch(new_highs, days)
    return _apply_announcements(new_highs, results)
def assign_driving_concept(new_highs):
    """For each stock, determine the most relevant 'driving concept' today."""
    logger.info("Determining driving concept for each stock...")

    # --- Fetch THS concept heat rankings ---
    heat_by_code, heat_by_name, heat_history_names = aggregator.fetch_concept_heat()
    max_heat = max((v['heat_score'] for v in heat_by_code.values()), default=1.0) or 1.0

    # --- 计算持续强势题材 (基于 THS 接口 days 字段) ---
    persistent_concepts = aggregator.compute_persistent_hot_concepts(heat_by_name)
    if persistent_concepts:
        top3 = ', '.join(f"{c['name']}(连续{c['days']}天)" for c in persistent_concepts[:3])
        logger.info(f"持续强势题材 TOP3: {top3}")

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
        # 行业板块: 881/884 统一用 stock.industry (即 884 细分名)
        # 这样 ths_industry_pool 里 881 的涨跌幅会挂在 884 名下
        for ic in ind_codes:
            if ic not in board_id_to_name:
                board_id_to_name[ic] = industry_name
        for bid_str, chg in chg_map.items():
            prefix = bid_str[:3]
            if prefix in ('885', '886') and bid_str not in ths_board_pool:
                name = board_id_to_name.get(bid_str, '')
                if name and chg is not None:
                    ths_board_pool[bid_str] = {'name': name, 'chg': chg}
            elif prefix in ('881', '884') and bid_str not in ths_industry_pool:
                name = board_id_to_name.get(bid_str, '')
                if name:
                    ths_industry_pool[bid_str] = {'name': name, 'chg': chg if chg is not None else 0.0}

    sorted_boards = sorted(ths_board_pool.items(), key=lambda x: x[1]['chg'], reverse=True)
    board_ranks_by_name = {}
    board_ranks_by_id = {}
    for rank, (bid, info) in enumerate(sorted_boards, 1):
        board_ranks_by_name[info['name']] = {'rank': rank, 'change_pct': info['chg'], 'id': bid}
        board_ranks_by_id[bid] = {'rank': rank, 'change_pct': info['chg'], 'name': info['name']}

    total_boards = max(len(board_ranks_by_name), 1)
    logger.info(f"Built THS board rankings: {len(board_ranks_by_name)} concept boards from new-high stocks")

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
    logger.info(f"Driving concepts assigned: {scored_driving}/{total} "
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

    # 新高最热题材: 基于各股票的驱动题材 (driving_concept) 统计
    driving_count = {}
    for s in new_highs:
        dc = (s.get('driving_concept', '') or '').strip()
        if dc:
            driving_count[dc] = driving_count.get(dc, 0) + 1
    ath_hot_concept = max(driving_count, key=driving_count.get) if driving_count else ''
    ath_hot_concept_cnt = driving_count.get(ath_hot_concept, 0)

    hottest = {
        'ath_hot_industry': ath_hot_industry,
        'ath_hot_industry_cnt': ath_hot_industry_cnt,
        'ath_hot_concept': ath_hot_concept,
        'ath_hot_concept_cnt': ath_hot_concept_cnt,
    }
    logger.info(f"Hottest: ATH industry={ath_hot_industry}({ath_hot_industry_cnt}), "
          f"ATH concept={ath_hot_concept}({ath_hot_concept_cnt})")

    # Build industry index change map (name -> chg%)
    industry_chg_map = {}
    for _bid, info in ths_industry_pool.items():
        name = info['name']
        if name:
            industry_chg_map[name] = round(info['chg'], 2)

    return new_highs, board_ranks_by_name, hottest, persistent_concepts, industry_chg_map, heat_by_name
def fetch_popularity(new_highs):
    """Attach popularity rankings from Eastmoney, THS and Xueqiu."""
    em_data, ths_data, xq_data = aggregator.fetch_popularity_batch(new_highs)

    matched = 0
    for stock in new_highs:
        code = stock['code']
        em = em_data.get(code, {})
        ths_info = ths_data.get(code, {})
        xq_info = xq_data.get(code, {})

        stock['em_rank'] = em.get('em_rank', 0)
        stock['em_rank_change'] = em.get('em_rank_change', 0)

        stock['ths_rank'] = ths_info.get('ths_rank', 0)
        stock['ths_rank_change'] = ths_info.get('ths_rank_change', 0)
        stock['ths_hot_value'] = ths_info.get('ths_hot_value', '0')
        stock['ths_analysis'] = ths_info.get('ths_analysis', '')

        stock['xq_rank'] = xq_info.get('xq_rank', 0)
        stock['xq_follow'] = xq_info.get('xq_follow', 0)
        stock['xq_tweet'] = xq_info.get('xq_tweet', 0)
        stock['xq_follow7d'] = xq_info.get('xq_follow7d', 0)
        stock['xq_rank_change'] = xq_info.get('xq_rank_change', 0)

        existing = stock.get('recent_announcements', [])
        if not existing:
            ths_news = ths_info.get('ths_news', [])
            if ths_news:
                stock['recent_announcements'] = [{'text': t, 'url': ''} for t in ths_news]

        stock['popularity_rank'] = stock['em_rank']

        if stock['popularity_rank'] > 0:
            matched += 1

    logger.info(f"Matched {matched}/{len(new_highs)} new-high stocks with popularity data")
    return new_highs
def fetch_market_sentiment():
    """Fetch market sentiment indicators.
    Data fetching delegated to aggregator (with THS/EM fallback).
    Cycle detection and derived metrics computed here.
    """
    sentiment = aggregator.fetch_market_sentiment_data()

    # Calculate broken rate
    sentiment.setdefault('broken_rate', 0)
    total_attempted = sentiment['limit_up'] + sentiment.get('broken_limit_up', 0)
    if total_attempted > 0:
        sentiment['broken_rate'] = round(sentiment['broken_limit_up'] / total_attempted * 100, 1)

    # Calculate advance/decline ratio (keep 0 if data unavailable, matching original)
    advance = sentiment.get('advance', 0)
    decline = sentiment.get('decline', 0)
    if decline > 0:
        sentiment['advance_decline_ratio'] = round(advance / decline, 2)
    elif advance > 0:
        sentiment['advance_decline_ratio'] = 99.0
    elif advance == 0 and decline == 0:
        sentiment.setdefault('advance_decline_ratio', 1.0)
    else:
        sentiment['advance_decline_ratio'] = 1.0

    # Detect cycle phase
    phase, description = detect_market_cycle(sentiment)
    sentiment['cycle_phase'] = phase
    sentiment['cycle_description'] = description
    sentiment['cycle_score'] = detect_market_cycle_score(sentiment)

    # 成交额集中度 (变盘信号)
    try:
        from datasources import eastmoney
        vc = eastmoney.fetch_volume_concentration()
        if vc:
            sentiment['vol_concentration'] = vc['top5pct_ratio']
            sentiment['vol_total_amount'] = vc['total_amount']
            sentiment['vol_top5_count'] = vc['top5pct_count']
            sentiment['vol_total_count'] = vc['total_count']
    except Exception as e:
        logger.warning(f"成交额集中度获取失败: {e}")

    logger.info(f"Market sentiment: 涨停={sentiment['limit_up']}, 跌停={sentiment['limit_down']}, "
          f"炸板率={sentiment['broken_rate']}%, 连板={sentiment['consecutive_limit_up']}, "
          f"涨/跌={sentiment['advance']}/{sentiment['decline']}, "
          f"周期={phase}"
          f"{', 集中度='+str(sentiment.get('vol_concentration',''))+'%' if sentiment.get('vol_concentration') else ''}")

    return sentiment

def detect_market_cycle_score(sentiment):
    """Calculate raw numeric cycle score from sentiment indicators.
    Score range: -12 to +12.
    Factors: 涨停数, 涨跌比, 炸板率, 连板数, 跌停数.
    """
    score = 0

    # 涨停数量 (-3 ~ +4)
    lu = sentiment.get('limit_up', 0)
    if lu < 20: score -= 3
    elif lu < 40: score -= 1
    elif lu < 70: score += 1
    elif lu < 120: score += 3
    else: score += 4

    # 涨跌比 (-3 ~ +3)
    adr = sentiment.get('advance_decline_ratio', 1.0)
    if adr < 0.4: score -= 3
    elif adr < 0.7: score -= 1
    elif adr < 1.3: score += 0
    elif adr < 2.5: score += 2
    else: score += 3

    # 炸板率 (-3 ~ 0)
    br = sentiment.get('broken_rate', 0)
    if br > 50: score -= 3
    elif br > 35: score -= 2
    elif br >= 20: score -= 1
    else: score += 0

    # 连板数 (-2 ~ +3)
    clu = sentiment.get('consecutive_limit_up', 0)
    if clu == 0: score -= 2
    elif clu <= 3: score += 0
    elif clu <= 8: score += 2
    else: score += 3

    # 跌停数量 (-3 ~ 0)
    ld = sentiment.get('limit_down', 0)
    if ld > 30: score -= 3
    elif ld > 15: score -= 2
    elif ld >= 5: score -= 1
    else: score += 0

    return score

def detect_market_cycle(sentiment):
    """Detect short-term market cycle phase based on sentiment indicators.
    Returns (phase_name, description) tuple.
    Phases: 冰点 / 回暖 / 高潮 / 退潮
    """
    score = detect_market_cycle_score(sentiment)

    if score >= 9:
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


def ensure_sentiment_history():
    """初始化：加载情绪历史并回补缺失的交易日数据（仅首次调用执行）。

    通过 aggregator 层回补近30个交易日的涨停/跌停/炸板数据（THS优先，EM备用），
    计算 cycle_score 和 broken_rate，写入 sentiment_history.json。
    后续调用直接返回已加载的历史。
    """
    global _initialized
    from datetime import date, timedelta

    history = []
    if os.path.exists(SENTIMENT_HISTORY_FILE):
        try:
            with open(SENTIMENT_HISTORY_FILE, 'r') as f:
                history = json.load(f)
        except Exception as e:
            logger.warning(f"Failed to load sentiment history: {e}")
            history = []

    if not _initialized:
        # 通过上证指数日K线获取真实交易日历，避免对非交易日发无效请求
        trading_dates = set()
        try:
            calendar_dates = aggregator.fetch_trading_calendar(days=45)
            if calendar_dates:
                trading_dates = set(calendar_dates)
                logger.info(f"[backfill] 获取交易日历: {len(trading_dates)} 个交易日")
        except Exception as e:
            logger.warning(f"[backfill] 无法获取交易日历，回退到工作日模式: {e}")

        existing_dates = {e['date'] for e in history}
        backfill_count = 0
        backfill_errors = 0
        consecutive_failures = 0
        max_consecutive_failures = 5
        # 回补是逐日串行的网络请求，最多可能 ~30 个交易日 × 2 个接口。
        # 给整体一个墙钟上限，避免慢源把冷启动的首轮扫描拖到超时被杀；
        # 没补完的部分下轮扫描会继续 (未补的日期仍满足 needs_backfill)。
        import time as _time
        deadline = _time.monotonic() + BACKFILL_BUDGET_SECONDS
        truncated = False
        d = date.today() - timedelta(days=1)
        end_d = date.today() - timedelta(days=60)  # 足够覆盖~30个交易日(含长假)
        while d > end_d:
            if _time.monotonic() > deadline:
                logger.warning(f"[backfill] 达到 {BACKFILL_BUDGET_SECONDS}s 时间预算，"
                               f"剩余日期留待下轮补齐")
                truncated = True
                break
            if consecutive_failures >= max_consecutive_failures:
                logger.info(f"[backfill] 连续 {max_consecutive_failures} 次失败，提前终止回补")
                break
            d_iso = d.strftime('%Y-%m-%d')
            d_compact = d.strftime('%Y%m%d')

            # 判断是否为交易日
            if trading_dates:
                is_trading_day = d_iso in trading_dates
            else:
                is_trading_day = d.weekday() < 5  # 无日历时回退到工作日

            if is_trading_day:
                rec = next((e for e in history if e['date'] == d_iso), None)
                needs_backfill = d_iso not in existing_dates or (rec and 'cycle_score' not in rec)
                # 也重新回填缺少涨跌比或连板数的旧记录
                if not needs_backfill and rec and (not rec.get('advance_decline_ratio') or not rec.get('consecutive_limit_up')):
                    needs_backfill = True
                needs_hot_boards = rec and 'hot_boards' not in rec and not needs_backfill
                if needs_backfill:
                    try:
                        raw = aggregator.fetch_sentiment_for_date(d_compact)
                        if raw:
                            lu, ld = raw['limit_up'], raw['limit_down']
                            broken, clu = raw['broken_limit_up'], raw['consecutive_limit_up']
                            total = lu + broken
                            br = round(broken / total * 100, 1) if total > 0 else 0
                            advance = raw.get('advance', 0)
                            decline = raw.get('decline', 0)
                            if decline > 0:
                                adr = round(advance / decline, 2)
                            elif advance > 0:
                                adr = 99.0
                            else:
                                adr = 1.0
                            s = {'limit_up': lu, 'limit_down': ld, 'broken_limit_up': broken,
                                 'broken_rate': br, 'consecutive_limit_up': clu,
                                 'advance_decline_ratio': adr}
                            sc = detect_market_cycle_score(s)
                            phase, _ = detect_market_cycle(s)
                            entry = {'date': d_iso, 'cycle_phase': phase, 'cycle_score': sc,
                                     'limit_up': lu, 'limit_down': ld, 'broken_limit_up': broken,
                                     'broken_rate': br, 'consecutive_limit_up': clu,
                                     'advance_decline_ratio': adr}
                            # 尝试拉取当天热门题材 top5
                            try:
                                from datasources import ths as _ths
                                hot = _ths.fetch_hot_boards_for_date(d_compact)
                                if hot:
                                    entry['hot_boards'] = hot
                            except Exception:
                                pass
                            if rec:
                                history = [e if e['date'] != d_iso else {**e, **entry} for e in history]
                            else:
                                history.append(entry)
                                existing_dates.add(d_iso)
                            backfill_count += 1
                            consecutive_failures = 0
                        else:
                            consecutive_failures += 1
                    except Exception as e:
                        backfill_errors += 1
                        consecutive_failures += 1
                        logger.warning(f"Backfill {d_iso} failed: {e}")
            d -= timedelta(days=1)

        if backfill_count:
            history.sort(key=lambda x: x['date'])
            history = history[-60:]

        # 统一用当前打分函数重算所有历史记录的 cycle_score 和 cycle_phase
        recalc_count = 0
        for entry in history:
            s = {k: entry.get(k, 0) for k in ['limit_up', 'limit_down', 'broken_rate',
                                                'consecutive_limit_up', 'advance_decline_ratio']}
            new_score = detect_market_cycle_score(s)
            new_phase, _ = detect_market_cycle(s)
            if entry.get('cycle_score') != new_score or entry.get('cycle_phase') != new_phase:
                entry['cycle_score'] = new_score
                entry['cycle_phase'] = new_phase
                recalc_count += 1
        if recalc_count:
            logger.info(f"Recalculated cycle_score/phase for {recalc_count} historical records")

        if backfill_count or recalc_count:
            _write_json_atomic(SENTIMENT_HISTORY_FILE, history, indent=2)
            if backfill_count:
                logger.info(f"Backfilled {backfill_count} historical sentiment records"
                      f"{f' ({backfill_errors} errors)' if backfill_errors else ''}")

        # 仅在回补完整且无大面积失败时标记完成，否则下次扫描继续补
        if backfill_errors <= 3 and not truncated:
            _initialized = True
        elif truncated:
            logger.info("[backfill] 本轮未补完，下轮扫描继续")
        else:
            logger.warning(f"[backfill] {backfill_errors} errors, 下次启动将重试回补")

        # 回补缺少 hot_boards 的历史记录 (共用同一份时间预算)
        hot_backfill = 0
        try:
            from datasources import ths as _ths
            for entry in history:
                if 'hot_boards' not in entry:
                    if _time.monotonic() > deadline:
                        logger.warning("[backfill] hot_boards 回补达到时间预算，剩余留待下轮")
                        _initialized = False
                        break
                    d_compact = entry['date'].replace('-', '')
                    hot = _ths.fetch_hot_boards_for_date(d_compact)
                    if hot:
                        entry['hot_boards'] = hot
                        hot_backfill += 1
            if hot_backfill:
                _write_json_atomic(SENTIMENT_HISTORY_FILE, history, indent=2)
                logger.info(f"Backfilled hot_boards for {hot_backfill} historical records")
        except Exception as e:
            logger.warning(f"Hot boards backfill failed: {e}")

    return history


def _update_sentiment_panel():
    """抓市场情绪 + 维护情绪历史，写 market_sentiment.json / sentiment_history.json。

    **必须跑在核心检查点之后。** 这一段要打 9 个数据源 (涨跌停池、炸板池、
    涨跌家数、乐咕活跃度、THS 热度/热概念/概念汇总/行业排名)，是整条流水线
    最慢的部分。它以前占着 Step 0a 的位置且请求还是串行的，把整轮预算吃光，
    轮到候选验证时只剩 1s 地板，6 个候选一个都验不完，"新高 0 只"就把上一轮
    的正确结果覆盖了。线上真实发生过:

        [budget] 剩余 -0.0s，跳过人气排名/行业涨跌幅
        候选验证超时(1.0s): 0/6完成
        扫描完成 | 新高 0 只

    情绪面板和新高名单在报告里是两块独立内容，谁也不依赖谁。慢的那块不该
    决定快的那块什么时候能更新 —— 这和"报告发布与扫描解耦"是同一个道理。

    Returns:
        (sentiment, history, today_date)
    """
    from datetime import date

    logger.info("Fetching market sentiment...")
    sentiment = fetch_market_sentiment()

    # Load history (with auto-backfill on first run)
    today_date = date.today().strftime('%Y-%m-%d')
    history = ensure_sentiment_history()

    sentiment_is_empty = (sentiment['limit_up'] == 0 and sentiment['advance'] == 0
                          and sentiment['decline'] == 0)
    if sentiment_is_empty and history:
        last_valid = history[-1]
        logger.info(f"Sentiment data empty (likely non-trading day), "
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

    logger.info(f"Phase: {current_phase}, consecutive: {phase_consecutive}")

    if not sentiment_is_empty:
        history = [e for e in history if e.get('date') != today_date]
        history.append({
            'date': today_date,
            'cycle_phase': sentiment['cycle_phase'],
            'cycle_score': sentiment.get('cycle_score', 0),
            'limit_up': sentiment['limit_up'],
            'limit_down': sentiment['limit_down'],
            'broken_limit_up': sentiment.get('broken_limit_up', 0),
            'broken_rate': sentiment.get('broken_rate', 0),
            'consecutive_limit_up': sentiment.get('consecutive_limit_up', 0),
            'advance_decline_ratio': sentiment['advance_decline_ratio'],
        })
        history = history[-60:]
        _write_json_atomic(SENTIMENT_HISTORY_FILE, history, indent=2)

    sentiment_file = os.path.join(_DIR, 'market_sentiment.json')
    _write_json_atomic(sentiment_file, sentiment, indent=2)
    logger.info(f"Market sentiment saved to {sentiment_file}")

    return sentiment, history, today_date


def main():
    logger.info("=" * 60)
    logger.info("A股历史新高股票筛选器")
    logger.info("=" * 60)

    # 定下本轮的截止时刻 —— 所有批次超时都会自动收敛到剩余时间之内
    import time as _t
    _t0 = _t.monotonic()
    aggregator.set_deadline(_t0 + PIPELINE_BUDGET_SECONDS)

    # Clear per-scan hfq cache
    aggregator.clear_hfq_cache()

    # Preflight: 数据源连通性检查 + 交易日判断
    health, is_trading_day, last_trade_date = preflight_check()

    if not aggregator.can_run_scan():
        logger.error("核心数据源均不可达，跳过本轮扫描")
        summary.warning("扫描跳过 | 核心数据源均不可达")
        return 'skipped'

    in_trading_hours = _is_in_trading_hours()
    # 交易时段 = 交易日 + 在交易时间窗口内
    is_live = is_trading_day and in_trading_hours
    offline_mode = not is_live
    if offline_mode:
        if not is_trading_day:
            logger.info(f"*** 今日非交易日 (最近交易日: {last_trade_date})，使用历史数据 ***")
        else:
            logger.info(f"*** 当前非交易时段，使用上一交易日数据 ***")
    else:
        logger.info("交易时段，使用实时数据")

    # --- 核心链路开始 ---
    # 顺序是有意的: 代码表 -> 月K缓存 -> 实时行情 -> 筛新高 -> 指标 -> 检查点。
    # 全程只有实时行情和候选验证走网络，稳态下十几秒就能落检查点，
    # 发布线程随即出报告。情绪面板和富化一律排在检查点之后。
    # Step 0: Get stock list
    stock_list = aggregator.get_all_codes()
    logger.info(f"Total A-share stocks: {len(stock_list)}")

    # Step 1: Historical highs
    # 缓存重建 (冷启动/新股) 不计入单轮预算: 它想跑多久跑多久，跑完之后
    # 把这段时间加回截止时刻，让后面的流水线照样拿满 PIPELINE_BUDGET。
    # 稳态下 to_fetch 为空，这里近乎零耗时，预算等于没被动过。
    _t_rebuild = _t.monotonic()
    historical = fetch_all_historical_highs(stock_list)
    _rebuild_cost = _t.monotonic() - _t_rebuild
    if _rebuild_cost > 1.0:
        aggregator.set_deadline(_t0 + PIPELINE_BUDGET_SECONDS + _rebuild_cost)
        logger.info(f"月K缓存重建耗时 {_rebuild_cost:.0f}s (不计入单轮预算)")
    logger.info(f"Got historical data for {len(historical)} stocks")

    # Step 2: Real-time data
    # 实时行情提供"今日最高价" —— 新高判定的左值，没有备用源可降级。
    # 拿不到就整轮跳过，保留上一版报告；不要让它以未捕获异常冒到顶层，
    # 那样日志里是一大坨 traceback + exit=1，看着像崩了，实际只是上游抖动。
    try:
        realtime = aggregator.get_realtime_data(stock_list)
    except aggregator.RealtimeUnavailable as e:
        logger.error(f"{e}，本轮跳过")
        summary.warning(f"扫描跳过 | 实时行情不可用 | 保留上一版报告")
        return 'skipped'

    # offline_mode 已在 preflight 阶段统一计算

    # Step 3: Find new-high stocks (verify 阶段同时预取 250 天日K线)
    new_highs, daily_klines_cache, (verified_n, candidate_n) = find_new_high_stocks(
        historical, realtime, stock_list, offline_mode=offline_mode)
    logger.info(f"Found {len(new_highs)} stocks hitting all-time highs today")

    # 有候选却一个都没验完 = 本轮对新高一无所知，不是"今天没有新高"。
    # 这两种情况都得到空列表，但只有前者绝不能写盘 —— 写了就是拿一个
    # 纯属超时产物的空名单，覆盖掉上一轮真实的结果。
    if candidate_n and not verified_n:
        logger.error(f"{candidate_n} 只候选全部未完成验证，本轮结果不可信，"
                     f"保留上一版报告")
        summary.warning(f"扫描跳过 | {candidate_n} 只候选验证超时 | 保留上一版报告")
        return 'skipped'

    if not new_highs:
        logger.info("No stocks found hitting all-time highs today.")
        _core_sec = _t.monotonic() - _t0
        _write_json_atomic(RESULT_FILE, [])
        # 情绪面板独立于新高名单，没有新高时它就是报告仅剩的内容，照样要更新
        sentiment, _history, _today = _update_sentiment_panel()
        _log_summary(0, sentiment, coverage=(len(historical), len(stock_list)),
                     core_sec=_core_sec, total_sec=_t.monotonic() - _t0)
        return 'empty'

    # Step 4: Set defaults & supplement daily klines for stocks missing from verify cache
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
        s.setdefault('xq_rank', 0)
        s.setdefault('xq_follow', 0)
        s.setdefault('xq_tweet', 0)
        s.setdefault('xq_follow7d', 0)
        s.setdefault('xq_rank_change', 0)
        s.setdefault('popularity_rank', 0)

    # 补取 verify 阶段未覆盖的股票日K线
    missing = [s for s in new_highs if s['code'] not in daily_klines_cache]
    if missing:
        logger.info(f"Supplementing daily klines for {len(missing)} stocks not in verify cache...")
        extra = prefetch_daily_klines(missing, days=250)
        daily_klines_cache.update(extra)
    logger.info(f"Daily klines ready for {len(daily_klines_cache)}/{len(new_highs)} stocks")

    # Step 4b: Extract 924 reference prices
    logger.info("Extracting 924 bull market reference prices from cached klines...")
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
    logger.info(f"Extracted 924 prices for {prices_924_count}/{len(new_highs)} stocks")

    # Step 5: Calculate detailed metrics
    new_highs = calculate_metrics(new_highs, daily_klines_cache)

    # Step 6: Extra metrics
    new_highs = add_extra_metrics(new_highs, daily_klines_cache)

    # --- 检查点 ---
    # 到这里新高名单和全部价格类指标已经算完，这就是报告的核心内容。
    # 后面的富化步骤 (概念/换手/公告/人气) 全是网络请求，正是最容易把
    # 单轮拖到硬超时被强杀的部分 —— 一旦被杀，整轮零产出，报告不更新。
    # 所以先把核心结果落盘: 即使后续被杀，父进程也能据此发布一版
    # "有新高有指标、缺题材人气"的报告，远好过完全不更新。
    _core_sec = _t.monotonic() - _t0
    _write_json_atomic(RESULT_FILE, _serialize(new_highs), indent=2)
    logger.info(f"检查点已落盘: {len(new_highs)} 只 (富化前) "
                f"— 核心链路耗时 {_core_sec:.1f}s")

    # --- 核心链路结束，以下都是"锦上添花" ---

    # 市场情绪面板 (最慢的一段，~11 个串行请求)。放在检查点之后，
    # 它再慢也只影响自己，不会再把候选验证挤到 1s 地板上。
    sentiment, history, today_date = _update_sentiment_panel()

    # Step 7-10: Fetch concepts, turnover, announcements (parallel)
    # 以下全是"锦上添花"的富化数据 —— 缺了报告照样能看 (新高名单和价格
    # 指标已在检查点里)。时间不够就整段跳过，绝不为了它们超出单轮预算。
    enriched = False
    if aggregator.time_left() >= OPTIONAL_STAGE_MIN_SECONDS:
        concepts_res, turnover_res, ann_res = aggregator.fetch_enrichment_parallel(new_highs, ann_days=14)
        new_highs = _apply_concepts(new_highs, concepts_res)
        new_highs = _apply_turnover(new_highs, turnover_res)
        new_highs = _apply_announcements(new_highs, ann_res)
        enriched = True
    else:
        logger.warning(f"[budget] 剩余 {aggregator.time_left():.1f}s，跳过概念/换手/公告")

    # Assign driving concept
    new_highs, board_ranks, hottest, persistent_concepts, industry_chg_map, heat_by_name = assign_driving_concept(new_highs)

    # Update sentiment with hottest data
    sentiment.update(hottest)
    # 持续强势题材写入 sentiment (前端可用)
    if persistent_concepts:
        # 匹配核心强势票 (涨停池 + 新高股)
        concept_with_stocks = aggregator.build_concept_stock_map(persistent_concepts, heat_by_name, new_highs)
        sentiment['persistent_hot_concepts'] = [
            {'name': c['name'], 'days': c['days'], 'rank': c['rank'],
             'lu': c['lu'], 'cn': c['cn'], 'chg': c['chg'],
             'score': c['persistence_score'],
             'stocks': c.get('stocks', [])[:10]}  # 每个题材最多10只核心票
            for c in concept_with_stocks
        ]
        for c in concept_with_stocks[:3]:
            stock_summary = ', '.join(f"{s['name']}({s['type']})" for s in c.get('stocks', [])[:5])
            logger.info(f"[{c['name']}] 连续{c['days']}天 核心票: {stock_summary or '无'}")
    sentiment_file = os.path.join(_DIR, 'market_sentiment.json')
    _write_json_atomic(sentiment_file, sentiment, indent=2)
    logger.info(f"Sentiment updated with hottest data and re-saved")

    # Save board rankings
    board_ranks_file = os.path.join(os.path.dirname(__file__), 'board_ranks.json')
    board_ranks_output = {}
    for name, info in board_ranks.items():
        chg = round(info['change_pct'], 2)
        board_ranks_output[name] = chg
        if info.get('id'):
            board_ranks_output[info['id']] = chg
    _write_json_atomic(board_ranks_file, board_ranks_output, separators=(',', ':'))
    logger.info(f"Board rankings saved (THS): {len(board_ranks)} boards ({len(board_ranks_output)} keys incl. IDs)")

    # Append top5 hot boards to today's sentiment_history entry
    # 使用 heat_by_name (THS concept heat) 获取完整信息
    heat_sorted = sorted(heat_by_name.values(), key=lambda x: x.get('heat_score', 0), reverse=True)[:5]
    hot_boards = [{'name': h['name'], 'chg': round(h.get('change', 0), 2),
                   'lu': h.get('limit_up_num', 0), 'cn': h.get('continuous_num', 0),
                   'days': h.get('days', 0)} for h in heat_sorted]
    if hot_boards and history:
        for entry in reversed(history):
            if entry.get('date') == today_date:
                entry['hot_boards'] = hot_boards
                break
        _write_json_atomic(SENTIMENT_HISTORY_FILE, history, indent=2)
        logger.info(f"Hot boards top5 appended to sentiment_history for {today_date}")

    # Save industry index changes + Fetch popularity (parallel)
    # 两个 result() 都要带超时 —— 不带的话这里就是流水线上最后一个无界等待点
    _left = aggregator.time_left()
    if _left >= OPTIONAL_STAGE_MIN_SECONDS:
        with aggregator.bounded_pool(2) as _pool:
            _f_ind = _pool.submit(aggregator.supplement_industry_chg, industry_chg_map)
            _f_pop = _pool.submit(fetch_popularity, new_highs)
            try:
                _f_ind.result(timeout=max(1, _left))  # 就地修改 industry_chg_map
            except Exception as e:
                logger.warning(f"行业涨跌幅补充失败: {e}")
            try:
                new_highs = _f_pop.result(timeout=max(1, aggregator.time_left()))
            except Exception as e:
                logger.warning(f"人气排名获取失败: {e}")
    else:
        logger.warning(f"[budget] 剩余 {_left:.1f}s，跳过人气排名/行业涨跌幅")

    industry_chg_file = os.path.join(os.path.dirname(__file__), 'industry_chg.json')
    _write_json_atomic(industry_chg_file, industry_chg_map, separators=(',', ':'))
    logger.info(f"Industry index changes saved: {len(industry_chg_map)} industries")

    # Sort by strength score
    new_highs.sort(key=lambda x: x.get('strength_score', 0), reverse=True)

    # Print summary
    logger.info(f"{'='*80}")
    logger.info(f"今日创历史新高股票: {len(new_highs)} 只")
    logger.info(f"{'='*80}")
    for i, s in enumerate(new_highs[:20]):
        logger.info(f"{i+1:3d}. {s['code']} {s['name']:8s} | 新高:{s['today_high']:8.2f} | "
              f"回落:{s.get('pullback_pct',0):5.2f}% | 连续:{s.get('consecutive_new_high_days',0)}天 | "
              f"强度:{s.get('strength_score',0):5.1f}")

    # Save results
    _write_json_atomic(RESULT_FILE, _serialize(new_highs), indent=2)
    logger.info(f"Results saved to {RESULT_FILE}")
    # 部分候选没验完时结果是偏少的 (漏掉的票不会出现在报告里)，必须标出来 ——
    # 否则"新高 3 只"和"新高 6 只里只验出 3 只"在报告上长得一模一样。
    notes = []
    if verified_n < candidate_n:
        notes.append(f'⚠ 候选仅验证 {verified_n}/{candidate_n}，可能漏股')
    if not enriched:
        notes.append('⚠ 时间不足，已跳过富化')
    _elapsed = _t.monotonic() - _t0
    _log_summary(len(new_highs), sentiment,
                 note=' '.join(notes),
                 coverage=(len(historical), len(stock_list)),
                 core_sec=_core_sec, total_sec=_elapsed)
    logger.info(f"本轮耗时 {_elapsed:.1f}s "
                f"(预算 {PIPELINE_BUDGET_SECONDS:.0f}s"
                f"{f' + 缓存重建 {_rebuild_cost:.0f}s' if _rebuild_cost > 1.0 else ''})")
    aggregator.set_deadline(None)
    return 'ok'


if __name__ == '__main__':
    main()
