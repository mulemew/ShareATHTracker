#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据聚合层 - 封装所有数据源调用、并发调度、降级逻辑

fetch_data.py 只通过此模块访问数据，不直接调用任何具体数据源。
新增数据源时只需：1) 创建新的 datasources/xxx.py  2) 在此文件中接入调用。

多源 fallback 使用 @datasource 装饰器声明，无需手写 health check / try-except。
"""

from concurrent.futures import as_completed, TimeoutError
from requests.exceptions import ConnectionError as RequestsConnectionError

from datasources import (
    MAX_WORKERS, logger, session, TIMEOUT, datasource,
    set_source_health, get_source_health, BATCH_TIMEOUT, classify_error,
    bounded_pool, RealtimeUnavailable, budget, time_left, CORE_VERIFY_FLOOR,
)
from datasources import set_deadline  # noqa: F401  (转出给 fetch_data)
from datasources import tencent, ths, eastmoney, easyquotation_ds, xueqiu, legu
from datasources.cache import cached

# --- 缓存 TTL ---
# 只缓存"变化远慢于扫描周期"的数据。实时行情、当日涨跌停池、verify 阶段的
# K线一律不缓存 —— 那些直接决定选股结果，缓存会让报告失真。
HEALTH_TTL = 180      # 数据源连通性: 8 个请求 + ~11s/轮，可达性不会每分钟变
# 超过 TTL 但在这个期限内: 直接用旧值并后台刷新，调用方零等待。
# 健康探测只是自检，却曾串行占掉单轮扫描一半的时间 —— 它不该在关键路径上。
HEALTH_STALE_TTL = 3600
CALENDAR_TTL = 6 * 3600   # 交易日历: 一天只变一次
POPULARITY_TTL = 150  # 人气排名: 上游本身就是分钟级更新 (这段占 ~17s)


# =====================================================================
#  数据源连通性检查
# =====================================================================

HEALTH_PROBE_TIMEOUT = 20   # 全部探测并发跑完的上限，超时者按不可达处理


def _probe_ths_kline():
    """同花顺K线 (d.10jqka.com.cn) — K线主源。"""
    ths_kl_test = ths.fetch_monthly_kline('sh', '000001')
    if ths_kl_test and ths_kl_test.get('month_count', 0) > 0:
        logger.info(f"[health] 同花顺K线 (d.10jqka) OK, 上证月K={ths_kl_test['month_count']}条")
        return True, {}
    logger.warning("[health] 同花顺K线 (d.10jqka) 返回空数据")
    return False, {}


def _probe_em_kline(today_str):
    """东方财富K线 (push2his) — 同时用于判断交易日。"""
    url = ("https://push2his.eastmoney.com/api/qt/stock/kline/get"
           "?secid=1.000001&fields1=f1&fields2=f51&klt=101&fqt=0"
           "&end=20991231&lmt=1")
    try:
        r = session.get(url, timeout=TIMEOUT)
        ltd = r.json()["data"]["klines"][-1].split(",")[0]
    except (RequestsConnectionError, ConnectionError, OSError) as e:
        logger.warning(f"[health] 东方财富K线 (push2his) 不可达: {classify_error(e)}")
        return False, {}
    except Exception as e:
        logger.warning(f"[health] 东方财富K线 (push2his) 异常: {classify_error(e)}")
        return False, {}
    is_trading = (ltd == today_str)
    logger.info(f"[health] 东方财富K线 (push2his) OK, 最近交易日={ltd}, "
                f"今日{'是' if is_trading else '非'}交易日")
    return True, {'last_trade_date': ltd, 'is_trading': is_trading}


def _probe_tencent():
    """腾讯 (web.ifzq.gtimg.cn) — 快速拉取上证指数日K验证。"""
    ref = tencent.fetch_daily_kline('sh', '000001', days=1)
    if ref and len(ref) > 0:
        tx_last_date = ref[-1][0]
        logger.info(f"[health] 腾讯 OK, 最近K线日期={tx_last_date}")
        return True, {'tencent_last_date': tx_last_date}
    logger.warning("[health] 腾讯返回空数据")
    return False, {}


def _probe_ths_pool():
    """同花顺涨停池 (data.10jqka.com.cn)。

    ValueError 表示网络通但今日无数据 (非交易日/盘前)，需要在并发阶段之后
    用已确定的最近交易日二次探测 —— 那一步依赖 last_trade_date，放在这里
    会给所有探测串上依赖，得不偿失。
    """
    try:
        count, _ = ths.fetch_limit_up_pool()
        logger.info(f"[health] 同花顺涨停池 (data.10jqka) OK, 涨停数={count}")
        return True, {}
    except ValueError as ve:
        logger.info(f"[health] 同花顺涨停池今日数据为空 (接口可达): {ve}")
        return False, {'retry_with_date': True}


def _probe_ths_concept():
    """同花顺概念/行业 (d.10jqka.com.cn)。"""
    ranking = ths.fetch_industry_ranking()
    logger.info(f"[health] 同花顺概念/行业 (d.10jqka) OK, "
                f"行业数={len(ranking) if ranking else 0}")
    return True, {}


def _probe_ths_rank():
    """同花顺人气排名 (eq.10jqka.com.cn) — 用上证指数代码做轻量连通性探测。"""
    from datetime import date as _d, timedelta as _td
    _today = _d.today().strftime('%Y-%m-%d')
    _yesterday = (_d.today() - _td(days=1)).strftime('%Y-%m-%d')
    ths.fetch_stock_rank('000001', _today, _yesterday)
    logger.info("[health] 同花顺人气排名 (eq.10jqka) OK")
    return True, {}


def _probe_em_pool(today_str):
    """东方财富涨停池 (push2ex) — 独立于 push2his。

    只探连通性，所以直接用今天的日期即可 (原来等 push2his 拿 last_trade_date
    才发请求，白白把两个独立探测串了起来)。
    """
    url = (f'https://push2ex.eastmoney.com/getTopicZTPool'
           f'?ut=7eea3edcaed734bea9c3&dpt=wz.ztzt&Sessionl=&sort=fbt:asc'
           f'&date={today_str.replace("-", "")}')
    r = session.get(url, timeout=TIMEOUT)
    resp = r.json()
    if resp.get('rc') is not None:
        pool = (resp.get('data') or {}).get('pool', [])
        logger.info(f"[health] 东方财富涨停池 (push2ex) OK, "
                    f"rc={resp.get('rc')}, pool={len(pool)}只")
        return True, {}
    logger.warning(f"[health] 东方财富涨停池 (push2ex) 返回异常: {resp}")
    return False, {}


def _probe_em_market():
    """东方财富涨跌家数 (push2) — 独立于 push2his。"""
    url = ('https://push2.eastmoney.com/api/qt/clist/get'
           '?pn=1&pz=1&po=1&np=1&fltt=2&invt=2&fid=f3'
           '&fs=m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23&fields=f3')
    r = session.get(url, timeout=TIMEOUT)
    data = r.json()
    if data.get('data') and data['data'].get('total', 0) > 0:
        logger.info(f"[health] 东方财富行情 (push2) OK, total={data['data']['total']}")
        return True, {}
    # 非交易时段返回空不代表网络不通，标记为可达
    logger.info("[health] 东方财富行情(push2): 接口返回空数据")
    return True, {}


def check_datasource_health():
    """检查关键数据源的可达性，返回 {source: bool} 和统一的 is_trading_day 判断。

    结果带 HEALTH_TTL 缓存 —— 可达性不会每分钟变，但这 8 个探测在没缓存时
    是每轮固定的 8 个请求 + ~11 秒。缓存键含日期，跨天自动失效。

    set_source_health 的副作用必须每轮都执行 (命中缓存时也要)，
    所以放在这一层而不是被缓存的那一层。

    Returns:
        (health_dict, is_trading_day, last_trade_date, warnings)
    """
    from datetime import date
    today_str = date.today().strftime('%Y-%m-%d')
    health, is_trading, last_trade_date, warnings = _compute_datasource_health(today_str)

    # 更新全局健康状态，供 @datasource 装饰器使用
    set_source_health(health)
    return health, is_trading, last_trade_date, warnings


@cached(HEALTH_TTL, namespace='datasource_health', stale_ttl=HEALTH_STALE_TTL)
def _compute_datasource_health(today_str):
    """实际执行 8 个探测。

    8 个探测互相独立，并发执行 —— 串行时总耗时是各源延迟之和 (实测 ~38s，
    占整轮扫描的一半)，并发后等于最慢的那一个 (~11s)。
    """
    from datetime import date
    health = {'ths_kline': False,
              'em_kline': False, 'em_pool': False, 'em_market': False,
              'tencent': False, 'ths_pool': False, 'ths_concept': False, 'ths_rank': False}
    is_trading = False
    last_trade_date = ''

    probes = {
        'ths_kline':   _probe_ths_kline,
        'em_kline':    lambda: _probe_em_kline(today_str),
        'tencent':     _probe_tencent,
        'ths_pool':    _probe_ths_pool,
        'ths_concept': _probe_ths_concept,
        'ths_rank':    _probe_ths_rank,
        'em_pool':     lambda: _probe_em_pool(today_str),
        'em_market':   _probe_em_market,
    }

    _LABELS = {
        'ths_kline': '同花顺K线 (d.10jqka)', 'em_kline': '东方财富K线 (push2his)',
        'tencent': '腾讯', 'ths_pool': '同花顺涨停池 (data.10jqka)',
        'ths_concept': '同花顺概念/行业 (d.10jqka)', 'ths_rank': '同花顺人气排名 (eq.10jqka)',
        'em_pool': '东方财富涨停池 (push2ex)', 'em_market': '东方财富行情 (push2)',
    }

    extras = {}
    with bounded_pool(len(probes)) as executor:
        futures = {executor.submit(fn): key for key, fn in probes.items()}
        try:
            for f in as_completed(futures, timeout=HEALTH_PROBE_TIMEOUT):
                key = futures[f]
                try:
                    ok, extra = f.result()
                    health[key] = ok
                    extras[key] = extra
                except Exception as e:
                    logger.warning(f"[health] {_LABELS[key]} 不可达: {classify_error(e)}")
        except TimeoutError:
            pending = [_LABELS[futures[f]] for f in futures if not f.done()]
            logger.warning(f"[health] 探测超时({HEALTH_PROBE_TIMEOUT}s)，"
                           f"按不可达处理: {', '.join(pending)}")

    # 汇总并发阶段产出的派生信息
    em_extra = extras.get('em_kline') or {}
    if em_extra.get('last_trade_date'):
        last_trade_date = em_extra['last_trade_date']
        is_trading = em_extra.get('is_trading', False)
    if not last_trade_date:
        last_trade_date = (extras.get('tencent') or {}).get('tencent_last_date', '')

    # 涨停池今日无数据 — 现在 last_trade_date 已知，用最近交易日二次探测
    if (extras.get('ths_pool') or {}).get('retry_with_date'):
        probe_date = last_trade_date.replace('-', '') if last_trade_date else ''
        if probe_date:
            try:
                count, _ = ths.fetch_limit_up_pool(probe_date)
                health['ths_pool'] = True
                logger.info(f"[health] 同花顺涨停池 OK (历史探测 {probe_date}), 涨停数={count}")
            except ValueError as ve2:
                # 历史查询也返回空 — 非交易时段接口不提供历史数据
                health['ths_pool'] = True  # 网络可达，只是非交易时段无数据
                logger.info(f"[health] 同花顺涨停池网络可达但非交易时段无数据: {ve2}")
            except Exception as e2:
                logger.warning(f"[health] 同花顺涨停池历史探测失败: {classify_error(e2)}")
        else:
            logger.warning("[health] 同花顺涨停池数据为空且无历史日期可探测")

    # 周末快速判断 (EM K线不可达时的后备)
    if not health['em_kline']:
        weekday = date.today().weekday()
        if weekday >= 5:
            is_trading = False
            logger.info("[health] EM不可达但今天是周末，判定非交易日")
        else:
            # 工作日: 依次尝试腾讯 → 新浪判断交易日
            determined = False

            # 尝试腾讯
            if health['tencent']:
                try:
                    ref = tencent.fetch_daily_kline('sh', '000001', days=1)
                    if ref and len(ref) > 0:
                        last_trade_date = ref[-1][0]
                        is_trading = (last_trade_date == today_str)
                        determined = True
                        logger.info(f"[health] 用腾讯判断交易日: 最近K线={last_trade_date}, "
                                     f"今日{'是' if is_trading else '非'}交易日")
                except Exception:
                    logger.warning("[health] 腾讯交易日判断失败")

            # 尝试新浪 (腾讯也失败时)
            if not determined:
                try:
                    sina_url = 'http://hq.sinajs.cn/list=sh000001'
                    sina_headers = {'Referer': 'http://finance.sina.com.cn',
                                    'User-Agent': 'Mozilla/5.0'}
                    r = session.get(sina_url, timeout=TIMEOUT, headers=sina_headers)
                    r.encoding = 'gbk'
                    text = r.text.strip()
                    if '="' in text:
                        fields = text.split('="')[1].rstrip('";').split(',')
                        if len(fields) >= 31:
                            sina_date = fields[30]  # 日期字段 YYYY-MM-DD
                            is_trading = (sina_date == today_str)
                            if not last_trade_date:
                                last_trade_date = sina_date
                            determined = True
                            logger.info(f"[health] 新浪判断交易日: 最近日期={sina_date}, "
                                         f"今日{'是' if is_trading else '非'}交易日")
                except Exception as e:
                    logger.warning(f"[health] 新浪交易日判断也失败: {classify_error(e)}")

            if not determined:
                is_trading = True
                logger.warning("[health] EM+腾讯+新浪均不可达且非周末，保守假定交易日")

    # 生成面向业务层的降级摘要 (不暴露具体数据源名)
    warnings = []
    kline_ok = sum([health['ths_kline'], health['em_kline'], health['tencent']])
    if kline_ok == 0:
        warnings.append('K线数据源均不可达')
    elif kline_ok == 1:
        warnings.append('仅1个K线源可用，无备用')
    if not health['ths_pool'] and not health['em_pool']:
        warnings.append('情绪数据源均不可达')
    elif not health['ths_pool']:
        warnings.append('情绪主源不可达，将使用备用源')
    if not health['ths_concept']:
        warnings.append('概念/行业数据源不可达')
    if not health['ths_rank']:
        warnings.append('人气排名数据源(THS)不可达')

    total_ok = sum(health.values())
    logger.info(f"[health] 数据源检查完成: {total_ok}/{len(health)} 可达, 交易日={is_trading}")
    return health, is_trading, last_trade_date, warnings


def can_run_scan():
    """判断是否有足够的数据源支持一轮完整扫描 (至少需要一个K线源)。"""
    health = get_source_health()
    return health.get('ths_kline', False) or health.get('tencent', False) or health.get('em_kline', False)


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
#  K 线数据 — @datasource 声明式 fallback
# =====================================================================

def clear_hfq_cache():
    """清除后复权月 K 缓存及单轮缓存，每轮扫描开始时调用。"""
    ths.clear_hfq_cache()
    ths.clear_scan_cache()
    tencent.clear_hfq_cache()
    eastmoney.clear_hfq_cache()


@datasource(
    ('ths_kline', ths.fetch_monthly_kline),
    ('em_kline',  eastmoney.fetch_monthly_kline),
    ('tencent',   tencent.fetch_monthly_kline),
)
def _fetch_monthly_kline(prefix, code):
    """月K线: THS优先，EM备用，腾讯兜底。全部失败返回 None。"""
    return None


@datasource(
    ('ths_kline', ths.fetch_daily_kline),
    ('em_kline',  eastmoney.fetch_daily_kline),
    ('tencent',   tencent.fetch_daily_kline),
)
def _fetch_daily_kline(prefix, code, days=60):
    """日K线: THS优先，EM备用，腾讯兜底。全部失败返回 None。"""
    return None


@datasource(
    ('ths_kline', ths.gain_from_low_hfq),
    ('em_kline',  eastmoney.gain_from_low_hfq),
    ('tencent',   tencent.gain_from_low_hfq),
)
def gain_from_low_hfq(prefix, code):
    """后复权计算距历史低点涨幅。"""
    return None


@datasource(
    ('ths_kline', ths.ipo_price_hfq),
    ('em_kline',  eastmoney.ipo_price_hfq),
    ('tencent',   tencent.ipo_price_hfq),
)
def ipo_price_hfq(prefix, code):
    """后复权 IPO 价格。"""
    return None


# =====================================================================
#  批量 K 线 (使用上面声明的 fallback 函数)
# =====================================================================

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
    with bounded_pool(MAX_WORKERS) as executor:
        futures = {}
        for prefix, code, board in to_fetch:
            f = executor.submit(_fetch_monthly_kline, prefix, code)
            futures[f] = (code, board)
        try:
            for future in as_completed(futures, timeout=BATCH_TIMEOUT['large']):
                code, board = futures[future]
                done += 1
                if done % 200 == 0:
                    logger.info(f"月K进度: {done}/{total}")
                try:
                    res = future.result()
                    if res:
                        res['board'] = board
                        results[code] = res
                except Exception as e:
                    logger.warning(f"Monthly kline failed for {code}: {e}")
        except TimeoutError:
            logger.warning(f"月K批量获取超时({BATCH_TIMEOUT['large']}s): {done}/{total}完成")
            for f in futures:
                if not f.done():
                    f.cancel()
    return results


def fetch_daily_kline(prefix, code, days=60):
    """获取单只股票日 K 线 (EM → Tencent)。

    刻意不加缓存 —— verify 阶段靠它判定新高，必须是新鲜的。
    """
    return _fetch_daily_kline(prefix, code, days)


@cached(CALENDAR_TTL, namespace='trading_calendar')
def fetch_trading_calendar(days=45):
    """交易日历 (上证指数日K的日期集合)。一天只变一次，每轮重拉纯属浪费。"""
    klines = _fetch_daily_kline('sh', '000001', days=days)
    if not klines:
        return None
    return [k[0] for k in klines]


def prefetch_daily_klines(stocks, days=250):
    """批量预取日 K 线。

    Args:
        stocks: [{'prefix': ..., 'code': ...}, ...]
    Returns:
        {code: klines_list}
    """
    logger.info(f"日K预取: {len(stocks)}只, {days}天")
    cache = {}
    with bounded_pool(20) as executor:
        futures = {
            executor.submit(_fetch_daily_kline, s['prefix'], s['code'], days): s['code']
            for s in stocks
        }
        try:
            for f in as_completed(futures, timeout=budget('small')):
                code = futures[f]
                try:
                    klines = f.result()
                    if klines:
                        cache[code] = klines
                except Exception as e:
                    logger.warning(f"Daily kline prefetch failed for {code}: {e}")
        except TimeoutError:
            logger.warning(f"日K预取超时({budget('small')}s): {len(cache)}/{len(stocks)}完成")
            for f in futures:
                if not f.done():
                    f.cancel()
    logger.info(f"日K预取完成: {len(cache)}/{len(stocks)}只")
    return cache


def verify_candidates_batch(candidates, prefix_map, offline_mode=False, daily_kline_days=250):
    """批量验证创新高候选股票（重新拉取月 K + 日 K）。

    同时预取 daily_kline_days 天的日K线，避免后续 prefetch 重复请求。

    Args:
        candidates: [(code, rt_dict, hist_dict), ...]
        prefix_map: {code: prefix}
        offline_mode: 是否非交易时段
        daily_kline_days: 日K线天数 (默认250，兼顾验证和后续指标计算)
    Returns:
        (verified_dict, offline_mode, daily_klines_cache)
        daily_klines_cache: {code: klines_list} 供后续直接使用
    """
    from datetime import date
    today_str = date.today().strftime('%Y-%m-%d')

    if not offline_mode:
        ref_klines = _fetch_daily_kline('sh', '000001', days=5)
        if ref_klines and ref_klines[-1][0] < today_str:
            offline_mode = True
            logger.info(f"自动切换离线模式: 最新K线={ref_klines[-1][0]}, 今日={today_str}")
        elif not ref_klines:
            logger.warning("无法获取参考K线用于离线判断")

    daily_klines_cache = {}

    def _verify_one(item):
        code, rt, hist = item
        prefix = prefix_map.get(code, hist.get('prefix', 'sz'))
        fresh = _fetch_monthly_kline(prefix, code)
        daily_ath = 0
        daily_ath_date = ''
        daily_klines = _fetch_daily_kline(prefix, code, days=daily_kline_days)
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
        return code, rt, hist, fresh, daily_ath, daily_ath_date, daily_klines

    results = {}
    # 核心批次: 用保底预算，不让前面的可选阶段把它压到 1s 兜底值。
    verify_budget = budget('medium', floor=CORE_VERIFY_FLOOR)
    with bounded_pool(20) as executor:
        futures = [executor.submit(_verify_one, c) for c in candidates]
        try:
            for f in as_completed(futures, timeout=verify_budget):
                try:
                    code, rt, hist, fresh, daily_ath, daily_ath_date, daily_klines = f.result()
                    results[code] = (rt, hist, fresh, daily_ath, daily_ath_date)
                    if daily_klines:
                        daily_klines_cache[code] = daily_klines
                except Exception as e:
                    logger.warning(f"Verify candidate failed: {e}")
        except TimeoutError:
            logger.warning(f"候选验证超时({verify_budget:.0f}s): "
                           f"{len(results)}/{len(candidates)}完成")
            for f in futures:
                if not f.done():
                    f.cancel()
    return results, offline_mode, daily_klines_cache


# =====================================================================
#  概念 & 行业 (同花顺 / 东方财富)
# =====================================================================

def fetch_all_concepts_batch(stocks):
    """批量获取 THS 行业 & 概念标签。"""
    logger.info(f"获取行业/概念标签: {len(stocks)}只")
    results = {}
    with bounded_pool(10) as executor:
        futures = {
            executor.submit(ths.fetch_stock_concepts, s['code']): s['code']
            for s in stocks
        }
        try:
            for f in as_completed(futures, timeout=budget('small')):
                code = futures[f]
                try:
                    results[code] = f.result()
                except Exception as e:
                    logger.warning(f"THS concepts failed for {code}: {e}")
        except TimeoutError:
            logger.warning(f"行业/概念获取超时({budget('small')}s): {len(results)}/{len(stocks)}完成")
            for f in futures:
                if not f.done():
                    f.cancel()
    updated = sum(1 for v in results.values() if v[0] is not None)
    logger.info(f"行业/概念更新: {updated}/{len(stocks)}只")
    return results


def fetch_concept_heat():
    """获取 THS 概念板块热度排名。

    Returns:
        (by_code, by_name, history_names)
        每个概念的 info 中包含 days (THS接口直接返回的连续上榜天数) 和 rank。
    """
    return ths.fetch_concept_heat()


def compute_persistent_hot_concepts(heat_by_name, top_n=10):
    """基于 THS 接口返回的 days 字段计算持续强势题材排名。

    THS block_top 接口每个概念自带 days (连续上榜天数)，无需自行拉取历史。

    评分逻辑:
      - 连续天数 (days): THS 统计的连续上榜天数，越长越强势
      - 当前排名 (rank): 排名越靠前分越高
      - 涨停数 (lu): 当日涨停数，资金关注度
      - 连板数 (cn): 有连板说明资金持续性好

    Args:
        heat_by_name: fetch_concept_heat() 返回的 by_name dict
        top_n: 返回前 N 个

    Returns:
        list of dict, 按持续强势分降序:
        [{'name', 'days', 'rank', 'lu', 'cn', 'chg', 'persistence_score'}, ...]
    """
    if not heat_by_name:
        return []

    scored = []
    for name, info in heat_by_name.items():
        days = info.get('days', 0)
        rank = info.get('rank', 99)
        lu = info.get('limit_up_num', 0)
        cn = info.get('continuous_num', 0)
        chg = info.get('change', 0)

        # 持续强势分: 连续天数为主 + 排名靠前 + 涨停多 + 连板加分
        days_score = min(days / 10, 1.0)      # 连续10天=满分
        rank_score = max(0, 1 - (rank - 1) / 30)  # 排名1=1.0, 排名30+=0
        lu_score = min(lu / 5, 1.0)           # 5只涨停=满分
        cn_score = min(cn / 3, 1.0)           # 3只连板=满分

        persistence_score = round(
            days_score * 40 + rank_score * 25 + lu_score * 20 + cn_score * 15, 1
        )

        scored.append({
            'name': name,
            'days': days,
            'rank': rank,
            'lu': lu,
            'cn': cn,
            'chg': round(chg, 2),
            'persistence_score': persistence_score,
        })

    scored.sort(key=lambda x: x['persistence_score'], reverse=True)
    return scored[:top_n]


def fetch_industry_ranking():
    """获取 THS 行业板块涨跌排名。"""
    return ths.fetch_industry_ranking()


def supplement_industry_chg(industry_chg_map):
    """用 THS 行业排名 API 补充 industry_chg_map 中的 0 值和缺失项。

    THS per-stock 接口的 199112 字段可能返回空值 (被置为 None/跳过后缺失，
    或历史遗留的 0.0)，而行业排名 API 从分时数据计算涨跌幅，更为可靠。

    Args:
        industry_chg_map: {行业名: 涨跌幅%} 字典，会被原地修改
    Returns:
        补充/修正的条目数
    """
    try:
        ranking = ths.fetch_industry_ranking()
        if not ranking:
            return 0
        supplemented = 0
        for _code, name, chg_pct in ranking:
            existing = industry_chg_map.get(name)
            if name not in industry_chg_map:
                industry_chg_map[name] = chg_pct
                supplemented += 1
            elif (existing is None or existing == 0.0) and chg_pct is not None and chg_pct != 0.0:
                industry_chg_map[name] = chg_pct
                supplemented += 1
        logger.info(f"行业涨跌幅补充: {supplemented}项")
        return supplemented
    except Exception as e:
        logger.warning(f"行业涨跌幅补充失败: {classify_error(e)}")
        return 0


def build_concept_stock_map(persistent_concepts, heat_by_name, new_highs):
    """为每个持续强势题材匹配核心强势票 (涨停股来自 block_top + 新高股)。

    涨停股直接从 block_top 的 stock_list 取，无需额外 API 请求。

    Args:
        persistent_concepts: compute_persistent_hot_concepts() 的返回
        heat_by_name: fetch_concept_heat() 返回的 by_name dict (含 stock_list)
        new_highs: 当日新高股列表

    Returns:
        list of dict (与 persistent_concepts 同序):
        [{'name', 'days', ..., 'stocks': [
            {'code','name','type','change','detail'}, ...
        ]}, ...]
        type: 'both'=既涨停又新高, 'limit_up'=涨停, 'new_high'=新高
    """
    if not persistent_concepts:
        return []

    concept_names = {c['name'] for c in persistent_concepts}

    # 1. 从 block_top 的 stock_list 提取涨停股，按概念分组
    lu_by_concept = {}
    for cname in concept_names:
        info = heat_by_name.get(cname)
        if info and info.get('stock_list'):
            lu_by_concept[cname] = info['stock_list']

    # 2. 新高股按概念分组
    nh_by_concept = {}
    for s in new_highs:
        for tag in (s.get('concept', '') or '').split('/'):
            tag = tag.strip()
            if tag in concept_names:
                if tag not in nh_by_concept:
                    nh_by_concept[tag] = []
                nh_by_concept[tag].append(s)

    # 3. 合并
    result = []
    for c in persistent_concepts:
        name = c['name']
        lu_list = lu_by_concept.get(name, [])
        nh_list = nh_by_concept.get(name, [])

        lu_codes = {s['code'] for s in lu_list}
        nh_codes = {s['code'] for s in nh_list}
        both_codes = lu_codes & nh_codes

        stocks = []
        # 既涨停又新高 — 最强
        for s in nh_list:
            if s['code'] in both_codes:
                lu_info = next((x for x in lu_list if x['code'] == s['code']), {})
                stocks.append({
                    'code': s['code'], 'name': s['name'], 'type': 'both',
                    'change': s.get('change_pct', 0),
                    'detail': f"涨停({lu_info.get('high_days','首板')}) + 创新高 强度{s.get('strength_score',0)}",
                })
        # 仅涨停
        for s in lu_list:
            if s['code'] not in both_codes:
                stocks.append({
                    'code': s['code'], 'name': s['name'], 'type': 'limit_up',
                    'change': s.get('change', 0),
                    'detail': f"涨停({s.get('high_days','首板')})",
                })
        # 仅新高
        for s in nh_list:
            if s['code'] not in both_codes:
                stocks.append({
                    'code': s['code'], 'name': s['name'], 'type': 'new_high',
                    'change': s.get('change_pct', 0),
                    'detail': f"创新高 强度{s.get('strength_score',0)}",
                })

        # 排序: both > limit_up > new_high, 同类按涨幅降序
        type_order = {'both': 0, 'limit_up': 1, 'new_high': 2}
        stocks.sort(key=lambda x: (type_order.get(x['type'], 9), -x['change']))

        entry = dict(c)
        entry['stocks'] = stocks
        result.append(entry)

    return result


# =====================================================================
#  换手率 & 公告 (东方财富)
# =====================================================================

def fetch_free_float_turnover_batch(stocks):
    """批量获取实际换手率（自由流通股本口径）。"""
    logger.info(f"获取实际换手率: {len(stocks)}只")
    results = {}
    with bounded_pool(10) as executor:
        futures = [executor.submit(eastmoney.fetch_free_float_turnover_for_stock, s) for s in stocks]
        try:
            for f in as_completed(futures, timeout=budget('medium')):
                try:
                    code, turnover = f.result()
                    if turnover is not None:
                        results[code] = turnover
                except Exception as e:
                    logger.warning(f"EM turnover failed: {e}")
        except TimeoutError:
            logger.warning(f"换手率获取超时({budget('medium')}s): {len(results)}/{len(stocks)}完成")
            for f in futures:
                if not f.done():
                    f.cancel()
    logger.info(f"换手率更新: {len(results)}/{len(stocks)}只")
    return results


def fetch_announcements_batch(stocks, days=14):
    """批量获取近期公告 + 新闻。"""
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
        logger.info(f"公告/新闻: 全部{len(stocks)}只已缓存, 跳过")
        return {s['code']: cached.get(s['code'], []) for s in stocks}

    logger.info(f"获取公告+新闻({start_date}~{today}): {len(to_fetch)}只 ({len(stocks)-len(to_fetch)}只已缓存)")

    with bounded_pool(10) as executor:
        futures = [
            executor.submit(eastmoney.fetch_announcements_for_stock, s, start_date, today)
            for s in to_fetch
        ]
        try:
            for f in as_completed(futures, timeout=budget('small')):
                try:
                    code, items = f.result()
                    cached[code] = items
                except Exception as e:
                    logger.warning(f"EM announcements failed: {e}")
        except TimeoutError:
            fetched = sum(1 for s in to_fetch if s['code'] in cached)
            logger.warning(f"公告获取超时({budget('small')}s): {fetched}/{len(to_fetch)}完成")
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
    logger.info(f"公告/新闻匹配: {updated}/{len(stocks)}只")
    return results


# =====================================================================
#  批量enrichment并行调度 (概念 + 换手率 + 公告)
# =====================================================================

def fetch_enrichment_parallel(stocks, ann_days=14):
    """并行获取概念、换手率、公告三类数据。"""
    logger.info("并行获取: 概念标签 + 换手率 + 公告新闻")
    with bounded_pool(3) as executor:
        f_concepts = executor.submit(fetch_all_concepts_batch, stocks)
        f_turnover = executor.submit(fetch_free_float_turnover_batch, stocks)
        f_ann = executor.submit(fetch_announcements_batch, stocks, ann_days)

        try:
            concepts_result = f_concepts.result(timeout=budget('medium'))
        except Exception as e:
            logger.warning(f"概念标签批量失败: {classify_error(e)}")
            concepts_result = {}
        try:
            turnover_result = f_turnover.result(timeout=budget('medium'))
        except Exception as e:
            logger.warning(f"换手率批量失败: {classify_error(e)}")
            turnover_result = {}
        try:
            announcements_result = f_ann.result(timeout=budget('medium'))
        except Exception as e:
            logger.warning(f"公告批量失败: {classify_error(e)}")
            announcements_result = {}

    return concepts_result, turnover_result, announcements_result


# =====================================================================
#  人气排名 (东方财富 + 同花顺)
# =====================================================================

def fetch_popularity_batch(stocks):
    """批量获取人气排名：东方财富逐只 + 同花顺逐只 + 雪球关注排行，三源并行。

    先把股票集合归一化成有序元组再进缓存层 —— new_highs 的顺序在这一步
    还没排序，直接拿它当缓存键会因顺序抖动而永远不命中。
    """
    pairs = tuple(sorted((s['prefix'], s['code']) for s in stocks))
    return _fetch_popularity_batch_cached(pairs)


@cached(POPULARITY_TTL, namespace='popularity_batch')
def _fetch_popularity_batch_cached(pairs):
    logger.info("获取人气排名: EM + THS + 雪球")
    codes = [c for _, c in pairs]
    stock_pairs = list(pairs)

    with bounded_pool(3) as executor:
        f_ths = executor.submit(
            ths.fetch_popularity_for_stocks, codes, tencent.fetch_daily_kline,
        )

        def _fetch_all_em():
            result = {}
            with bounded_pool(10) as inner:
                futures = {
                    inner.submit(eastmoney.fetch_stock_rank, p, c): c
                    for p, c in stock_pairs
                }
                try:
                    for f in as_completed(futures, timeout=budget('small')):
                        code = futures[f]
                        try:
                            res = f.result()
                            if res:
                                result[code] = res
                        except Exception as e:
                            logger.warning(f"EM stock rank failed for {code}: {e}")
                except TimeoutError:
                    logger.warning(f"EM人气排名超时({budget('small')}s): {len(result)}/{len(stock_pairs)}完成")
                    for f in futures:
                        if not f.done():
                            f.cancel()
            return result

        f_em = executor.submit(_fetch_all_em)
        f_xq = executor.submit(xueqiu.fetch_popularity_for_stocks, codes)

        try:
            em_data = f_em.result(timeout=budget('medium'))
        except Exception as e:
            logger.warning(f"EM人气排名失败: {classify_error(e)}")
            em_data = {}
        try:
            ths_data = f_ths.result(timeout=budget('medium'))
        except Exception as e:
            logger.warning(f"THS人气排名失败: {classify_error(e)}")
            ths_data = {}
        try:
            xq_data = f_xq.result(timeout=budget('medium'))
        except Exception as e:
            logger.warning(f"雪球人气排名失败: {classify_error(e)}")
            xq_data = {}

    logger.info(f"人气排名结果: EM={len(em_data)}, THS={len(ths_data)}, 雪球={len(xq_data)}")
    return em_data, ths_data, xq_data


# =====================================================================
#  市场情绪 — @datasource 声明式 fallback
# =====================================================================

@datasource(
    ('ths_pool', ths.fetch_limit_up_pool),
    ('em_pool', lambda: eastmoney.fetch_limit_up_pool_fallback(
        __import__('datetime').date.today().strftime('%Y%m%d'))),
)
def _fetch_limit_up():
    """涨停池: THS优先，EM备用(push2ex，独立于push2his健康状态)。"""
    return (0, 0)


@datasource(
    ('ths_pool', ths.fetch_limit_down_pool),
    ('em_pool', lambda: eastmoney.fetch_limit_down_pool_fallback(
        __import__('datetime').date.today().strftime('%Y%m%d'))),
)
def _fetch_limit_down():
    """跌停池: THS优先，EM备用(push2ex)。"""
    return 0


@datasource(
    ('ths_pool', ths.fetch_broken_pool),
    ('em_pool', lambda: eastmoney.fetch_broken_pool_fallback(
        __import__('datetime').date.today().strftime('%Y%m%d'))),
)
def _fetch_broken_pool():
    """炸板池: THS优先，EM备用(push2ex)。"""
    return 0


@datasource(
    (None, ths.fetch_advance_decline),
    ('em_market', eastmoney.fetch_advance_decline),
    (None, legu.fetch_advance_decline),
)
def _fetch_advance_decline():
    """涨跌家数 (同花顺/选股宝优先，EM备用，乐咕兜底)。"""
    return (0, 0, 0)


def fetch_market_sentiment_data():
    """获取市场情绪原始数据（涨跌停池、涨跌家数、热门题材等）。

    9 个取数任务互相独立，**并发**执行。原来是逐条串行的，总耗时等于各源
    延迟之和，而单个请求最坏要 ~25s (8s 超时 × 2 次重试) —— 这一段能吃掉
    整轮扫描的大半预算，把后面的阶段全挤没。并发后总耗时等于最慢的那一个。
    (`_compute_datasource_health` 早先因为完全相同的原因做过相同的改造。)

    **取数并发、合并串行**: 下面的合并顺序和原来逐条抓取时逐字一致，
    像"涨跌家数没拿到时才用乐咕补"这种先后依赖不受并发影响。

    整批带 budget() 超时: 某个源挂住时本轮就少几个字段 (前端各字段独立
    降级)，而不是把整条流水线拖下水。

    降级逻辑由 @datasource 装饰器自动处理。
    Returns:
        dict — 原始情绪指标，不含周期判断
    """
    sentiment = {
        'limit_up': 0, 'limit_down': 0, 'broken_limit_up': 0,
        'consecutive_limit_up': 0, 'advance': 0, 'decline': 0, 'flat': 0,
    }

    def _concept_rank():
        """概念涨幅榜 + 汇总页。汇总页要拿榜首的名字去查，这两步只能串行。"""
        ranking = ths.fetch_concept_ranking()
        if not ranking:
            return None
        return ranking[0], ths.get_concept_summary()

    def _industry_rank():
        ranking = ths.fetch_industry_ranking()
        if not ranking:
            return None
        return ranking[0], ths.get_industry_summary()

    tasks = {
        'limit_up':    _fetch_limit_up,
        'limit_down':  _fetch_limit_down,
        'broken':      _fetch_broken_pool,
        'adv_dec':     _fetch_advance_decline,
        'legu':        legu.fetch_market_activity,
        'top_heat':    ths.fetch_top_heat_theme,
        'hot_concept': ths.fetch_market_hot_concept,
        'concept':     _concept_rank,
        'industry':    _industry_rank,
    }
    _LABELS = {
        'limit_up': '涨停池', 'limit_down': '跌停池', 'broken': '炸板池',
        'adv_dec': '涨跌家数', 'legu': '乐咕活跃度', 'top_heat': '最热题材',
        'hot_concept': '最热概念', 'concept': '概念涨幅榜', 'industry': '行业涨幅榜',
    }
    # 乐咕只是给已有字段做补充，挂了不影响任何展示 —— 保持 debug，
    # 否则这个源一旦长期不可用，每轮一行 WARNING 就是纯噪音。
    _QUIET = {'legu'}

    got = {}
    sentiment_budget = budget('medium')
    with bounded_pool(len(tasks)) as executor:
        futures = {executor.submit(fn): key for key, fn in tasks.items()}
        try:
            for f in as_completed(futures, timeout=sentiment_budget):
                key = futures[f]
                try:
                    got[key] = f.result()
                except Exception as e:
                    _emit = logger.debug if key in _QUIET else logger.warning
                    _emit(f"[sentiment] {_LABELS[key]} 获取失败: {classify_error(e)}")
        except TimeoutError:
            pending = [_LABELS[futures[f]] for f in futures if not f.done()]
            logger.warning(f"[sentiment] 取数超时({sentiment_budget:.0f}s)，"
                           f"本轮缺: {', '.join(pending)}")
            for f in futures:
                if not f.done():
                    f.cancel()

    # --- 以下全是本地合并，无网络请求 ---

    # 1. 涨停池
    result = got.get('limit_up')
    if result and isinstance(result, tuple) and len(result) == 2:
        sentiment['limit_up'] = result[0]
        sentiment['consecutive_limit_up'] = result[1]

    # 2. 跌停池
    sentiment['limit_down'] = got.get('limit_down') or 0

    # 3. 炸板池
    sentiment['broken_limit_up'] = got.get('broken') or 0

    # 4. 涨跌家数
    result = got.get('adv_dec')
    if result and isinstance(result, tuple) and len(result) == 3:
        sentiment['advance'] = result[0]
        sentiment['decline'] = result[1]
        sentiment['flat'] = result[2]

    # 5. 乐咕市场活跃度补充数据 (真实涨停/跌停、活跃度)
    legu_data = got.get('legu')
    if legu_data:
        sentiment['limit_up_real'] = legu_data.get('limit_up_real', 0)
        sentiment['limit_down_real'] = legu_data.get('limit_down_real', 0)
        sentiment['market_activity'] = legu_data.get('activity', '')
        # 如果涨跌家数还未获取到, 用乐咕数据补充
        if not sentiment['advance'] and legu_data.get('advance'):
            sentiment['advance'] = legu_data['advance']
            sentiment['decline'] = legu_data['decline']
            sentiment['flat'] = legu_data['flat'] + legu_data.get('halt', 0)

    # 6. 最热题材 (THS)
    heat_info = got.get('top_heat')
    if heat_info:
        sentiment['top_heat_theme'] = heat_info['name']
        sentiment['top_heat_score'] = heat_info['heat_score']
        sentiment['top_heat_detail'] = heat_info['detail']

    # 7. 市场最热概念 (THS) — 涨停维度 + 涨跌幅维度
    # 7a. 涨停维度: block_top API (按涨停活跃度)
    hot_name, hot_chg, hot_lu_num = got.get('hot_concept') or (None, 0, 0)
    if hot_name:
        sentiment['market_hot_concept'] = hot_name
        sentiment['market_hot_concept_chg'] = hot_chg
        sentiment['market_hot_concept_lu_num'] = hot_lu_num

    # 7b. 涨跌幅维度: 概念汇总页 (按板块指数涨幅)
    if got.get('concept'):
        top_concept, concept_summary = got['concept']
        sentiment['market_hot_concept_by_chg'] = top_concept[1]
        sentiment['market_hot_concept_by_chg_pct'] = top_concept[2]
        top_info = concept_summary.get(top_concept[1], {})
        if top_info:
            sentiment['market_hot_concept_by_chg_lead_stock'] = top_info.get('lead_stock', '')
            sentiment['market_hot_concept_by_chg_lead_code'] = top_info.get('lead_code', '')
            sentiment['market_hot_concept_by_chg_lead_chg'] = top_info.get('lead_chg')
        logger.info(f"[THS] 概念涨幅第一: {top_concept[1]} ({top_concept[2]:+.2f}%)"
              f"{' · 领涨: ' + top_info.get('lead_stock','') if top_info.get('lead_stock') else ''}")

    # 8. 市场最热行业 (THS)
    if got.get('industry'):
        top, summary = got['industry']
        sentiment['market_hot_industry'] = top[1]
        sentiment['market_hot_industry_chg'] = top[2]
        # Enrich with full summary data (leading stock, net inflow, etc.)
        top_info = summary.get(top[1], {})
        if top_info:
            sentiment['market_hot_industry_lead_stock'] = top_info.get('lead_stock', '')
            sentiment['market_hot_industry_lead_code'] = top_info.get('lead_code', '')
            sentiment['market_hot_industry_lead_chg'] = top_info.get('lead_chg')
            sentiment['market_hot_industry_net_inflow'] = top_info.get('net_inflow')
            sentiment['market_hot_industry_up_count'] = top_info.get('up_count')
            sentiment['market_hot_industry_down_count'] = top_info.get('down_count')
        logger.info(f"[THS] 市场最强行业: {top[1]} ({top[2]:+.2f}%)"
              f"{' · 领涨: ' + top_info.get('lead_stock','') if top_info.get('lead_stock') else ''}")

    return sentiment


def can_backfill_sentiment():
    """判断是否有可用数据源支持情绪历史回补。

    由 fetch_data.py 在 ensure_sentiment_history() 中调用，
    避免业务层直接引用具体数据源名称。
    """
    health = get_source_health()
    return health.get('ths_pool', False) or health.get('em_pool', False)


@datasource(
    ('ths_pool', ths.fetch_sentiment_for_date),
    ('em_pool', eastmoney.fetch_sentiment_for_date),
)
def fetch_sentiment_for_date(date_str):
    """获取指定日期的涨停/跌停/炸板数据（THS优先，EM备用）。

    health_key 按域名粒度检查:
    - ths: data.10jqka.com.cn
    - em_pool: push2ex.eastmoney.com (独立于 push2his K线端点)

    Args:
        date_str: 日期字符串，格式 YYYYMMDD
    Returns:
        dict with limit_up, limit_down, broken_limit_up, consecutive_limit_up
        or None if the date has no data (non-trading day).
    """
    return None
