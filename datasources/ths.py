#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据源: 同花顺 (10jqka.com.cn)
提供: K线数据(月K/日K/后复权)、股票概念/行业标签、概念热度、个股热度排名、行业排名、涨跌停池

K线底层接口: https://d.10jqka.com.cn/v6/line/{market}_{code}/{klt_code}/all.js
K线类型编码: 01=前复权日K, 02=后复权日K, 11=前复权周K, 12=后复权周K, 21=前复权月K, 22=后复权月K
市场前缀: hs_ = 沪深 (sh/sz), sb_ = 北交所 (bj)
数据编码 (差分压缩):
  priceFactor: 价格精度因子 (通常100)
  price: 逗号分隔, 每4个数为一组 [low_base, open_delta, high_delta, close_delta]
    low  = base / priceFactor
    open = (base + delta1) / priceFactor
    high = (base + delta2) / priceFactor
    close= (base + delta3) / priceFactor
  dates: 逗号分隔的 MMDD, 配合 sortYear 还原完整日期
  sortYear: [[year, count], ...] 每年的K线条数
"""

import json
import os
import re
import threading

from datasources import session, TIMEOUT, TIMEOUT_LONG, logger, retry, BATCH_TIMEOUT, classify_error
from datasources import bounded_pool
from datasources.cache import cached

# 个股概念标签缓存时长 —— 见 fetch_stock_concepts 的说明，取短是有意的
CONCEPTS_TTL = 90

# --- Headers ---
THS_HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
    'Referer': 'https://stockpage.10jqka.com.cn/',
}
THS_DATA_HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
    'Referer': 'https://data.10jqka.com.cn/',
}
THS_HOT_HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Referer': 'https://www.10jqka.com.cn/',
}


# Per-scan caches
_block_top_cache = None        # block_top API 单轮缓存
_industry_ranking_cache = None # 行业排名单轮缓存
_industry_summary_cache = None # 行业一览表完整数据 (含领涨股等)
_concept_ranking_cache = None  # 概念板块涨跌幅排名单轮缓存
_concept_summary_cache = None  # 概念一览表完整数据 (含领涨股等)


def clear_scan_cache():
    """Clear per-scan caches. Call at the start of each scan."""
    global _block_top_cache, _industry_ranking_cache, _industry_summary_cache
    global _concept_ranking_cache, _concept_summary_cache
    _block_top_cache = None
    _industry_ranking_cache = None
    _industry_summary_cache = None
    _concept_ranking_cache = None
    _concept_summary_cache = None


# =====================================================================
#  K 线数据 (d.10jqka.com.cn/v6/line)
# =====================================================================

# Per-scan cache for hfq monthly klines
_hfq_cache = {}


def clear_hfq_cache():
    """Clear per-scan hfq cache. Call at the start of each scan."""
    _hfq_cache.clear()


def _to_ths_symbol(prefix, code):
    """Convert prefix+code to THS symbol format."""
    if prefix == 'bj':
        return f'sb_{code}'
    return f'hs_{code}'


def _decode_klines(data):
    """解码 THS 差分压缩的 K 线数据。

    Returns:
        list of [date_str, open, close, high, low]
        date_str 格式: YYYY-MM-DD
    """
    pf = data.get('priceFactor', 1)
    if pf == 0:
        pf = 1
    price_str = data.get('price', '')
    dates_str = data.get('dates', '')
    sort_year = data.get('sortYear', [])

    if not price_str or not dates_str or not sort_year:
        return []

    prices = price_str.split(',')
    dates_raw = dates_str.split(',')

    # 还原完整日期 (sortYear 指定每年条数, dates 是循环的 MMDD)
    full_dates = []
    idx = 0
    for year, count in sort_year:
        for _ in range(count):
            if idx < len(dates_raw):
                full_dates.append(f'{year}{dates_raw[idx]}')
                idx += 1

    klines = []
    for i in range(len(full_dates)):
        pi = i * 4
        if pi + 3 >= len(prices):
            break
        try:
            base = int(prices[pi])
            d1 = int(prices[pi + 1])
            d2 = int(prices[pi + 2])
            d3 = int(prices[pi + 3])
        except (ValueError, IndexError):
            continue

        low = base / pf
        opn = (base + d1) / pf
        high = (base + d2) / pf
        close = (base + d3) / pf

        d = full_dates[i]
        date_fmt = f'{d[:4]}-{d[4:6]}-{d[6:]}'
        klines.append([date_fmt, opn, close, high, low])

    return klines


def _fetch_ths_kline(prefix, code, klt_code):
    """通用 THS K线获取函数。

    Args:
        prefix: 'sh'/'sz'/'bj'
        code: 股票代码
        klt_code: K线类型编码 ('21'=前复权月K, '22'=后复权月K, '01'=前复权日K)
    Returns:
        list of [date, open, close, high, low] or None
    """
    symbol = _to_ths_symbol(prefix, code)
    url = f'https://d.10jqka.com.cn/v6/line/{symbol}/{klt_code}/all.js'
    r = session.get(url, timeout=TIMEOUT, headers=THS_HEADERS)
    if r.status_code != 200:
        return None

    text = r.text
    # JSONP 格式: callback_name({...})
    lp = text.find('(')
    rp = text.rfind(')')
    if lp < 0 or rp < 0 or rp <= lp:
        return None

    data = json.loads(text[lp + 1:rp])
    total = data.get('total', 0)
    if isinstance(total, str):
        total = int(total) if total.isdigit() else 0
    if total < 1:
        return None

    return _decode_klines(data)


@retry(retries=2, delay=0.3)
def fetch_monthly_kline(prefix, code):
    """获取月K线 (前复权)，返回与 eastmoney/tencent 相同结构的 dict。

    Returns:
        dict with code, prefix, all_time_high, high_date, ath_excl_current_month, etc.
        or None on failure.
    """
    klines = _fetch_ths_kline(prefix, code, '21')
    if not klines or len(klines) < 2:
        return None

    ipo_date = klines[0][0]
    first_open = klines[0][1]

    all_time_high = -999999
    high_date = ''
    all_time_low = 999999
    low_date = ''
    for k in klines:
        h, l = k[3], k[4]
        if h > all_time_high:
            all_time_high = h
            high_date = k[0]
        if l < all_time_low:
            all_time_low = l
            low_date = k[0]

    ath_excl_current = -999999
    ath_excl_date = ''
    for k in klines[:-1]:
        h = k[3]
        if h > ath_excl_current:
            ath_excl_current = h
            ath_excl_date = k[0]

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
        'month_count': len(klines),
    }


@retry(retries=2, delay=0.3)
def fetch_daily_kline(prefix, code, days=60):
    """获取日K线 (前复权)，返回与 eastmoney/tencent 相同结构的列表。

    Returns:
        list of [date, open, close, high, low] or None
    """
    klines = _fetch_ths_kline(prefix, code, '01')
    if not klines:
        return None
    # 只返回最近 days 条
    return klines[-days:] if len(klines) > days else klines


@retry(retries=1, delay=0.3)
def _fetch_hfq_monthly(prefix, code):
    """获取月K线 (后复权)，返回 klines 列表或 None。"""
    klines = _fetch_ths_kline(prefix, code, '22')
    if not klines or len(klines) < 2:
        return None
    return klines


def get_hfq_monthly(prefix, code):
    """获取月K线 (后复权)，带单轮缓存。"""
    key = f'{prefix}{code}'
    if key not in _hfq_cache:
        _hfq_cache[key] = _fetch_hfq_monthly(prefix, code)
    return _hfq_cache[key]


def gain_from_low_hfq(prefix, code):
    """后复权计算距历史低点涨幅。"""
    klines = get_hfq_monthly(prefix, code)
    if not klines:
        return None
    try:
        min_low = min(k[4] for k in klines)
        current_close = klines[-1][2]
        if min_low <= 0 or current_close <= 0:
            return None
        return round((current_close - min_low) / min_low * 100, 2)
    except Exception as e:
        logger.warning(f"[THS] gain_from_low_hfq failed for {prefix}{code}: {e}")
        return None


def ipo_price_hfq(prefix, code):
    """后复权 IPO 价格（首根K线开盘价）。"""
    klines = get_hfq_monthly(prefix, code)
    if not klines:
        return None
    try:
        return klines[0][1]
    except Exception as e:
        logger.warning(f"[THS] ipo_price_hfq failed for {prefix}{code}: {e}")
        return None


# =====================================================================
#  概念/行业标签
# =====================================================================

# --- Blacklists for concept filtering ---
# placeholder, will be filled below
BOARD_BLACKLIST = set()
CONCEPT_BLACKLIST_KEYWORDS = []


def _init_blacklists():
    """Initialize blacklists (called at module load)."""
    global BOARD_BLACKLIST, CONCEPT_BLACKLIST_KEYWORDS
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
    CONCEPT_BLACKLIST_KEYWORDS = [
        '板块', '指数', '成份', '上证', '深证', '中证', '沪深',
        'MSCI', '标普', '富时', '罗素',
        '省', '自治区', '直辖',
        '昨日', '今日', '近期', '重仓',
        '同花顺', '龙虎榜', '打板',
    ]


_init_blacklists()


# --- Stock concepts/industry ---

@retry(retries=2, delay=0.3, default=(None, None, [], {}, []))
@cached(CONCEPTS_TTL, namespace='ths_stock_concepts')
def fetch_stock_concepts(code):
    """Fetch industry & concept tags from THS for a single stock code.
    Returns (industry, concept_str, concept_codes, concept_chg_map, industry_codes).

    TTL 刻意取短: 概念/行业标签本身几个月才变一次，但返回值里的
    concept_chg_map 是**板块实时涨跌幅**，会喂给 assign_driving_concept 的
    方向打分，缓存久了驱动题材判断就失真了。90s 相对于 ~50s 的单轮耗时
    只多一轮的陈旧度，但在百只新高的日子里能把对 d.10jqka 的请求量减半。
    """
    url = f'https://d.10jqka.com.cn/v2/stockblock/hs_{code}/last.js'
    r = session.get(url, timeout=TIMEOUT, headers=THS_HEADERS)
    r.raise_for_status()
    txt = r.text
    try:
        start = txt.index('(') + 1
        end = txt.rindex(')')
        data = json.loads(txt[start:end])
    except (ValueError, json.JSONDecodeError) as e:
        logger.warning(f"[THS] Failed to parse concepts response for {code}: {e}")
        return None, None, [], {}, [], []

    industries = []
    concepts = []
    concept_codes = []
    concept_chg_map = {}

    for item in data.get('items', []):
        bid = item.get('id', 0)
        name = item.get('name', '')
        chg_str = item.get('199112', '')
        if not name:
            continue

        prefix = str(bid)[:3]
        chg = float(chg_str) if chg_str else None
        concept_chg_map[str(bid)] = chg

        if prefix in ('881', '884'):
            if name not in BOARD_BLACKLIST and not any(kw in name for kw in CONCEPT_BLACKLIST_KEYWORDS):
                industries.append((name, str(bid)))
        elif prefix in ('885', '886'):
            if name in BOARD_BLACKLIST:
                continue
            if any(kw in name for kw in CONCEPT_BLACKLIST_KEYWORDS):
                continue
            concepts.append(name)
            concept_codes.append(str(bid))

    # 优先用 881 大类 (有涨跌幅数据, 且与行业排名接口名称一致)
    industries.sort(key=lambda x: (0 if x[1][:3] == '881' else 1))
    industry = industries[0][0] if industries else ''
    industry_codes = [ic[1] for ic in industries]
    # industry_names: 每个行业板块的原始名称, 与 industry_codes 一一对应
    industry_names = [ic[0] for ic in industries]
    concept_str = '/'.join(concepts) if concepts else ''
    return industry, concept_str, concept_codes, concept_chg_map, industry_codes, industry_names


# --- Concept heat ---

_block_top_lock = threading.Lock()


def _get_block_top():
    """获取 block_top 数据，单轮内缓存复用。

    锁保证 single-flight。情绪面板改并发后，涨停池 / 最热题材 / 最热概念
    三个任务同时进来，都看到缓存为 None，会对同一个反爬接口发三次相同请求 ——
    白白 3 倍负载，还拖慢正是要提速的那一段。加锁后后到的线程等第一个填完
    缓存直接复用。

    (与 _get_ths_v_cookie 是同一类竞态，但那边重复构造的是 V8 isolate，
     后果是整个进程 abort；这边只是浪费请求。)
    """
    global _block_top_cache
    if _block_top_cache is not None:
        return _block_top_cache
    with _block_top_lock:
        if _block_top_cache is not None:   # 等锁期间别人可能已经填好了
            return _block_top_cache
        return _fetch_block_top_uncached()


def _fetch_block_top_uncached():
    global _block_top_cache
    try:
        url = 'https://data.10jqka.com.cn/dataapi/limit_up/block_top/?filter=HS'
        r = session.get(url, timeout=TIMEOUT_LONG, headers=THS_DATA_HEADERS)
        boards = r.json().get('data', [])
        _block_top_cache = boards or []
    except Exception as e:
        logger.warning(f"[THS] block_top fetch failed: {e}")
        _block_top_cache = []
    return _block_top_cache


def fetch_concept_heat():
    """Fetch concept board heat rankings from THS limit-up data API.
    Returns (by_code, by_name, history_names).

    每个概念的 info 包含:
      - days: 连续上榜天数 (THS 接口直接返回)
      - rank: 当日排名
      - stock_list: 该板块下的涨停个股列表
        [{'code','name','change','high_days','reason_type','continue_num'}, ...]
    """
    by_code = {}
    by_name = {}
    history_names = set()

    # --- Fetch today's heat data (cached) ---
    boards = _get_block_top()
    if not boards:
        logger.warning("[THS] 概念热度: block_top返回空")
        return by_code, by_name, history_names

    try:
        for rank, b in enumerate(boards, 1):
            code = str(b.get('code', ''))
            name = b.get('name', '')
            lu = b.get('limit_up_num', 0)
            cn = b.get('continuous_plate_num', 0)
            days = b.get('days', 0)
            chg = b.get('change', 0)
            high = b.get('high', '')
            heat_score = lu * 3 + cn * 5 + min(days, 10)

            # 提取涨停个股列表
            raw_stocks = b.get('stock_list', [])
            stock_list = []
            for s in raw_stocks:
                stock_list.append({
                    'code': str(s.get('code', '')),
                    'name': s.get('name', ''),
                    'change': s.get('change_rate', 0),
                    'high_days': s.get('high', '首板'),
                    'reason_type': s.get('reason_type', ''),
                    'continue_num': s.get('continue_num', 0),
                })

            info = {
                'name': name, 'limit_up_num': lu, 'continuous_num': cn,
                'days': days, 'change': chg, 'high': high, 'heat_score': heat_score,
                'rank': rank, 'stock_list': stock_list,
            }
            if code:
                by_code[code] = info
            if name:
                by_name[name] = info
                history_names.add(name)

        logger.info(f"[THS] 概念热度: {len(boards)}个板块 "
              f"(top: {boards[0]['name']} LU={boards[0]['limit_up_num']} "
              f"CN={boards[0]['continuous_plate_num']} days={boards[0]['days']})")
    except Exception as e:
        logger.warning(f"[THS] 概念热度解析失败: {classify_error(e)}")

    return by_code, by_name, history_names


def fetch_hot_boards_for_date(date_str):
    """获取指定历史日期的热门题材 top5 (THS block_top 接口)。

    Args:
        date_str: YYYYMMDD 格式日期
    Returns:
        list of {'name', 'chg', 'lu', 'cn', 'days'} top5 热门题材，失败返回 []
    """
    url = f'https://data.10jqka.com.cn/dataapi/limit_up/block_top/?filter=HS&date={date_str}'
    try:
        r = session.get(url, timeout=TIMEOUT, headers=THS_DATA_HEADERS)
        boards = r.json().get('data', [])
        if not boards:
            return []
        result = []
        for b in boards[:5]:
            result.append({
                'name': b.get('name', ''),
                'chg': round(b.get('change', 0), 2),
                'lu': b.get('limit_up_num', 0),
                'cn': b.get('continuous_plate_num', 0),
                'days': b.get('days', 0),
            })
        return result
    except Exception as e:
        logger.warning(f"[THS] 热门题材({date_str})获取失败: {classify_error(e)}")
        return []



# --- Per-stock hot rank ---

# Day-level cache for THS yesterday ranks
_ths_yesterday_cache = {'date': '', 'data': {}}


@retry(retries=1, delay=0.5, default={'ths_rank': 0, 'ths_rank_change': 0,
       'ths_hot_value': '0', 'ths_analysis': '', 'ths_news': []})
def fetch_stock_rank(code, today_str, yesterday_str, yesterday_rank_cached=None):
    """Fetch THS hot rank for a single stock (today + yesterday for rank change).
    Returns dict with ths_rank, ths_rank_change, ths_hot_value, ths_news.
    """
    result = {'ths_rank': 0, 'ths_rank_change': 0, 'ths_hot_value': '0',
              'ths_analysis': '', 'ths_news': []}

    url = (f'https://eq.10jqka.com.cn/earlyInterpret/index.php'
           f'?con=index&act=getIndexData&stockCode={code}&date={today_str}')
    r = session.get(url, headers=THS_HOT_HEADERS, timeout=TIMEOUT)
    data = r.json().get('data', {})
    if not isinstance(data, dict):
        return result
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

    # Rank change
    if today_rank > 0 and yesterday_str:
        if yesterday_rank_cached is not None and yesterday_rank_cached > 0:
            result['ths_rank_change'] = yesterday_rank_cached - today_rank
        else:
            try:
                url2 = (f'https://eq.10jqka.com.cn/earlyInterpret/index.php'
                        f'?con=index&act=getIndexData&stockCode={code}&date={yesterday_str}')
                r2 = session.get(url2, headers=THS_HOT_HEADERS, timeout=TIMEOUT)
                info2 = (r2.json().get('data') or {})
                if not isinstance(info2, dict):
                    info2 = {}
                info2 = info2.get('stockInfo', {})
                yesterday_rank = int(info2.get('hotRank', 0))
                if yesterday_rank > 0:
                    result['ths_rank_change'] = yesterday_rank - today_rank
                    result['_yesterday_rank'] = yesterday_rank
            except Exception as e:
                logger.warning(f"THS yesterday rank fetch failed for {code}: {e}")

    return result


def fetch_popularity_for_stocks(codes, fetch_daily_kline_fn):
    """Fetch THS hot rank for a list of stock codes in parallel.
    `fetch_daily_kline_fn` is used to determine trading dates.
    Returns dict {code: {ths_rank, ths_rank_change, ths_hot_value}}.
    """
    from datetime import date, timedelta
    from concurrent.futures import ThreadPoolExecutor, as_completed, TimeoutError

    # Determine today and yesterday date strings (YYYYMMDD)
    ref_klines = fetch_daily_kline_fn('sh', '000001', days=5)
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
    logger.info(f"[THS] 个股热度查询: {len(codes)} stocks, date={today_str}, prev={yesterday_str} "
          f"({cached_count} yesterday-ranks cached)")

    result = {}
    with bounded_pool(10) as executor:
        futures = {
            executor.submit(
                fetch_stock_rank, code, today_str, yesterday_str,
                yesterday_rank_cached=yd_cache.get(code)
            ): code
            for code in codes
        }
        try:
            for f in as_completed(futures, timeout=BATCH_TIMEOUT['medium']):
                code = futures[f]
                try:
                    res = f.result()
                    result[code] = res
                    if '_yesterday_rank' in res and code not in yd_cache:
                        yd_cache[code] = res['_yesterday_rank']
                except Exception as e:
                    logger.warning(f"THS stock rank failed for {code}: {e}")
        except TimeoutError:
            logger.warning(f"[THS] 个股热度查询超时 ({BATCH_TIMEOUT['medium']}s): {len(result)}/{len(codes)} fetched")
            for f in futures:
                if not f.done():
                    f.cancel()

    return result


# --- Industry ranking ---

# v Cookie generator for THS anti-crawl (q.10jqka.com.cn)
_THS_V_JS_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'ths_v.js')
_ths_v_code = None  # lazily initialized
# 这把锁是必须的，不是防御性编程。见下面的说明。
_ths_v_lock = threading.Lock()


def _get_ths_v_cookie():
    """Generate THS 'v' cookie value via embedded JS (py_mini_racer).
    Result is cached for the process lifetime (cookie is time-based, regenerated each call to v()).

    **整个函数在锁内执行。** 原来是无锁的 `if _ths_v_code is None: ... = MiniRacer()`,
    典型的 check-then-set 竞态。两个调用者 (概念涨幅榜 / 行业涨幅榜) 以前是串行的,
    竞态一直潜伏; 情绪面板改并发后它们同时跑, 双双看到 None, 各自构造一个
    MiniRacer, 同进程内 V8 被初始化两次:

        [FATAL:partition_address_space.cc(243)]
        Check failed: !IsConfigurablePoolInitialized()

    这不是 Python 异常, 是 V8 直接 abort —— 上面的 try/except 拦不住, 整个扫描
    子进程当场被 SIGTRAP 打死 (app.py 看到的 exit=-5)。每轮扫描都是全新子进程,
    _ths_v_code 每轮都从 None 开始, 所以这个竞态几乎每轮都会撞上。

    锁的范围覆盖 .call() 而不只是初始化: 一个 MiniRacer 实例背后是一个 V8
    isolate, 并发调用本身也不安全, 而 v() 只是算个时间戳 cookie, 串行化的代价
    可以忽略。
    """
    global _ths_v_code
    with _ths_v_lock:
        try:
            import py_mini_racer
            if _ths_v_code is None:
                with open(_THS_V_JS_PATH, 'r', encoding='utf-8') as f:
                    js_content = f.read()
                _ths_v_code = py_mini_racer.MiniRacer()
                _ths_v_code.eval(js_content)
            return _ths_v_code.call('v')
        except Exception as e:
            logger.warning(f"[THS] v cookie generation failed: {e}")
            return None


def _fetch_industry_ranking_via_summary():
    """Fetch industry ranking from THS industry summary page (q.10jqka.com.cn/thshy/).
    Returns list of (code, name, change_pct) sorted by change_pct descending, or None on failure.

    Side effect: populates _industry_summary_cache with full data (including leading stock etc.)
    accessible via get_industry_summary().

    Uses the same endpoint as akshare's stock_board_industry_summary_ths,
    which returns all ~90 industries with change_pct directly (2 HTTP requests).
    """
    global _industry_summary_cache

    from io import StringIO
    from bs4 import BeautifulSoup
    import pandas as pd

    v_code = _get_ths_v_cookie()
    if not v_code:
        return None

    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                       '(KHTML, like Gecko) Chrome/89.0.4389.90 Safari/537.36',
        'Cookie': f'v={v_code}',
    }

    try:
        # Fetch page 1 to get total pages
        url = 'http://q.10jqka.com.cn/thshy/index/field/199112/order/desc/page/1/ajax/1/'
        r = session.get(url, headers=headers, timeout=TIMEOUT_LONG)
        if r.status_code != 200:
            logger.warning(f"[THS] industry summary page 1 HTTP {r.status_code}")
            return None

        soup = BeautifulSoup(r.text, features='lxml')
        page_info = soup.find(name='span', attrs={'class': 'page_info'})
        if not page_info:
            logger.warning("[THS] industry summary: page_info not found (anti-crawl?)")
            return None
        total_pages = int(page_info.text.split('/')[1])

        # Collect all page responses (HTML text + parsed soup) to avoid re-fetching
        page_responses = [(r.text, soup)]
        for page in range(2, total_pages + 1):
            url = f'http://q.10jqka.com.cn/thshy/index/field/199112/order/desc/page/{page}/ajax/1/'
            rp = session.get(url, headers=headers, timeout=TIMEOUT_LONG)
            if rp.status_code == 200:
                page_responses.append((rp.text, BeautifulSoup(rp.text, features='lxml')))

        # Parse tables from all pages
        all_df = pd.DataFrame()
        for html_text, _ in page_responses:
            df = pd.read_html(StringIO(html_text))[0]
            all_df = pd.concat([all_df, df], ignore_index=True)

        # Extract board codes and leading stock codes from href links across all pages
        # Board: /thshy/detail/code/881105/  -> industry code
        # Lead stock: /stockpage.10jqka.com.cn/600792/ -> stock code
        code_map = {}        # {industry_name: board_code}
        lead_code_map = {}   # {lead_stock_name: stock_code}
        for _, page_soup in page_responses:
            table = page_soup.find('table')
            if not table or not table.find('tbody'):
                continue
            for tr in table.find('tbody').find_all('tr'):
                tds = tr.find_all('td')
                if len(tds) < 12:
                    continue
                # td[1]: board name + link with board code
                board_link = tds[1].find('a', href=True)
                if board_link:
                    bm = re.search(r'/thshy/detail/code/(\d+)/', board_link['href'])
                    if bm:
                        code_map[board_link.text.strip()] = bm.group(1)
                # td[9]: lead stock name + link with stock code
                lead_link = tds[9].find('a', href=True)
                if lead_link:
                    lm = re.search(r'/(\d{6})/', lead_link['href'])
                    if lm:
                        lead_code_map[lead_link.text.strip()] = lm.group(1)

        # Normalize column names (may vary: '涨跌幅(%)' or '涨跌幅')
        chg_col = [c for c in all_df.columns if '涨跌幅' in str(c)][0]
        # Find leading stock change column (the second '涨跌幅' column)
        chg_cols = [c for c in all_df.columns if '涨跌幅' in str(c)]
        lead_chg_col = chg_cols[1] if len(chg_cols) > 1 else None
        name_col = '板块'

        # Build results and full summary
        results = []
        summary = {}  # {industry_name: {code, chg, volume, amount, net_inflow, up, down, avg_price, lead_stock, lead_price, lead_chg}}
        for _, row in all_df.iterrows():
            name = str(row[name_col]).strip()
            try:
                chg = float(row[chg_col])
            except (ValueError, TypeError):
                continue
            code = code_map.get(name, '')
            results.append((code, name, round(chg, 2)))

            # Build full summary entry
            entry = {
                'code': code,
                'name': name,
                'chg_pct': round(chg, 2),
            }
            # Safely extract optional columns
            for col, key in [
                ('总成交量', 'volume'), ('总成交额', 'amount'), ('净流入', 'net_inflow'),
                ('上涨家数', 'up_count'), ('下跌家数', 'down_count'), ('均价', 'avg_price'),
            ]:
                matching = [c for c in all_df.columns if col in str(c)]
                if matching:
                    try:
                        entry[key] = float(row[matching[0]])
                    except (ValueError, TypeError):
                        pass
            # Leading stock
            lead_cols = [c for c in all_df.columns if '领涨股' in str(c) and '最新价' not in str(c) and '涨跌幅' not in str(c)]
            if lead_cols:
                lead_name = str(row[lead_cols[0]]).strip()
                entry['lead_stock'] = lead_name
                entry['lead_code'] = lead_code_map.get(lead_name, '')
            price_cols = [c for c in all_df.columns if '最新价' in str(c)]
            if price_cols:
                try:
                    entry['lead_price'] = float(row[price_cols[0]])
                except (ValueError, TypeError):
                    pass
            if lead_chg_col is not None:
                try:
                    entry['lead_chg'] = float(row[lead_chg_col])
                except (ValueError, TypeError):
                    pass

            summary[name] = entry

        results.sort(key=lambda x: x[2], reverse=True)
        _industry_summary_cache = summary
        return results

    except Exception as e:
        logger.warning(f"[THS] industry summary fetch failed: {e}")
        return None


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


def _fetch_industry_ranking_via_time():
    """Fallback: fetch industry ranking via v4/time API (84 individual requests).
    Returns list of (code, name, change_pct) sorted descending.
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed, TimeoutError

    def _fetch_one(code):
        try:
            url = f'https://d.10jqka.com.cn/v4/time/bk_{code}/last.js'
            r = session.get(url, headers=THS_HEADERS, timeout=TIMEOUT_LONG)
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
        except Exception as e:
            logger.warning(f"THS industry fetch failed for {code}: {e}")
        return None

    results = []
    with bounded_pool(15) as pool:
        futures = {pool.submit(_fetch_one, c): c for c in THS_INDUSTRY_CODES}
        try:
            for f in as_completed(futures, timeout=BATCH_TIMEOUT['mini']):
                try:
                    r = f.result()
                    if r:
                        results.append(r)
                except Exception as e:
                    logger.warning(f"THS industry fetch failed for {futures[f]}: {e}")
        except TimeoutError:
            logger.warning(f"[THS] 行业排名(v4/time)超时 ({BATCH_TIMEOUT['mini']}s): "
                  f"{len(results)}/{len(THS_INDUSTRY_CODES)} fetched")
            for f in futures:
                if not f.done():
                    f.cancel()
    results.sort(key=lambda x: x[2], reverse=True)
    return results


def fetch_industry_ranking():
    """Fetch all THS industry boards sorted by change_pct (cached per scan).
    Returns list of (code, name, change_pct) sorted descending.

    Primary: THS industry summary page (2 requests, direct change_pct).
    Fallback: v4/time API per board (84 requests, calculate change_pct from intraday data).
    """
    global _industry_ranking_cache
    if _industry_ranking_cache is not None:
        return _industry_ranking_cache

    # Primary: summary page
    results = _fetch_industry_ranking_via_summary()
    if results and len(results) > 0:
        source = 'summary'
    else:
        # Fallback: v4/time per-board
        logger.info("[THS] 行业一览表不可用, 降级到v4/time逐只查询")
        results = _fetch_industry_ranking_via_time()
        source = 'v4/time'

    logger.info(f"[THS] 行业板块排名({source}): {len(results)}个行业")
    if len(results) >= 3:
        logger.info(f"[THS] 行业Top3: {results[0][1]}({results[0][2]:+.2f}%), "
              f"{results[1][1]}({results[1][2]:+.2f}%), "
              f"{results[2][1]}({results[2][2]:+.2f}%)")
    _industry_ranking_cache = results
    return results


def get_industry_summary():
    """Return full industry summary data (cached, populated by fetch_industry_ranking).

    Must call fetch_industry_ranking() first to populate the cache.

    Returns:
        dict {industry_name: {code, name, chg_pct, volume, amount, net_inflow,
              up_count, down_count, avg_price, lead_stock, lead_price, lead_chg}}
        or empty dict if summary data unavailable (e.g. fallback to v4/time was used).
    """
    return _industry_summary_cache or {}


# --- Concept ranking (data.10jqka.com.cn/funds/gnzjl) ---

def _fetch_concept_ranking_via_summary():
    """Fetch concept board ranking from THS concept fund flow page.
    URL: data.10jqka.com.cn/funds/gnzjl/field/tradezdf/order/desc/page/1/ajax/1/free/1/
    Returns list of (code, name, change_pct) sorted by change_pct descending, or None on failure.

    Side effect: populates _concept_summary_cache with full data.

    Only fetches the first page (top 50 concepts by change_pct) — 1 HTTP request.
    Requires v cookie for anti-crawl.
    """
    global _concept_summary_cache

    from io import StringIO
    from bs4 import BeautifulSoup
    import pandas as pd

    v_code = _get_ths_v_cookie()
    if not v_code:
        return None

    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                       '(KHTML, like Gecko) Chrome/89.0.4389.90 Safari/537.36',
        'Cookie': f'v={v_code}',
        'Referer': 'https://data.10jqka.com.cn/',
    }

    try:
        url = 'https://data.10jqka.com.cn/funds/gnzjl/field/tradezdf/order/desc/page/1/ajax/1/free/1/'
        r = session.get(url, headers=headers, timeout=TIMEOUT_LONG)
        if r.status_code != 200:
            logger.warning(f"[THS] concept fund flow page HTTP {r.status_code}")
            return None

        soup = BeautifulSoup(r.text, features='lxml')

        # Parse table via pandas
        try:
            df = pd.read_html(StringIO(r.text))[0]
        except (ValueError, IndexError):
            logger.warning("[THS] concept fund flow: failed to parse HTML table")
            return None

        if len(df) == 0:
            return None

        # Extract board codes and leading stock codes from href links
        code_map = {}        # {concept_name: board_code}
        lead_code_map = {}   # {lead_stock_name: stock_code}
        table = soup.find('table')
        if table and table.find('tbody'):
            for tr in table.find('tbody').find_all('tr'):
                tds = tr.find_all('td')
                if len(tds) < 8:
                    continue
                # td[1]: concept name + link with board code
                board_link = tds[1].find('a', href=True)
                if board_link:
                    bm = re.search(r'/gn/detail/code/(\d+)/', board_link.get('href', ''))
                    if bm:
                        code_map[board_link.text.strip()] = bm.group(1)
                # Leading stock: search later tds for stock page link
                for td in tds[7:]:
                    lead_link = td.find('a', href=True)
                    if lead_link and re.search(r'/(\d{6})/', lead_link.get('href', '')):
                        lm = re.search(r'/(\d{6})/', lead_link['href'])
                        if lm:
                            lead_code_map[lead_link.text.strip()] = lm.group(1)
                        break

        # Columns: 序号, 行业(=概念名), 行业指数, 涨跌幅, 流入资金(亿), 流出资金(亿), 净额(亿), 公司家数, 领涨股, 涨跌幅.1, 当前价(元)
        # Note: column name says "行业" but this is the concept board name
        chg_cols = [c for c in df.columns if '涨跌幅' in str(c)]
        if not chg_cols:
            logger.warning("[THS] concept fund flow: no '涨跌幅' column found")
            return None
        chg_col = chg_cols[0]
        lead_chg_col = chg_cols[1] if len(chg_cols) > 1 else None
        name_col = '行业'  # gnzjl uses '行业' as column name for concept boards

        results = []
        summary = {}
        for _, row in df.iterrows():
            name = str(row.get(name_col, '')).strip()
            if not name or name == 'nan':
                continue
            chg_str = str(row.get(chg_col, '')).replace('%', '').strip()
            try:
                chg = float(chg_str)
            except (ValueError, TypeError):
                continue
            code = code_map.get(name, '')
            results.append((code, name, round(chg, 2)))

            entry = {
                'code': code,
                'name': name,
                'chg_pct': round(chg, 2),
            }
            # Net inflow
            net_cols = [c for c in df.columns if '净额' in str(c)]
            if net_cols:
                try:
                    entry['net_inflow'] = float(row[net_cols[0]])
                except (ValueError, TypeError):
                    pass
            # Company count
            count_cols = [c for c in df.columns if '公司家数' in str(c)]
            if count_cols:
                try:
                    entry['company_count'] = int(row[count_cols[0]])
                except (ValueError, TypeError):
                    pass
            # Leading stock
            lead_cols = [c for c in df.columns if '领涨股' in str(c)]
            if lead_cols:
                lead_name = str(row[lead_cols[0]]).strip()
                if lead_name and lead_name != 'nan':
                    entry['lead_stock'] = lead_name
                    entry['lead_code'] = lead_code_map.get(lead_name, '')
            if lead_chg_col is not None:
                lead_chg_str = str(row.get(lead_chg_col, '')).replace('%', '').strip()
                try:
                    entry['lead_chg'] = float(lead_chg_str)
                except (ValueError, TypeError):
                    pass

            summary[name] = entry

        results.sort(key=lambda x: x[2], reverse=True)
        _concept_summary_cache = summary
        return results

    except Exception as e:
        logger.warning(f"[THS] concept fund flow fetch failed: {e}")
        return None


def fetch_concept_ranking():
    """Fetch THS concept boards sorted by change_pct (cached per scan).
    Returns list of (code, name, change_pct) sorted descending, top ~30.
    """
    global _concept_ranking_cache
    if _concept_ranking_cache is not None:
        return _concept_ranking_cache

    results = _fetch_concept_ranking_via_summary()
    if results and len(results) > 0:
        logger.info(f"[THS] 概念涨跌排名: {len(results)}个概念")
        if len(results) >= 3:
            logger.info(f"[THS] 概念Top3: {results[0][1]}({results[0][2]:+.2f}%), "
                  f"{results[1][1]}({results[1][2]:+.2f}%), "
                  f"{results[2][1]}({results[2][2]:+.2f}%)")
        _concept_ranking_cache = results
    else:
        logger.warning("[THS] 概念涨跌排名获取失败 (v cookie生成失败或页面无法访问)")
        _concept_ranking_cache = []
    return _concept_ranking_cache


def get_concept_summary():
    """Return full concept summary data (cached, populated by fetch_concept_ranking).
    Returns dict {concept_name: {code, name, chg_pct, ...}} or empty dict.
    """
    return _concept_summary_cache or {}


# --- Limit-up/down/broken pools (for sentiment) ---

_PAGE_SIZE = 200  # THS API 单页上限

def _fetch_pool_paginated(base_path, date_str=None):
    """分页获取 THS 涨跌停/炸板池全量数据。

    Args:
        base_path: API 路径, 如 'limit_up_pool', 'lower_limit_pool', 'open_limit_pool'
        date_str: 可选，历史日期 YYYYMMDD 格式
    Returns:
        list[dict] — 全部 info 记录
    Raises:
        ValueError: 首页返回空数据
    """
    all_items = []
    page = 1
    while True:
        url = (f'https://data.10jqka.com.cn/dataapi/limit_up/{base_path}/'
               f'?page={page}&limit={_PAGE_SIZE}')
        if date_str:
            url += f'&date={date_str}'
        r = session.get(url, timeout=TIMEOUT, headers=THS_DATA_HEADERS)
        data = r.json()
        page_data = data.get('data') or {}
        items = page_data.get('info') or []

        if page == 1 and not items:
            label = date_str or 'today'
            raise ValueError(
                f"THS {base_path} 返回空数据 (date={label}, HTTP {r.status_code})")

        all_items.extend(items)

        # 检查是否还有下一页
        total = (page_data.get('page') or {}).get('total', 0)
        try:
            total = int(total)
        except (ValueError, TypeError):
            total = 0
        if len(all_items) >= total or len(items) < _PAGE_SIZE:
            break
        page += 1

    return all_items


def fetch_limit_up_pool(date_str=None):
    """Fetch THS limit-up pool. Returns (count, consecutive_count) or raises on failure.

    Args:
        date_str: 可选，历史日期 YYYYMMDD 格式。为 None 时获取当日数据。
    Raises:
        ConnectionError / requests exceptions: 网络不通
        ValueError: 网络通但接口返回空数据
    """
    items = _fetch_pool_paginated('limit_up_pool', date_str)

    # 连板判断: high_days_value (数值, >=2 为连板)
    # 截至 2026-03, 该字段始终返回 null, 实际连板数据由 block_top 的 continue_num 补充
    # is_again_limit / change_tag=LIMIT_BACK 表示"日内回封板"(炸板后重新封住), 不是连板
    consecutive = 0
    has_hdv = False
    for s in items:
        hdv = s.get('high_days_value')
        if hdv is not None:
            has_hdv = True
            try:
                if int(hdv) >= 2:
                    consecutive += 1
            except (ValueError, TypeError):
                pass

    # high_days_value 全部缺失时, 从 block_top 的 stock_list 补充连板数据
    # block_top 支持 date 参数, 当日和历史均可查询
    if not has_hdv:
        try:
            if date_str:
                # 历史查询: 直接请求带 date 的 block_top
                bt_url = f'https://data.10jqka.com.cn/dataapi/limit_up/block_top/?filter=HS&date={date_str}'
                bt_r = session.get(bt_url, timeout=TIMEOUT_LONG, headers=THS_DATA_HEADERS)
                bt_boards = bt_r.json().get('data', [])
            else:
                # 当日: 复用缓存
                bt_boards = _get_block_top()
            seen = set()
            for b in bt_boards:
                for stk in b.get('stock_list', []):
                    cn = stk.get('continue_num', 0)
                    code = stk.get('code', '')
                    if cn and cn >= 2 and code not in seen:
                        seen.add(code)
            if seen:
                consecutive = len(seen)
                logger.debug(f"[THS] 连板数由 block_top 补充: {consecutive}只")
        except Exception:
            pass

    label = f"date={date_str}" if date_str else "today"
    pages = (len(items) + _PAGE_SIZE - 1) // _PAGE_SIZE
    extra = f" ({pages}页)" if pages > 1 else ""
    logger.info(f"[THS] 涨停池({label}): {len(items)}只{extra}, 连板: {consecutive}只")
    return len(items), consecutive


def fetch_limit_down_pool(date_str=None):
    """Fetch THS limit-down pool. Returns count or raises on failure.

    Args:
        date_str: 可选，历史日期 YYYYMMDD 格式。为 None 时获取当日数据。
    """
    items = _fetch_pool_paginated('lower_limit_pool', date_str)
    label = f"date={date_str}" if date_str else "today"
    pages = (len(items) + _PAGE_SIZE - 1) // _PAGE_SIZE
    extra = f" ({pages}页)" if pages > 1 else ""
    logger.info(f"[THS] 跌停池({label}): {len(items)}只{extra}")
    return len(items)


def fetch_broken_pool(date_str=None):
    """Fetch THS broken limit-up pool. Returns count or raises on failure.

    Args:
        date_str: 可选，历史日期 YYYYMMDD 格式。为 None 时获取当日数据。
    """
    items = _fetch_pool_paginated('open_limit_pool', date_str)
    label = f"date={date_str}" if date_str else "today"
    pages = (len(items) + _PAGE_SIZE - 1) // _PAGE_SIZE
    extra = f" ({pages}页)" if pages > 1 else ""
    logger.info(f"[THS] 炸板池({label}): {len(items)}只{extra}")
    return len(items)


def fetch_sentiment_for_date(date_str):
    """获取指定历史日期的涨停/跌停/炸板/涨跌家数 (THS源)。

    Args:
        date_str: 日期字符串，格式 YYYYMMDD
    Returns:
        dict with limit_up, limit_down, broken_limit_up, consecutive_limit_up,
        advance, decline
        or None if the date has no data (non-trading day).
    """
    try:
        limit_up, consecutive_limit_up = fetch_limit_up_pool(date_str)
    except Exception:
        return None

    if limit_up == 0:
        return None

    limit_down = 0
    try:
        limit_down = fetch_limit_down_pool(date_str)
    except Exception:
        pass

    broken_limit_up = 0
    try:
        broken_limit_up = fetch_broken_pool(date_str)
    except Exception:
        pass

    # 历史涨跌家数 (选股宝 pcp_distribution 支持 date 参数)
    advance, decline = 0, 0
    try:
        advance, decline, _ = fetch_advance_decline(date_str)
    except Exception:
        pass

    return {
        'limit_up': limit_up,
        'limit_down': limit_down,
        'broken_limit_up': broken_limit_up,
        'consecutive_limit_up': consecutive_limit_up,
        'advance': advance,
        'decline': decline,
    }


def fetch_top_heat_theme():
    """Fetch top heat theme from THS block_top (cached).
    Returns dict with name, heat_score, detail or empty dict on failure.
    """
    heat_boards = _get_block_top()
    if heat_boards:
        top = heat_boards[0]
        lu = top.get('limit_up_num', 0)
        cn = top.get('continuous_plate_num', 0)
        days = top.get('days', 0)
        heat_score = lu * 3 + cn * 5 + min(days, 10)
        return {
            'name': top.get('name', ''),
            'heat_score': heat_score,
            'detail': f"涨停{lu} 连板{cn} 持续{days}天",
        }
    return {}


def fetch_market_hot_concept():
    """Fetch market hottest concept from THS block_top (cached).
    Returns (name, change_pct, limit_up_num) or (None, None, 0) on failure.
    """
    heat_boards = _get_block_top()
    if heat_boards:
        concept_boards = [b for b in heat_boards
                          if str(b.get('code', ''))[:3] in ('885', '886')]
        if concept_boards:
            top_by_chg = max(concept_boards, key=lambda b: b.get('change', -999))
        else:
            top_by_chg = max(heat_boards, key=lambda b: b.get('change', -999))
        name = top_by_chg.get('name', '')
        chg = round(top_by_chg.get('change', 0), 2)
        lu_num = top_by_chg.get('limit_up_num', 0) or 0
        logger.info(f"[THS] 涨停维度最热题材: {name} ({chg:+.2f}%, 涨停{lu_num}只)")
        return name, chg, lu_num
    return None, None, 0


# --- Advance/Decline count (选股宝/炒股公社 API, 同花顺旗下) ---

XGB_HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
}


def fetch_advance_decline(date_str=None):
    """通过选股宝 (flash-api.xuangubao.cn, 同花顺旗下) 获取全市场涨跌家数。
    统一使用 line 接口 (分时涨跌曲线, 取最新值), 当日和历史口径一致。
    与乐咕数据吻合, 覆盖沪深京全部 A 股。

    Args:
        date_str: 可选, 历史日期 YYYYMMDD 格式。为 None 时获取当日数据。
    Returns (advance, decline, flat) or raises on failure.
    """
    url = 'https://flash-api.xuangubao.cn/api/market_indicator/line'
    params = {'fields': 'rise_count,fall_count'}
    if date_str:
        params['date'] = f'{date_str[:4]}-{date_str[4:6]}-{date_str[6:8]}'
    r = session.get(url, params=params, headers=XGB_HEADERS, timeout=TIMEOUT)
    data = r.json().get('data', [])
    if not data:
        label = f"date={date_str}" if date_str else "today"
        raise ValueError(f"选股宝 line 返回空 ({label})")

    last = data[-1]
    advance = last.get('rise_count', 0)
    decline = last.get('fall_count', 0)
    flat = 0  # line 接口不含平盘数, 对涨跌比计算无影响

    label = f"date={date_str}" if date_str else "today"
    logger.info(f"[THS/选股宝] 涨跌家数({label}): 涨={advance}, 跌={decline}")
    return advance, decline, flat
