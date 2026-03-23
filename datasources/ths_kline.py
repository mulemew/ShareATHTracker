#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据源: 同花顺 K线 (d.10jqka.com.cn)
提供: 月K线(前复权/后复权)、日K线(前复权)
底层接口: https://d.10jqka.com.cn/v6/line/{market}_{code}/{klt_code}/all.js

K线类型编码:
  01=前复权日K, 02=后复权日K
  11=前复权周K, 12=后复权周K
  21=前复权月K, 22=后复权月K

市场前缀:
  hs_ = 沪深 (sh/sz)
  sb_ = 北交所 (bj)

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

from datasources import session, TIMEOUT, logger, retry

THS_KLINE_HEADERS = {
    'User-Agent': ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                   '(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'),
    'Referer': 'https://stockpage.10jqka.com.cn/',
}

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
    r = session.get(url, timeout=TIMEOUT, headers=THS_KLINE_HEADERS)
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


# =====================================================================
#  公开接口 — 与 eastmoney / tencent 签名对齐
# =====================================================================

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
        logger.warning(f"[THS_KLINE] gain_from_low_hfq failed for {prefix}{code}: {e}")
        return None


def ipo_price_hfq(prefix, code):
    """后复权 IPO 价格（首根K线开盘价）。"""
    klines = get_hfq_monthly(prefix, code)
    if not klines:
        return None
    try:
        return klines[0][1]
    except Exception as e:
        logger.warning(f"[THS_KLINE] ipo_price_hfq failed for {prefix}{code}: {e}")
        return None
