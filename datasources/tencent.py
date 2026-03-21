#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据源: 腾讯 (web.ifzq.gtimg.cn)
提供: 月K线、日K线、后复权K线
"""

import json
import time

from datasources import session, TIMEOUT, logger

# Per-scan cache for hfq monthly klines
_hfq_cache = {}


def clear_hfq_cache():
    """Clear per-scan hfq cache. Call at the start of each scan."""
    _hfq_cache.clear()


def fetch_monthly_kline(prefix, code, retries=2):
    """Fetch monthly kline for a stock (qfq).
    Returns dict with both full ATH and ATH excluding current month.
    """
    symbol = f'{prefix}{code}'
    url = f'https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={symbol},month,,,800,qfq'
    for attempt in range(retries):
        try:
            r = session.get(url, timeout=TIMEOUT)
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


def fetch_daily_kline(prefix, code, days=60, retries=2):
    """Fetch daily kline (qfq), return list of [date, open, close, high, low, volume, ...]"""
    symbol = f'{prefix}{code}'
    url = f'https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={symbol},day,,,{days},qfq'
    for attempt in range(retries):
        try:
            r = session.get(url, timeout=TIMEOUT)
            data = json.loads(r.text)
            stock_data = (data.get('data') or {}).get(symbol, {})
            klines = stock_data.get('qfqday') or stock_data.get('day')
            return klines
        except Exception as e:
            if attempt < retries - 1:
                time.sleep(0.3)
            else:
                logger.warning(f"Daily kline failed for {symbol}: {e}")
    return None


def _fetch_hfq_monthly(prefix, code):
    """Fetch hfq (backward-adjusted) monthly kline. Returns klines list or None."""
    symbol = f'{prefix}{code}'
    url = f'https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={symbol},month,,,800,hfq'
    try:
        r = session.get(url, timeout=TIMEOUT)
        data = json.loads(r.text)
        stock_data = (data.get('data') or {}).get(symbol, {})
        klines = stock_data.get('hfqmonth') or stock_data.get('month')
        if not klines or len(klines) < 2:
            return None
        return klines
    except Exception as e:
        print(f"  hfq fetch failed for {symbol}: {e}")
        return None


def _get_hfq_monthly(prefix, code):
    """Get hfq monthly klines with per-scan caching."""
    key = f'{prefix}{code}'
    if key not in _hfq_cache:
        _hfq_cache[key] = _fetch_hfq_monthly(prefix, code)
    return _hfq_cache[key]


def gain_from_low_hfq(prefix, code):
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
    except Exception as e:
        logger.warning(f"gain_from_low_hfq calc failed for {prefix}{code}: {e}")
        return None


def ipo_price_hfq(prefix, code):
    """Get IPO price (first bar open) from hfq data. Returns float or None."""
    klines = _get_hfq_monthly(prefix, code)
    if not klines:
        return None
    try:
        return float(klines[0][1])
    except Exception as e:
        logger.warning(f"ipo_price_hfq failed for {prefix}{code}: {e}")
        return None
