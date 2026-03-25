#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据源: 东方财富 (eastmoney.com)
提供: K线数据、实际换手率、公告/新闻、概念板块排名、人气排名、涨跌统计、涨跌停池(备用)
"""

import json
import urllib.parse

from datasources import session, TIMEOUT, TIMEOUT_LONG, logger, retry, classify_error

EM_HEADERS = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'}

# Day-level cache for news/announcements
_news_cache = {'date': '', 'data': {}}

# Per-scan cache for hfq monthly klines (EM)
_hfq_cache_em = {}


def _to_secid(prefix, code):
    """Convert prefix+code to EM secid format. '1.' for Shanghai, '0.' for Shenzhen."""
    return f'1.{code}' if prefix == 'sh' else f'0.{code}'


def clear_hfq_cache():
    """Clear per-scan hfq cache. Call at the start of each scan."""
    _hfq_cache_em.clear()


# =====================================================================
#  K 线数据 (东方财富)
# =====================================================================

@retry(retries=2, delay=0.3)
def fetch_monthly_kline(prefix, code):
    """获取月K线 (前复权)，返回与 tencent.fetch_monthly_kline 相同结构的 dict。

    Returns:
        dict with code, prefix, all_time_high, high_date, ath_excl_current_month, etc.
        or None on failure.
    """
    secid = _to_secid(prefix, code)
    url = (f'https://push2his.eastmoney.com/api/qt/stock/kline/get'
           f'?secid={secid}&fields1=f1,f2,f3,f4,f5,f6'
           f'&fields2=f51,f52,f53,f54,f55,f56,f57'
           f'&klt=103&fqt=1&end=20991231&lmt=800')
    r = session.get(url, timeout=TIMEOUT, headers=EM_HEADERS)
    data = r.json()
    kline_strs = (data.get('data') or {}).get('klines')
    if not kline_strs or len(kline_strs) < 2:
        return None

    klines = []
    for s in kline_strs:
        parts = s.split(',')
        if len(parts) >= 5:
            klines.append(parts)

    if len(klines) < 2:
        return None

    ipo_date = klines[0][0]
    first_open = float(klines[0][1])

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
        'month_count': len(klines),
    }


@retry(retries=2, delay=0.3)
def fetch_daily_kline(prefix, code, days=60):
    """获取日K线 (前复权)，返回与 tencent.fetch_daily_kline 相同结构的列表。

    Returns:
        list of [date, open, close, high, low, volume, ...] or None
    """
    secid = _to_secid(prefix, code)
    url = (f'https://push2his.eastmoney.com/api/qt/stock/kline/get'
           f'?secid={secid}&fields1=f1,f2,f3,f4,f5,f6'
           f'&fields2=f51,f52,f53,f54,f55,f56,f57'
           f'&klt=101&fqt=1&end=20991231&lmt={days}')
    r = session.get(url, timeout=TIMEOUT, headers=EM_HEADERS)
    data = r.json()
    kline_strs = (data.get('data') or {}).get('klines')
    if not kline_strs:
        return None
    result = []
    for s in kline_strs:
        parts = s.split(',')
        if len(parts) >= 6:
            result.append(parts[:7] if len(parts) >= 7 else parts)
    return result if result else None


@retry(retries=1, delay=0.3)
def _fetch_hfq_monthly(prefix, code):
    """获取月K线 (后复权)，返回 klines 列表或 None。"""
    secid = _to_secid(prefix, code)
    url = (f'https://push2his.eastmoney.com/api/qt/stock/kline/get'
           f'?secid={secid}&fields1=f1,f2,f3,f4,f5,f6'
           f'&fields2=f51,f52,f53,f54,f55,f56,f57'
           f'&klt=103&fqt=2&end=20991231&lmt=800')
    r = session.get(url, timeout=TIMEOUT, headers=EM_HEADERS)
    data = r.json()
    kline_strs = (data.get('data') or {}).get('klines')
    if not kline_strs or len(kline_strs) < 2:
        return None
    result = []
    for s in kline_strs:
        parts = s.split(',')
        if len(parts) >= 5:
            result.append(parts)
    return result if len(result) >= 2 else None


def get_hfq_monthly(prefix, code):
    """获取月K线 (后复权)，带单轮缓存。"""
    key = f'{prefix}{code}'
    if key not in _hfq_cache_em:
        _hfq_cache_em[key] = _fetch_hfq_monthly(prefix, code)
    return _hfq_cache_em[key]


def gain_from_low_hfq(prefix, code):
    """后复权计算距历史低点涨幅。"""
    klines = get_hfq_monthly(prefix, code)
    if not klines:
        return None
    try:
        min_low = min(float(k[4]) for k in klines)
        current_close = float(klines[-1][2])
        if min_low <= 0 or current_close <= 0:
            return None
        return round((current_close - min_low) / min_low * 100, 2)
    except Exception as e:
        logger.warning(f"[EM] gain_from_low_hfq calc failed for {prefix}{code}: {e}")
        return None


def ipo_price_hfq(prefix, code):
    """后复权 IPO 价格（首根K线开盘价）。"""
    klines = get_hfq_monthly(prefix, code)
    if not klines:
        return None
    try:
        return float(klines[0][1])
    except Exception as e:
        logger.warning(f"[EM] ipo_price_hfq failed for {prefix}{code}: {e}")
        return None

# Announcement type priority for sorting
ANN_PRIORITY_KEYWORDS = [
    ('业绩', 1), ('利润', 1), ('营收', 1), ('盈利', 1), ('预增', 1), ('预盈', 1),
    ('重组', 2), ('并购', 2), ('收购', 2), ('合并', 2),
    ('回购', 3), ('增持', 3), ('减持', 3),
    ('合同', 4), ('中标', 4), ('订单', 4),
    ('分红', 5), ('派息', 5), ('送转', 5),
    ('异常波动', 6), ('风险提示', 6),
]


def _get_ann_priority(title):
    for keyword, priority in ANN_PRIORITY_KEYWORDS:
        if keyword in title:
            return priority
    return 99


# --- Free-float turnover ---

def fetch_free_float_turnover_for_stock(stock):
    """Fetch actual turnover rate for a single stock.
    Returns (code, turnover) or (code, None) on failure.
    """
    code = stock['code']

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
        r = session.get(equity_url, timeout=TIMEOUT, headers=EM_HEADERS)
        eq_data = r.json()
        if not eq_data.get('success') or not eq_data.get('result', {}).get('data'):
            return code, None
        eq_item = eq_data['result']['data'][0]
        circulating = eq_item.get('LISTED_A_SHARES') or eq_item.get('TOTAL_SHARES') or 0
    except Exception as e:
        logger.warning(f"EM equity fetch failed for {code}: {e}")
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
        r = session.get(holder_url, timeout=TIMEOUT, headers=EM_HEADERS)
        h_data = r.json()
        if h_data.get('success') and h_data.get('result', {}).get('data'):
            for holder in h_data['result']['data']:
                ratio = holder.get('FREE_HOLDNUM_RATIO', 0) or 0
                hold_num = holder.get('HOLD_NUM', 0) or 0
                if ratio > 5:
                    major_shares += hold_num
    except Exception as e:
        logger.warning(f"EM holder fetch failed for {code}: {e}")

    # 3. Calculate actual free float and turnover
    actual_free_float = circulating - major_shares
    if actual_free_float <= 0:
        actual_free_float = circulating

    existing_turnover = stock.get('turnover', 0)
    if existing_turnover > 0 and circulating > 0:
        volume_shares = existing_turnover / 100 * circulating
    else:
        return code, None

    actual_turnover = round(volume_shares / actual_free_float * 100, 2)
    return code, actual_turnover


# --- News & Announcements ---

def _fetch_em_news(code):
    """Fetch latest news for a stock from Eastmoney search API."""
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
        r = session.get(url, timeout=TIMEOUT, headers=EM_HEADERS)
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
    except Exception as e:
        logger.warning(f"EM news fetch failed for {code}: {e}")
        return []


def fetch_announcements_for_stock(stock, start_date, end_date):
    """Fetch announcements + news for a single stock.
    Returns (code, combined_list).
    """
    code = stock['code']

    # 1) Announcements
    ann_url = (
        f'https://np-anotice-stock.eastmoney.com/api/security/ann'
        f'?page_size=10&page_index=1&stock_list={code}'
        f'&ann_type=A&begin_time={start_date}&end_time={end_date}'
    )
    announcements = []
    try:
        r = session.get(ann_url, timeout=TIMEOUT, headers=EM_HEADERS)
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
                    'priority': _get_ann_priority(title),
                    'url': ann_link,
                })
        announcements.sort(key=lambda x: (x['priority'], x['date']))
    except Exception as e:
        logger.warning(f"EM announcements fetch failed for {code}: {e}")

    # 2) News
    news = _fetch_em_news(code)

    # Combine: news first (5), then top announcements (5)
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


def get_news_cache():
    """Get reference to the day-level news cache."""
    return _news_cache


# --- Popularity ---

def fetch_popularity_top100():
    """Fetch Eastmoney popularity ranking top 100.
    Returns dict {code: {em_rank, em_rank_change}}.
    """
    result = {}
    try:
        url = 'https://emappdata.eastmoney.com/stockrank/getAllCurrentList'
        payload = {
            'appId': 'appId01', 'pageNo': 1, 'pageSize': 100,
            'globalId': '786e4c21-70dc-435a-93bb-38'
        }
        r = session.post(url, json=payload, timeout=TIMEOUT)
        data = r.json().get('data', [])
        for item in data:
            sc = item.get('sc', '')
            code = sc[2:]
            result[code] = {
                'em_rank': item.get('rk', 0),
                'em_rank_change': -item.get('rc', 0),
            }
    except Exception as e:
        logger.warning(f"[EM] 人气排名获取失败: {classify_error(e)}")
    return result


@retry(retries=2, delay=0.5, default={})
def fetch_stock_rank(prefix, code):
    """Fetch Eastmoney per-stock rank.
    Returns dict with em_rank and em_rank_change.
    """
    sc = f'{"SH" if prefix == "sh" else "SZ"}{code}'
    url = 'https://emappdata.eastmoney.com/stockrank/getCurrentList'
    payload = {
        'appId': 'appId01',
        'globalId': '786e4c21-70dc-435a-93bb-38',
        'srcSecurityCode': sc
    }
    r = session.post(url, json=payload, timeout=TIMEOUT)
    data = r.json().get('data', [])
    if not data:
        return {}
    latest_rank = data[-1].get('rank', 0)
    first_rank = data[0].get('rank', 0)
    rank_change = first_rank - latest_rank
    return {'em_rank': latest_rank, 'em_rank_change': rank_change}


# --- Advance/Decline counts ---

def fetch_advance_decline():
    """Fetch advance/decline/flat counts from Eastmoney.
    Returns (advance, decline, flat) or raises on failure.
    """
    base_url = ('https://push2.eastmoney.com/api/qt/clist/get'
                '?pn=1&pz=1&po=1&np=1&fltt=2&invt=2&fid=f3'
                '&fs=m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23&fields=f3')

    r = session.get(base_url, timeout=TIMEOUT, headers=EM_HEADERS)
    total = (r.json().get('data') or {}).get('total', 0)

    r = session.get(base_url + '&filter=(f3>0)', timeout=TIMEOUT, headers=EM_HEADERS)
    advance = (r.json().get('data') or {}).get('total', 0)

    r = session.get(base_url + '&filter=(f3<0)', timeout=TIMEOUT, headers=EM_HEADERS)
    decline = (r.json().get('data') or {}).get('total', 0)

    flat = total - advance - decline
    return advance, decline, flat


# --- Limit-up/down/broken pools (fallback) ---

def fetch_limit_up_pool_fallback(today_str):
    """EM fallback for limit-up pool. Returns (count, consecutive_count)."""
    url = f'https://push2ex.eastmoney.com/getTopicZTPool?ut=7eea3edcaed734bea9c3&dpt=wz.ztzt&Sessionl=&sort=fbt:asc&date={today_str}'
    r = session.get(url, timeout=TIMEOUT, headers=EM_HEADERS)
    pool = (r.json().get('data') or {}).get('pool', [])
    consecutive = [s for s in pool if s.get('zbc', 0) >= 2]
    logger.info(f"[EM] 涨停池(备用): {len(pool)}只, 连板: {len(consecutive)}只")
    return len(pool), len(consecutive)


def fetch_limit_down_pool_fallback(today_str):
    """EM fallback for limit-down pool. Returns count."""
    url = f'https://push2ex.eastmoney.com/getTopicDTPool?ut=7eea3edcaed734bea9c3&dpt=wz.ztzt&Sessionl=&sort=fund:asc&date={today_str}'
    r = session.get(url, timeout=TIMEOUT, headers=EM_HEADERS)
    pool = (r.json().get('data') or {}).get('pool', [])
    logger.info(f"[EM] 跌停池(备用): {len(pool)}只")
    return len(pool)


def fetch_broken_pool_fallback(today_str):
    """EM fallback for broken limit-up pool. Returns count."""
    url = f'https://push2ex.eastmoney.com/getTopicZBPool?ut=7eea3edcaed734bea9c3&dpt=wz.ztzt&Sessionl=&sort=fbt:asc&date={today_str}'
    r = session.get(url, timeout=TIMEOUT, headers=EM_HEADERS)
    pool = (r.json().get('data') or {}).get('pool', [])
    logger.info(f"[EM] 炸板池(备用): {len(pool)}只")
    return len(pool)


def fetch_volume_concentration():
    """获取全A股成交额，计算前5%个股的成交额集中度。

    Returns:
        dict with top5pct_ratio, total_amount, top5pct_count, total_count
        or None on failure.
    """
    amounts = []

    # 方法1: 东方财富 push2 API
    try:
        # f6=成交额, fs=沪深A股(主板+创业板+科创板)
        url = ('https://push2.eastmoney.com/api/qt/clist/get'
               '?pn=1&pz=6000&po=1&np=1&fltt=2&invt=2&fid=f6'
               '&fs=m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23'
               '&fields=f12,f6')
        r = session.get(url, timeout=TIMEOUT, headers=EM_HEADERS)
        data = r.json().get('data') or {}
        diff = data.get('diff') or []
        if diff:
            amounts = sorted(
                [item['f6'] for item in diff
                 if isinstance(item.get('f6'), (int, float)) and item['f6'] > 0],
                reverse=True
            )
            logger.info(f"[EM] 成交额集中度: 使用东方财富数据 ({len(amounts)}只)")
    except Exception as e:
        logger.info(f"[EM] push2不可达, 尝试新浪备用: {e}")

    # 方法2: 新浪 via easyquotation (备用)
    if not amounts:
        try:
            import easyquotation
            q = easyquotation.use('sina')
            snapshot = q.market_snapshot(prefix=True)
            # 只保留沪深A股个股，过滤指数/基金/北交所
            for code, v in snapshot.items():
                if not isinstance(v.get('volume'), (int, float)) or v['volume'] <= 0:
                    continue
                c = code[2:]  # 去掉 sh/sz 前缀
                prefix = code[:2]
                if prefix == 'bj':
                    continue
                # 沪市个股: 60xxxx, 68xxxx
                if prefix == 'sh' and not (c.startswith('60') or c.startswith('68')):
                    continue
                # 深市个股: 00xxxx, 30xxxx
                if prefix == 'sz' and not (c.startswith('00') or c.startswith('30')):
                    continue
                amounts.append(v['volume'])
            amounts.sort(reverse=True)
            logger.info(f"[SINA] 成交额集中度: 使用新浪数据 ({len(amounts)}只)")
        except Exception as e2:
            logger.warning(f"[SINA] 成交额集中度获取也失败: {e2}")
            return None

    if not amounts:
        return None

    total_count = len(amounts)
    top5_count = max(1, int(total_count * 0.05))
    total_amount = sum(amounts)
    top5_amount = sum(amounts[:top5_count])
    ratio = round(top5_amount / total_amount * 100, 2) if total_amount > 0 else 0

    logger.info(f"成交额集中度: top5%({top5_count}只)占比{ratio}%, "
                f"总成交额{total_amount/1e8:.0f}亿, 共{total_count}只")
    return {
        'top5pct_ratio': ratio,
        'total_amount': round(total_amount / 1e8, 1),
        'top5pct_count': top5_count,
        'total_count': total_count,
    }


def fetch_sentiment_for_date(date_str):
    """获取指定历史日期的涨停/跌停/炸板数据 (EM源)。

    Args:
        date_str: 日期字符串，格式 YYYYMMDD
    Returns:
        dict with limit_up, limit_down, broken_limit_up, consecutive_limit_up
        or None if the date has no data (non-trading day).
    """
    url = (f'https://push2ex.eastmoney.com/getTopicZTPool'
           f'?ut=7eea3edcaed734bea9c3&dpt=wz.ztzt&Sessionl=&sort=fbt:asc&date={date_str}')
    r = session.get(url, timeout=TIMEOUT, headers=EM_HEADERS)
    resp = r.json()
    zt_pool = (resp.get('data') or {}).get('pool', [])

    limit_up = len(zt_pool)
    if limit_up == 0:
        if resp.get('data') is None:
            logger.info(f"[EM] 涨停池历史查询: date={date_str}, 接口返回空数据 (rc={resp.get('rc')})")
        return None

    consecutive_limit_up = len([s for s in zt_pool if s.get('zbc', 0) >= 2])

    limit_down = 0
    try:
        limit_down = fetch_limit_down_pool_fallback(date_str)
    except Exception:
        pass

    broken_limit_up = 0
    try:
        broken_limit_up = fetch_broken_pool_fallback(date_str)
    except Exception:
        pass

    return {
        'limit_up': limit_up,
        'limit_down': limit_down,
        'broken_limit_up': broken_limit_up,
        'consecutive_limit_up': consecutive_limit_up,
    }
