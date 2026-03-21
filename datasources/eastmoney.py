#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据源: 东方财富 (eastmoney.com)
提供: 实际换手率、公告/新闻、概念板块排名、人气排名、涨跌统计、涨跌停池(备用)
"""

import json
import urllib.parse

from datasources import session, TIMEOUT, TIMEOUT_LONG, logger

EM_HEADERS = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'}

# Day-level cache for news/announcements
_news_cache = {'date': '', 'data': {}}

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


# --- Concept board rankings ---

def fetch_concept_board_rankings():
    """Fetch today's concept board rankings from Eastmoney H5 data API.
    Returns (by_name, by_code).
    """
    all_items = []
    page_size = 100
    max_pages = 6

    for pn in range(1, max_pages + 1):
        url = (f'https://emdatah5.eastmoney.com/dc/ZJLX/getZDYLBData'
               f'?fields=f2,f3,f12,f14&pn={pn}&pz={page_size}'
               f'&fid=f3&po=1&fs=m:90+t:3')
        try:
            r = session.get(url, timeout=TIMEOUT_LONG)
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

    all_items.sort(key=lambda x: x.get('f3', 0) or 0, reverse=True)
    by_name = {}
    by_code = {}
    for rank, it in enumerate(all_items, 1):
        name = it.get('f14', '')
        code = it.get('f12', '')
        pct = float(it.get('f3', 0) or 0)
        if name:
            by_name[name] = {'rank': rank, 'change_pct': pct, 'code': code}
        if code:
            by_code[code] = {'rank': rank, 'change_pct': pct, 'name': name}

    print(f"  Loaded {len(by_name)} concept board rankings "
          f"(top: {all_items[0].get('f14','')} {by_name.get(all_items[0].get('f14',''),{}).get('change_pct','?')}%, "
          f"bottom: {all_items[-1].get('f14','')} {by_name.get(all_items[-1].get('f14',''),{}).get('change_pct','?')}%)")
    return by_name, by_code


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
        print(f"  Eastmoney popularity fetch failed: {e}")
    return result


def fetch_stock_rank(prefix, code):
    """Fetch Eastmoney per-stock rank.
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
        r = session.post(url, json=payload, timeout=TIMEOUT)
        data = r.json().get('data', [])
        if not data:
            return {}
        latest_rank = data[-1].get('rank', 0)
        first_rank = data[0].get('rank', 0)
        rank_change = first_rank - latest_rank
        return {'em_rank': latest_rank, 'em_rank_change': rank_change}
    except Exception as e:
        logger.warning(f"EM stock rank failed for {code}: {e}")
        return {}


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
    print(f"  [EM fallback] 涨停池: {len(pool)}只, 连板: {len(consecutive)}只")
    return len(pool), len(consecutive)


def fetch_limit_down_pool_fallback(today_str):
    """EM fallback for limit-down pool. Returns count."""
    url = f'https://push2ex.eastmoney.com/getTopicDTPool?ut=7eea3edcaed734bea9c3&dpt=wz.ztzt&Sessionl=&sort=fund:asc&date={today_str}'
    r = session.get(url, timeout=TIMEOUT, headers=EM_HEADERS)
    pool = (r.json().get('data') or {}).get('pool', [])
    print(f"  [EM fallback] 跌停池: {len(pool)}只")
    return len(pool)


def fetch_broken_pool_fallback(today_str):
    """EM fallback for broken limit-up pool. Returns count."""
    url = f'https://push2ex.eastmoney.com/getTopicZBPool?ut=7eea3edcaed734bea9c3&dpt=wz.ztzt&Sessionl=&sort=fbt:asc&date={today_str}'
    r = session.get(url, timeout=TIMEOUT, headers=EM_HEADERS)
    pool = (r.json().get('data') or {}).get('pool', [])
    print(f"  [EM fallback] 炸板池: {len(pool)}只")
    return len(pool)
