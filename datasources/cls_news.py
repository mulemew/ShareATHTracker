#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据源: 市场舆情 (多源聚合)
  - 财联社 (cls.cn)         — A股为主, 有关联股票/话题/重要等级, ~20条
  - 富途牛牛 (futunn.com)    — 全球市场, 有关联股票/涨跌幅, ~50条
  - 东财全球快讯 (eastmoney)  — 7x24全球财经, 有关联股票, ~200条
  - 东财财经早餐 (eastmoney)  — 每日精选摘要, ~400条
  - 同花顺 (10jqka.com.cn)   — 全球财经直播, 有标签, ~20条
  - 新浪 (sina.com.cn)       — 7x24快讯, 纯文本, ~20条
  - 财新 (caixin.com)        — 财新数据通, 深度财经分析, ~100条
底层接口:
  - https://www.cls.cn/nodeapi/telegraphList
  - https://news.futunn.com/news-site-api/main/get-flash-list
  - https://np-weblist.eastmoney.com/comm/web/getFastNewsList
  - https://np-listapi.eastmoney.com/comm/web/getNewsByColumns
  - https://news.10jqka.com.cn/tapp/news/push/stock
  - https://zhibo.sina.com.cn/api/zhibo/feed
  - https://cxdata.caixin.com/api/dataplus/sjtPc/news
"""

import re
from datetime import datetime, timezone, timedelta

from datasources import session, TIMEOUT, logger

_UA = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
       '(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36')

# 北京时区
_TZ_CN = timezone(timedelta(hours=8))

# =====================================================================
#  URL & Headers
# =====================================================================

# 财联社
CLS_HEADERS = {
    'Accept': 'application/json',
    'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
    'Referer': 'https://www.cls.cn/telegraph',
    'User-Agent': _UA,
}
CLS_URL = 'https://www.cls.cn/nodeapi/telegraphList'

# 富途牛牛
FUTU_HEADERS = {'Accept': 'application/json', 'User-Agent': _UA}
FUTU_URL = 'https://news.futunn.com/news-site-api/main/get-flash-list'

# 东财全球快讯
EM_GLOBAL_URL = 'https://np-weblist.eastmoney.com/comm/web/getFastNewsList'
EM_GLOBAL_PARAMS = {
    'client': 'web', 'biz': 'web_724', 'fastColumn': '102',
    'sortEnd': '', 'pageSize': '200', 'req_trace': '1710315450384',
}

# 东财财经早餐
EM_CJZC_URL = 'https://np-listapi.eastmoney.com/comm/web/getNewsByColumns'
EM_CJZC_PARAMS = {
    'client': 'web', 'biz': 'web_news_col', 'column': '1207',
    'order': '1', 'needInteractData': '0', 'page_index': '1',
    'page_size': '200', 'req_trace': '1710314682980',
    'fields': 'code,showTime,title,mediaName,summary,image,url,uniqueUrl,Np_dst',
}

# 同花顺
THS_HEADERS = {'User-Agent': _UA}
THS_URL = 'https://news.10jqka.com.cn/tapp/news/push/stock'

# 新浪
SINA_URL = 'https://zhibo.sina.com.cn/api/zhibo/feed'
SINA_PARAMS = {
    'page': '1', 'page_size': '20', 'zhibo_id': '152',
    'tag_id': '0', 'dire': 'f', 'dpc': '1', 'pagesize': '20', 'type': '1',
}

# 财新数据通
CX_HEADERS = {
    'User-Agent': _UA,
    'Referer': 'https://cxdata.caixin.com/index/newsTab?tab=latest',
}
CX_URL = 'https://cxdata.caixin.com/api/dataplus/sjtPc/news'
CX_PARAMS = {'pageNum': '1', 'pageSize': '100', 'showLabels': 'true'}


# =====================================================================
#  共用工具
# =====================================================================

def _parse_change_ratio(s):
    """解析 '-5.38%' 格式的涨跌幅为 float, 失败返回 None。"""
    if not s:
        return None
    try:
        return float(s.replace('%', ''))
    except (ValueError, TypeError):
        return None


def _filter_level(items, level):
    """按重要等级过滤快讯列表。"""
    if level is None:
        return items
    if level == 'important':
        return [n for n in items if n['level'] in ('A', 'B')]
    if level in ('A', 'B', 'C'):
        return [n for n in items if n['level'] == level]
    return items


def _ts_to_str(ts, fmt='%Y-%m-%d %H:%M:%S'):
    """Unix 时间戳 → 北京时间字符串。"""
    if not ts:
        return ''
    try:
        return datetime.fromtimestamp(int(ts), tz=_TZ_CN).strftime(fmt)
    except (ValueError, TypeError, OSError):
        return ''


def _ts_to_date(ts):
    return _ts_to_str(ts, '%Y-%m-%d')


# =====================================================================
#  解析器 — 每个源一个, 输出统一结构
# =====================================================================

def _parse_cls_item(raw):
    """财联社电报 → 统一结构。"""
    ctime = raw.get('ctime', 0)
    stocks = []
    for s in (raw.get('stock_list') or []):
        stock_id = s.get('StockID', '')
        prefix = stock_id[:2] if len(stock_id) > 2 else ''
        code = stock_id[2:] if len(stock_id) > 2 else stock_id
        stocks.append({
            'code': code, 'name': s.get('name', ''),
            'prefix': prefix, 'change_pct': s.get('RiseRange'),
        })
    subjects = [{'id': sub.get('subject_id', 0), 'name': sub.get('subject_name', '')}
                for sub in (raw.get('subjects') or [])]
    return {
        'id': raw.get('id', 0),
        'title': raw.get('title', ''),
        'content': raw.get('content', ''),
        'level': raw.get('level', 'C'),
        'time': _ts_to_str(ctime),
        'date': _ts_to_date(ctime),
        'reading_num': raw.get('reading_num', 0),
        'comment_num': raw.get('comment_num', 0),
        'stocks': stocks,
        'subjects': subjects,
        'url': raw.get('shareurl', ''),
        'source': 'cls',
    }


def _parse_futu_item(raw):
    """富途牛牛快讯 → 统一结构。"""
    ctime = raw.get('time', 0)
    futu_level = raw.get('level', 0)
    level = 'A' if futu_level >= 2 else ('B' if futu_level >= 1 else 'C')
    stocks = []
    for s in (raw.get('quote') or []):
        raw_code = s.get('code', '')
        market = (s.get('stockMarket') or '').lower()
        parts = raw_code.split('.')
        code = parts[0].lstrip('0') if market == 'hk' else parts[0]
        prefix = market if market in ('sh', 'sz', 'hk') else ''
        stocks.append({
            'code': code, 'name': s.get('name', ''),
            'prefix': prefix, 'change_pct': _parse_change_ratio(s.get('changeRatio')),
        })
    return {
        'id': raw.get('id', 0),
        'title': raw.get('title', ''),
        'content': raw.get('content', ''),
        'level': level,
        'time': _ts_to_str(ctime),
        'date': _ts_to_date(ctime),
        'reading_num': 0, 'comment_num': 0,
        'stocks': stocks, 'subjects': [],
        'url': raw.get('detailUrl', ''),
        'source': 'futu',
    }


def _parse_em_global_item(raw):
    """东财全球快讯 → 统一结构。"""
    # titleColor: 0=普通, 1=红色(重要), 2=蓝色(重大)
    tc = raw.get('titleColor', 0)
    level = 'A' if tc >= 2 else ('B' if tc >= 1 else 'C')
    code = raw.get('code', '')
    url = f'https://finance.eastmoney.com/a/{code}.html' if code else ''
    # stockList: ["90.BK1155", "116.01810", "1.601899"] — 市场码.股票代码
    # 市场码: 0=深圳, 1=上海, 116=港股, 105=美股, 90=板块
    stocks = []
    for s in (raw.get('stockList') or []):
        if not isinstance(s, str) or '.' not in s:
            continue
        mkt, sc = s.split('.', 1)
        if mkt == '1':
            stocks.append({'code': sc, 'name': '', 'prefix': 'sh', 'change_pct': None})
        elif mkt == '0':
            stocks.append({'code': sc, 'name': '', 'prefix': 'sz', 'change_pct': None})
    return {
        'id': code,
        'title': raw.get('title', ''),
        'content': raw.get('summary', ''),
        'level': level,
        'time': raw.get('showTime', ''),
        'date': raw.get('showTime', '')[:10] if raw.get('showTime') else '',
        'reading_num': 0,
        'comment_num': raw.get('pinglun_Num', 0),
        'stocks': stocks, 'subjects': [],
        'url': url,
        'source': 'em',
    }


def _parse_em_cjzc_item(raw):
    """东财财经早餐 → 统一结构。"""
    code = raw.get('code', '')
    return {
        'id': code,
        'title': raw.get('title', ''),
        'content': raw.get('summary', ''),
        'level': 'C',  # 财经早餐为每日精选汇编, 非实时快讯, 统一 C 级
        'time': raw.get('showTime', ''),
        'date': raw.get('showTime', '')[:10] if raw.get('showTime') else '',
        'reading_num': 0, 'comment_num': 0,
        'stocks': [], 'subjects': [],
        'url': raw.get('uniqueUrl', ''),
        'source': 'em_cjzc',
    }


def _parse_ths_item(raw):
    """同花顺全球快讯 → 统一结构。"""
    rtime = raw.get('rtime', 0)
    # color: "1"=红色(重要), "0"=普通; import 字段也指示重要性
    color = str(raw.get('color', '0'))
    imp = str(raw.get('import', '0'))
    level = 'B' if color == '1' or imp == '1' else 'C'
    # stock 字段: 可能含关联股票代码 (格式不定, 常为空)
    tags = [t.get('name', '') for t in (raw.get('tags') or [])]
    subjects = [{'id': t.get('id', 0), 'name': t.get('name', '')}
                for t in (raw.get('tags') or []) if t.get('name')]
    return {
        'id': raw.get('id', 0),
        'title': raw.get('title', ''),
        'content': raw.get('digest', ''),
        'level': level,
        'time': _ts_to_str(rtime),
        'date': _ts_to_date(rtime),
        'reading_num': 0, 'comment_num': 0,
        'stocks': [], 'subjects': subjects,
        'url': raw.get('url', ''),
        'source': 'ths',
    }


def _parse_sina_item(raw):
    """新浪7x24快讯 → 统一结构。"""
    # rich_text 含 HTML 标签, 清理
    text = re.sub(r'<[^>]+>', '', raw.get('rich_text', ''))
    is_focus = raw.get('is_focus', 0)
    level = 'B' if is_focus else 'C'
    # 尝试从 tag 提取信息
    tags = raw.get('tag') or []
    subjects = [{'id': 0, 'name': t.get('name', '')}
                for t in tags if isinstance(t, dict) and t.get('name')]
    return {
        'id': raw.get('id', 0),
        'title': '',  # 新浪无标题
        'content': text,
        'level': level,
        'time': raw.get('create_time', ''),
        'date': raw.get('create_time', '')[:10] if raw.get('create_time') else '',
        'reading_num': 0, 'comment_num': 0,
        'stocks': [], 'subjects': subjects,
        'url': raw.get('docurl', ''),
        'source': 'sina',
    }


def _parse_caixin_item(raw):
    """财新数据通 → 统一结构。"""
    ctime = raw.get('time', 0)
    # top=true 的条目为置顶重点, tag 含分类 (公司速递/市场动态/市场洞察)
    is_top = raw.get('top', False)
    level = 'B' if is_top else 'C'
    tag = raw.get('tag', '')
    subjects = [{'id': 0, 'name': tag}] if tag else []
    return {
        'id': ctime,  # 财新无独立 id, 用时间戳作唯一键
        'title': raw.get('title', ''),
        'content': raw.get('summary', ''),
        'level': level,
        'time': _ts_to_str(ctime),
        'date': _ts_to_date(ctime),
        'reading_num': 0, 'comment_num': 0,
        'stocks': [], 'subjects': subjects,
        'url': raw.get('url', ''),
        'source': 'caixin',
    }


# =====================================================================
#  数据获取 — 每个源独立函数
# =====================================================================

def fetch_telegraph(level=None):
    """获取财联社最新电报。"""
    try:
        r = session.get(CLS_URL, headers=CLS_HEADERS, timeout=TIMEOUT)
        items = (r.json().get('data') or {}).get('roll_data') or []
    except Exception as e:
        logger.warning(f"[CLS] 电报获取失败: {e}")
        return []
    result = _filter_level([_parse_cls_item(it) for it in items], level)
    logger.info(f"[CLS] 获取电报 {len(result)} 条")
    return result


def fetch_futu_flash(level=None):
    """获取富途牛牛最新快讯。"""
    try:
        r = session.get(FUTU_URL, params={'pageSize': '50'},
                        headers=FUTU_HEADERS, timeout=TIMEOUT)
        items = (r.json().get('data') or {}).get('data', {}).get('news') or []
    except Exception as e:
        logger.warning(f"[FUTU] 快讯获取失败: {e}")
        return []
    result = _filter_level([_parse_futu_item(it) for it in items], level)
    logger.info(f"[FUTU] 获取快讯 {len(result)} 条")
    return result


def fetch_em_global(level=None):
    """获取东财7x24全球快讯 (~200条)。"""
    try:
        r = session.get(EM_GLOBAL_URL, params=EM_GLOBAL_PARAMS, timeout=TIMEOUT)
        items = (r.json().get('data') or {}).get('fastNewsList') or []
    except Exception as e:
        logger.warning(f"[EM] 全球快讯获取失败: {e}")
        return []
    result = _filter_level([_parse_em_global_item(it) for it in items], level)
    logger.info(f"[EM] 全球快讯 {len(result)} 条")
    return result


def fetch_em_cjzc(level=None):
    """获取东财财经早餐 (~200条/页)。"""
    try:
        r = session.get(EM_CJZC_URL, params=EM_CJZC_PARAMS, timeout=TIMEOUT)
        items = (r.json().get('data') or {}).get('list') or []
    except Exception as e:
        logger.warning(f"[EM] 财经早餐获取失败: {e}")
        return []
    result = _filter_level([_parse_em_cjzc_item(it) for it in items], level)
    logger.info(f"[EM] 财经早餐 {len(result)} 条")
    return result


def fetch_ths_global(level=None):
    """获取同花顺全球财经直播 (~20条)。"""
    try:
        r = session.get(THS_URL, params={'page': '1', 'tag': '', 'track': 'website'},
                        headers=THS_HEADERS, timeout=TIMEOUT)
        items = (r.json().get('data') or {}).get('list') or []
    except Exception as e:
        logger.warning(f"[THS] 全球快讯获取失败: {e}")
        return []
    result = _filter_level([_parse_ths_item(it) for it in items], level)
    logger.info(f"[THS] 全球快讯 {len(result)} 条")
    return result


def fetch_sina_7x24(level=None):
    """获取新浪7x24快讯 (~20条)。"""
    try:
        r = session.get(SINA_URL, params=SINA_PARAMS, timeout=TIMEOUT)
        items = (r.json().get('result') or {}).get('data', {}).get('feed', {}).get('list') or []
    except Exception as e:
        logger.warning(f"[SINA] 7x24快讯获取失败: {e}")
        return []
    result = _filter_level([_parse_sina_item(it) for it in items], level)
    logger.info(f"[SINA] 7x24快讯 {len(result)} 条")
    return result


def fetch_caixin(level=None):
    """获取财新数据通快讯 (~100条)。"""
    try:
        r = session.get(CX_URL, params=CX_PARAMS, headers=CX_HEADERS, timeout=TIMEOUT)
        items = (r.json().get('data') or {}).get('data') or []
    except Exception as e:
        logger.warning(f"[CX] 财新快讯获取失败: {e}")
        return []
    result = _filter_level([_parse_caixin_item(it) for it in items], level)
    logger.info(f"[CX] 财新快讯 {len(result)} 条")
    return result


# =====================================================================
#  聚合层
# =====================================================================

def _merge_and_sort(*news_lists):
    """合并多个快讯列表, 按时间倒序排列, 按 (source, id) 去重。"""
    seen = set()
    merged = []
    for news_list in news_lists:
        for item in news_list:
            key = (item.get('source', ''), str(item.get('id', 0)))
            if key not in seen:
                seen.add(key)
                merged.append(item)
    merged.sort(key=lambda x: x.get('time', ''), reverse=True)
    return merged


def fetch_all_news(level=None):
    """聚合七源快讯, 去重后按时间倒序返回。

    Args:
        level: 过滤重要等级。None=全部, 'important'=仅A+B级, 'A'/'B'/'C'=指定等级
    Returns:
        list[dict] — 统一结构的快讯列表
    """
    cls = fetch_telegraph(level=level)
    futu = fetch_futu_flash(level=level)
    em = fetch_em_global(level=level)
    em_cjzc = fetch_em_cjzc(level=level)
    ths = fetch_ths_global(level=level)
    sina = fetch_sina_7x24(level=level)
    cx = fetch_caixin(level=level)
    merged = _merge_and_sort(cls, futu, em, em_cjzc, ths, sina, cx)
    counts = (f"财联社{len(cls)} + 富途{len(futu)} + 东财快讯{len(em)} "
              f"+ 东财早餐{len(em_cjzc)} + 同花顺{len(ths)} + 新浪{len(sina)} "
              f"+ 财新{len(cx)}")
    logger.info(f"[舆情] 聚合: {counts} → 合并{len(merged)}条")
    return merged


def fetch_stock_related_news(codes):
    """从最新快讯中提取与指定股票相关的舆情 (全源)。

    Args:
        codes: 股票代码集合/列表 ['600519', '002865', ...]
    Returns:
        dict {code: [news_item, ...]} — 每只股票关联的快讯列表
    """
    code_set = set(codes)
    all_news = fetch_all_news()

    result = {}
    for item in all_news:
        for stock in item.get('stocks', []):
            code = stock.get('code', '')
            if code in code_set:
                if code not in result:
                    result[code] = []
                result[code].append({
                    'title': item['title'],
                    'content': item['content'],
                    'level': item['level'],
                    'time': item['time'],
                    'url': item['url'],
                    'source': item.get('source', ''),
                })

    matched_codes = len(result)
    total_items = sum(len(v) for v in result.values())
    logger.info(f"[舆情] 股票匹配: {matched_codes}只, {total_items}条相关快讯")
    return result


def fetch_market_briefing():
    """获取当前市场舆情摘要 (七源聚合)。

    Returns:
        dict {
            'total': 总条数,
            'important': 重要条数 (A+B级),
            'latest': 最新一条的 dict,
            'important_items': 重要快讯列表,
            'hot_stocks': 被多条快讯提及的股票 [{code, name, mention_count}],
        }
    """
    all_news = fetch_all_news()
    if not all_news:
        return {'total': 0, 'important': 0, 'latest': None,
                'important_items': [], 'hot_stocks': []}

    important = [n for n in all_news if n['level'] in ('A', 'B')]

    stock_mentions = {}
    for item in all_news:
        for stock in item.get('stocks', []):
            code = stock.get('code', '')
            if code:
                if code not in stock_mentions:
                    stock_mentions[code] = {'code': code, 'name': stock.get('name', ''), 'count': 0}
                stock_mentions[code]['count'] += 1

    hot_stocks = sorted(stock_mentions.values(), key=lambda x: x['count'], reverse=True)

    return {
        'total': len(all_news),
        'important': len(important),
        'latest': all_news[0] if all_news else None,
        'important_items': important,
        'hot_stocks': hot_stocks[:10],
    }
