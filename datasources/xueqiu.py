#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据源: 雪球 (xueqiu.com)
提供: 个股热度数据 (关注数、讨论数、本周新增关注、排名变化)
"""

import json
import os
from concurrent.futures import ThreadPoolExecutor

from datasources import bounded_pool
from datasources import session, TIMEOUT_LONG, logger, classify_error, retry

# --- Headers ---
XQ_HEADERS = {
    'Accept': '*/*',
    'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
    'Host': 'xueqiu.com',
    'Referer': 'https://xueqiu.com/hq',
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                  '(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'X-Requested-With': 'XMLHttpRequest',
}

SCREENER_URL = 'https://xueqiu.com/service/v5/stock/screener/screen'
PAGE_SIZE = 200
XQ_FETCH_TIMEOUT = 30  # 雪球全量翻页(30页×3字段)实测需12-15s, 留足余量

# 排名缓存文件 (用于计算排名变化)
_CACHE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_RANK_CACHE_FILE = os.path.join(_CACHE_DIR, '.xq_rank_cache.json')


def _load_prev_ranks():
    """加载上次运行的雪球排名缓存。"""
    try:
        if os.path.exists(_RANK_CACHE_FILE):
            with open(_RANK_CACHE_FILE, 'r') as f:
                return json.load(f)
    except Exception as e:
        logger.warning(f"[XQ] Failed to load rank cache: {e}")
    return {}


def _save_ranks(rank_map):
    """保存当前排名到缓存文件 (供下次计算变化)。"""
    try:
        with open(_RANK_CACHE_FILE, 'w') as f:
            json.dump(rank_map, f, separators=(',', ':'))
    except Exception as e:
        logger.warning(f"[XQ] Failed to save rank cache: {e}")


@retry(retries=2, delay=1, backoff=2, default={})
def _fetch_field(order_by, field_name, max_pages=30):
    """获取雪球 screener 排行某个字段的值，返回 {code: value} 字典。"""
    result = {}
    for page in range(1, max_pages + 1):
        params = {
            'category': 'CN',
            'size': str(PAGE_SIZE),
            'order': 'desc',
            'order_by': order_by,
            'only_count': '0',
            'page': str(page),
        }
        try:
            r = session.get(SCREENER_URL, params=params,
                            headers=XQ_HEADERS, timeout=TIMEOUT_LONG)
            data = r.json()
            items = (data.get('data') or {}).get('list') or []
            if not items:
                break
            for it in items:
                symbol = it.get('symbol', '')
                code = symbol[2:] if len(symbol) > 2 else symbol
                if code:
                    result[code] = {
                        field_name: it.get(order_by) or 0,
                        'xq_name': it.get('name', ''),
                    }
            total = (data.get('data') or {}).get('count', 0)
            if len(result) >= total:
                break
        except Exception as e:
            if page == 1:
                # 第一页就失败 → 接口不可用, 抛出让 @retry 重试
                raise
            logger.warning(f"[XQ] screener {order_by} page {page} 失败: {classify_error(e)}, 已获取{len(result)}条")
            break
    return result


def fetch_popularity_for_stocks(codes):
    """为指定股票列表获取雪球热度数据 (关注数、讨论数、本周新增关注、排名变化)。
    三个维度并行请求后合并，排名变化通过本地缓存对比上次运行结果。

    Args:
        codes: 股票代码列表 ['600519', '000001', ...]
    Returns:
        dict {code: {xq_rank, xq_rank_change, xq_follow, xq_tweet, xq_follow7d}}
    """
    # 加载上次排名
    prev_ranks = _load_prev_ranks()

    # 三个维度并行拉取
    with bounded_pool(3) as pool:
        f_follow = pool.submit(_fetch_field, 'follow', 'xq_follow')
        f_tweet = pool.submit(_fetch_field, 'tweet', 'xq_tweet')
        f_follow7d = pool.submit(_fetch_field, 'follow7d', 'xq_follow7d')

        try:
            follow_data = f_follow.result(timeout=XQ_FETCH_TIMEOUT)
        except Exception as e:
            logger.warning(f"[XQ] 关注数获取失败: {classify_error(e)}")
            follow_data = {}
        try:
            tweet_data = f_tweet.result(timeout=XQ_FETCH_TIMEOUT)
        except Exception as e:
            logger.warning(f"[XQ] 讨论数获取失败: {classify_error(e)}")
            tweet_data = {}
        try:
            follow7d_data = f_follow7d.result(timeout=XQ_FETCH_TIMEOUT)
        except Exception as e:
            logger.warning(f"[XQ] 周新增关注获取失败: {classify_error(e)}")
            follow7d_data = {}

    # 按关注数降序排列，生成排名
    follow_sorted = sorted(follow_data.items(),
                           key=lambda x: x[1].get('xq_follow', 0), reverse=True)
    rank_map = {}
    for rank, (code, _) in enumerate(follow_sorted, 1):
        rank_map[code] = rank

    # 保存当前排名供下次使用
    _save_ranks(rank_map)

    # 合并各维度数据，只保留目标股票
    matched = {}
    has_prev = len(prev_ranks) > 0
    for code in codes:
        if code not in follow_data:
            continue
        cur_rank = rank_map.get(code, 0)
        prev_rank = prev_ranks.get(code, 0)
        # rank_change: 正数=上升, 负数=下降 (和 EM/THS 一致: prev - cur)
        rank_change = (prev_rank - cur_rank) if (has_prev and prev_rank > 0 and cur_rank > 0) else 0

        info = {
            'xq_rank': cur_rank,
            'xq_rank_change': rank_change,
            'xq_follow': follow_data.get(code, {}).get('xq_follow', 0),
            'xq_tweet': tweet_data.get(code, {}).get('xq_tweet', 0),
            'xq_follow7d': follow7d_data.get(code, {}).get('xq_follow7d', 0),
            'xq_name': follow_data.get(code, {}).get('xq_name', ''),
        }
        matched[code] = info

    rank_changed = sum(1 for v in matched.values() if v['xq_rank_change'] != 0)
    logger.info(f"[XQ] 热度匹配: {len(matched)}/{len(codes)} 只新高股 "
                f"(follow={len(follow_data)}, tweet={len(tweet_data)}, "
                f"follow7d={len(follow7d_data)}, 排名变化={rank_changed}只"
                f"{'' if has_prev else ' [首次运行无历史]'})")
    return matched
