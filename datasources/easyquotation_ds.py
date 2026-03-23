#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据源: easyquotation (腾讯行情后端)
提供: 全部A股代码、实时行情
"""

from requests.adapters import HTTPAdapter
from easyquotation import helpers

import logging
_logger = logging.getLogger('datasources.easyquotation')

from datasources import POOL_SIZE

# Module-level cache for stock code updates
_last_code_update_date = None


def get_all_codes():
    """Get all A-share codes, categorized by board.
    Uses broad prefix matching to be future-proof for new code ranges.
    """
    global _last_code_update_date
    from datetime import date
    today = date.today()
    if _last_code_update_date != today:
        helpers.update_stock_codes()
        _last_code_update_date = today
    else:
        _logger.debug("股票代码今日已更新, 跳过")
    codes = helpers.get_stock_codes()
    result = []
    for c in codes:
        if not c.isdigit() or len(c) != 6:
            continue  # Skip index codes (sh000xxx, zzxxxx, etc.)
        if c.startswith('6'):
            # 上交所: 68xxxx=科创板, 其余=主板
            board = '科创板' if c.startswith('68') else '主板'
            result.append(('sh', c, board))
        elif c.startswith(('0', '1')):
            # 深交所主板: 000/001/002/003... 及未来可能的1开头
            result.append(('sz', c, '主板'))
        elif c.startswith('3'):
            # 深交所创业板: 300/301/302...
            result.append(('sz', c, '创业板'))
        elif c.startswith(('4', '8', '9')):
            # 北交所: 腾讯接口不支持大部分北交所股票的K线数据，跳过
            continue
        else:
            _logger.warning(f"未识别的股票代码: {c}")
    return result


def get_realtime_data(stock_list):
    """Get real-time quotes for all stocks"""
    import easyquotation
    q = easyquotation.use('tencent')
    # Enlarge easyquotation's connection pool to avoid "Connection pool is full" warnings
    _eq_adapter = HTTPAdapter(pool_connections=POOL_SIZE, pool_maxsize=POOL_SIZE)
    q._session.mount("https://", _eq_adapter)
    q._session.mount("http://", _eq_adapter)

    codes = [c for _, c, _ in stock_list]
    _logger.info(f"获取实时行情: {len(codes)}只")
    data = q.real(codes)
    _logger.info(f"实时行情获取完成: {len(data)}只")
    return data
