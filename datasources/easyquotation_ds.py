#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据源: easyquotation (腾讯行情后端)
提供: 全部A股代码、实时行情

⚠ easyquotation 库内部所有 HTTP 请求都不传 timeout:
    helpers.update_stock_codes()  -> requests.get(...)          无超时
    basequotation.get_stocks_by_range() -> self._session.get(...) 无超时
无超时的 requests 会永久阻塞 (TCP 静默丢包时可挂数小时)，一旦发生，
整轮扫描永不返回，APScheduler 的 max_instances=1 会把之后每次触发都跳过，
报告再也不更新。本模块负责把超时强制注入这两条路径。
"""

import json
import os
import tempfile
import threading
import time

from requests.adapters import HTTPAdapter
from easyquotation import helpers

import logging
_logger = logging.getLogger('datasources.easyquotation')

from datasources import (POOL_SIZE, TIMEOUT, TIMEOUT_LONG, session, classify_error,
                         retry, RealtimeUnavailable)

_codes_lock = threading.Lock()

# easyquotation 官方代码表地址 (与 helpers.update_stock_codes 一致)
_STOCK_CODES_URL = "https://shidenggui.com/easy/stock_codes.json"

# 代码表最短刷新间隔。判据必须落在文件系统上而不是进程内变量 ——
# 扫描每轮都是新子进程 (scan_once.py)，进程内标记每次都会重置，
# 结果就是每分钟去敲一次 shidenggui.com 那个个人站点，既浪费时间
# 又有被限流/封禁的风险 (而它正是最初把整轮扫描挂死的那个域名)。
_CODES_MAX_AGE_SECONDS = 12 * 3600


def _force_session_timeout(sess, timeout):
    """给 requests.Session 注入默认超时。

    easyquotation 内部调用 self._session.get(url, headers=...) 从不传 timeout。
    Session.get/post 最终都走 Session.request，包一层即可覆盖所有调用点。
    幂等 — 重复调用不会叠加多层包装。
    """
    if getattr(sess, '_timeout_forced', False):
        return sess
    original_request = sess.request

    def request_with_timeout(method, url, **kwargs):
        kwargs.setdefault('timeout', timeout)
        return original_request(method, url, **kwargs)

    sess.request = request_with_timeout
    sess._timeout_forced = True
    return sess


def _update_stock_codes_safe():
    """带超时地刷新本地股票代码表，失败不抛异常。

    替代 helpers.update_stock_codes() — 后者用无超时的 requests.get，
    是整条流水线唯一能永久挂死的调用点 (换宿主机/出口IP后尤其容易触发)。

    Returns:
        True 表示成功写入新代码表，False 表示沿用磁盘上已有的表。
    """
    try:
        r = session.get(_STOCK_CODES_URL,
                        headers={'Accept-Encoding': 'gzip'},
                        timeout=TIMEOUT_LONG)
        if r.status_code != 200:
            _logger.warning(f"股票代码表刷新失败: HTTP {r.status_code}, 沿用本地缓存")
            return False
        payload = r.json()
        if not payload.get('stock'):
            _logger.warning("股票代码表刷新失败: 响应中无 stock 字段, 沿用本地缓存")
            return False

        # 原子写 — 避免写到一半被中断留下损坏的 conf 文件
        target = helpers.STOCK_CODE_PATH
        fd, tmp_path = tempfile.mkstemp(dir=os.path.dirname(target), suffix='.tmp')
        try:
            with os.fdopen(fd, 'w', encoding='utf-8') as f:
                json.dump(payload, f)
            os.replace(tmp_path, target)
        except Exception:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            raise

        _logger.info(f"股票代码表已刷新: {len(payload['stock'])} 只")
        return True
    except Exception as e:
        _logger.warning(f"股票代码表刷新失败 ({classify_error(e)}), 沿用本地缓存")
        return False


def _codes_file_age_seconds():
    """本地代码表的年龄 (秒)。文件不存在返回 None。"""
    try:
        return time.time() - os.path.getmtime(helpers.STOCK_CODE_PATH)
    except OSError:
        return None


def get_all_codes():
    """Get all A-share codes, categorized by board.
    Uses broad prefix matching to be future-proof for new code ranges.

    代码表刷新失败时回退到磁盘上已有的表 (easyquotation 自带一份)。
    代码表略微陈旧无害: 新上市股票月K不足6条，本来就会被 ATH 筛选跳过。
    """
    with _codes_lock:
        age = _codes_file_age_seconds()
        if age is None or age > _CODES_MAX_AGE_SECONDS:
            # 刷新失败时 touch 一下 mtime，避免每轮都去重试拖慢扫描
            if not _update_stock_codes_safe() and age is not None:
                try:
                    os.utime(helpers.STOCK_CODE_PATH, None)
                except OSError:
                    pass
        else:
            _logger.debug(f"股票代码表 {age / 3600:.1f} 小时前刷新过, 跳过")

    try:
        codes = helpers.get_stock_codes()
    except Exception as e:
        _logger.error(f"读取股票代码表失败: {classify_error(e)}")
        return []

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


@retry(retries=2, delay=1.0, backoff=2)
def _fetch_realtime(q, codes):
    """拉一次全量实时行情。

    q.real() 内部把代码切片后用 multiprocessing.pool.ThreadPool.map 并发拉取，
    而 pool.map 会把**任意一个分片**的异常重新抛出，导致整批 5000+ 只的结果
    全部丢弃。所以这里必须整体重试 —— 一次偶发的读超时不该废掉一整轮扫描。
    重试代价只是十来个请求，相对单轮 ~150 个请求可以忽略。
    """
    return q.real(codes)


def get_realtime_data(stock_list):
    """Get real-time quotes for all stocks.

    Raises:
        RealtimeUnavailable: 重试后仍拿不到。实时行情是新高判定的左值，
            没有降级空间，本轮只能整体跳过。
    """
    import easyquotation
    q = easyquotation.use('tencent')
    # Enlarge easyquotation's connection pool to avoid "Connection pool is full" warnings
    _eq_adapter = HTTPAdapter(pool_connections=POOL_SIZE, pool_maxsize=POOL_SIZE)
    q._session.mount("https://", _eq_adapter)
    q._session.mount("http://", _eq_adapter)
    # easyquotation 内部请求不传 timeout，无超时会永久阻塞 — 强制注入
    _force_session_timeout(q._session, TIMEOUT)

    codes = [c for _, c, _ in stock_list]
    _logger.info(f"获取实时行情: {len(codes)}只")

    data = _fetch_realtime(q, codes)
    if not data:
        raise RealtimeUnavailable(
            f"实时行情获取失败 ({len(codes)} 只)，3 次尝试均未成功")

    _logger.info(f"实时行情获取完成: {len(data)}只")
    return data
