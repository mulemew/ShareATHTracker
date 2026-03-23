#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
datasources 包 - 请求基础设施 & 数据源抽象

所有 HTTP 请求经由 SmartSession 统一管理:
  - 域名级令牌桶限速 (防 IP ban)
  - 自动检测 403/429 并降速
  - transport 层重试 (502/503/504)
  - 代理池 (预留接口)
  - 默认超时

所有多源 fallback 经由 @datasource 装饰器声明:
  - 按 _source_health 跳过不可达源
  - 依次尝试直到获得非 None 结果
  - 全部失败时执行被装饰函数体 (返回默认值)
"""

import logging
import time
import threading
import functools
from urllib.parse import urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger('datasources')

# =====================================================================
#  Config
# =====================================================================
MAX_WORKERS = 30
POOL_SIZE = 100
TIMEOUT = 8        # 普通 API 请求
TIMEOUT_LONG = 15  # 数据量较大的 API 请求 (板块排名、热度等)

# 批量任务超时 (秒) — ThreadPoolExecutor as_completed / future.result
# 单次 HTTP 超时 8s，重试 2 次最坏 ~25s/请求；10-30 线程并发下:
#   50 只新高股 → ceil(50/10)*25 ≈ 12.5s (极端)，正常 2-5s
#   200 只 → ceil(200/30)*25 ≈ 17s (极端)
# 增量扫描各步骤串行累计需控制在 ~50s 内，因此:
BATCH_TIMEOUT = {
    'large':  300,   # 月K全量扫描 ~5000只 (仅首次，有缓存后跳过)
    'medium': 15,    # 验证、换手率、人气 (~50-200只，10-30线程并发)
    'small':  12,    # 概念、公告、日K预取
    'mini':   10,    # 行业排名 ~84只
}


# =====================================================================
#  SmartSession — 所有 HTTP 请求的唯一出口
# =====================================================================
class SmartSession:
    """带限速、防 ban 检测、代理支持的 HTTP Session。

    用法与 requests.Session 一致 (get / post)，内部自动处理:
      1. 域名级令牌桶限速
      2. 403/429/418 检测 & 自动降速
      3. transport 层 retry (502/503/504)
      4. 代理池 (通过 set_proxies 配置)
      5. 默认超时
    """

    def __init__(self, default_timeout=TIMEOUT, rate_per_second=50,
                 proxies=None):
        # Transport retry
        retry_policy = Retry(
            total=2,
            backoff_factor=0.3,
            status_forcelist=[502, 503, 504],
            allowed_methods=['GET', 'POST'],
            raise_on_status=False,
        )
        adapter = HTTPAdapter(
            pool_connections=MAX_WORKERS,
            pool_maxsize=MAX_WORKERS,
            max_retries=retry_policy,
        )
        self._session = requests.Session()
        self._session.mount("https://", adapter)
        self._session.mount("http://", adapter)

        self._default_timeout = default_timeout
        self._proxies = proxies

        # Per-domain rate limiting (token bucket)
        self._rate_per_second = rate_per_second
        self._domain_buckets = {}   # domain -> [tokens, last_refill_time]
        self._bucket_lock = threading.Lock()

        # Per-domain backoff (when ban detected)
        self._backoff = {}          # domain -> backoff_until (timestamp)

    # --- Public API (drop-in replacement for requests.Session) ---

    def get(self, url, **kwargs):
        return self._request('GET', url, **kwargs)

    def post(self, url, **kwargs):
        return self._request('POST', url, **kwargs)

    def mount(self, prefix, adapter):
        self._session.mount(prefix, adapter)

    # --- Proxy management ---

    def set_proxies(self, proxies):
        """设置代理。proxies: dict like {'https': 'http://...'} 或 None 清除。"""
        self._proxies = proxies

    # --- Internal ---

    def _request(self, method, url, **kwargs):
        domain = urlparse(url).hostname or ''
        self._wait_rate_limit(domain)
        kwargs.setdefault('timeout', self._default_timeout)
        if self._proxies:
            kwargs.setdefault('proxies', self._proxies)

        resp = self._session.request(method, url, **kwargs)
        self._check_ban(resp, domain)
        return resp

    def _wait_rate_limit(self, domain):
        """令牌桶限速: 每域名每秒 rate_per_second 个请求。"""
        with self._bucket_lock:
            now = time.monotonic()

            # Check backoff first
            if domain in self._backoff:
                wait_until = self._backoff[domain]
                if now < wait_until:
                    sleep_time = wait_until - now
                    # Release lock during sleep
                    self._bucket_lock.release()
                    try:
                        time.sleep(sleep_time)
                    finally:
                        self._bucket_lock.acquire()
                    now = time.monotonic()
                del self._backoff[domain]

            if domain not in self._domain_buckets:
                self._domain_buckets[domain] = [self._rate_per_second, now]
                return

            tokens, last_refill = self._domain_buckets[domain]
            elapsed = now - last_refill
            tokens = min(self._rate_per_second,
                         tokens + elapsed * self._rate_per_second)

            if tokens < 1.0:
                sleep_time = (1.0 - tokens) / self._rate_per_second
                self._domain_buckets[domain] = [0.0, now]
                # Release lock during sleep
                self._bucket_lock.release()
                try:
                    time.sleep(sleep_time)
                finally:
                    self._bucket_lock.acquire()
                now = time.monotonic()
                tokens = 1.0

            self._domain_buckets[domain] = [tokens - 1.0, now]

    def _check_ban(self, resp, domain):
        """检测疑似 IP 封禁，自动降速。"""
        if resp.status_code in (403, 429, 418):
            logger.warning(f"[session] 疑似限制 {domain}: HTTP {resp.status_code}, 自动降速 5s")
            with self._bucket_lock:
                self._backoff[domain] = time.monotonic() + 5.0


# Singleton — 所有数据源模块 import 此实例
session = SmartSession()


# =====================================================================
#  @retry — 应用层重试装饰器
# =====================================================================
def retry(retries=2, delay=0.3, backoff=2, default=None):
    """指数退避重试。

    Args:
        retries: 最大重试次数 (不含首次)
        delay: 首次重试等待秒数
        backoff: 退避倍数
        default: 全部失败后的返回值
    """
    def decorator(fn):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            wait = delay
            for attempt in range(1 + retries):
                try:
                    return fn(*args, **kwargs)
                except Exception as e:
                    if attempt < retries:
                        logger.debug(f"[retry] {fn.__name__} attempt {attempt+1} failed: {e}, "
                                     f"retrying in {wait:.1f}s...")
                        time.sleep(wait)
                        wait *= backoff
                    else:
                        logger.warning(f"[retry] {fn.__name__} failed after {1+retries} attempts: {e}")
            return default
        return wrapper
    return decorator


# =====================================================================
#  @datasource — 多源 fallback 装饰器
# =====================================================================

# 数据源健康状态 (每轮扫描由 aggregator.check_datasource_health 更新)
# 按域名/功能分组，粒度细于"整个数据源"，避免一个域名挂导致全部跳过
# 默认 True (乐观): 首次 health check 之前所有源均可尝试
_source_health = {
    'ths_kline':   True,   # d.10jqka.com.cn          — K线 (主源)
    'em_kline':    True,   # push2his.eastmoney.com   — K线
    'em_pool':     True,   # push2ex.eastmoney.com    — 涨停/跌停/炸板池
    'em_market':   True,   # push2.eastmoney.com      — 涨跌家数/实时行情
    'tencent':     True,   # web.ifzq.gtimg.cn        — K线
    'ths_pool':    True,   # data.10jqka.com.cn       — 涨停池/概念热度/最热题材
    'ths_concept': True,   # d.10jqka.com.cn          — 个股概念标签/行业排名
    'ths_rank':    True,   # eq.10jqka.com.cn         — 个股热度排名
}


def set_source_health(health_dict):
    """更新数据源健康状态 (由 aggregator.check_datasource_health 调用)。"""
    global _source_health
    _source_health = dict(health_dict)


def get_source_health():
    """获取当前数据源健康状态。"""
    return dict(_source_health)


def datasource(*sources):
    """多源 fallback 装饰器。

    按 _source_health 跳过不可达源，依次尝试直到获得非 None 结果。
    全部失败时执行被装饰函数体 (通常返回默认值)。

    Args:
        *sources: (health_key, callable) 元组序列
            health_key: 对应 _source_health 的 key，如 'eastmoney'
                        传 None 表示不检查健康状态 (始终尝试)
            callable: 签名须与被装饰函数一致的获取函数

    Usage:
        @datasource(
            ('eastmoney', eastmoney.fetch_monthly_kline),
            ('tencent',   tencent.fetch_monthly_kline),
        )
        def fetch_monthly_kline(prefix, code):
            return None   # 所有源都失败时的默认值
    """
    def decorator(fn):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            for health_key, fetch_fn in sources:
                # 跳过不可达源
                if health_key and not _source_health.get(health_key, False):
                    continue
                try:
                    result = fetch_fn(*args, **kwargs)
                    if result is not None:
                        return result
                except Exception as e:
                    logger.debug(f"[datasource] {fetch_fn.__name__} failed: {e}")
            # 所有源都失败或不可达，执行原函数体 (返回默认值)
            return fn(*args, **kwargs)
        return wrapper
    return decorator
