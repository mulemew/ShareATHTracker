#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
datasources 包 - 共享配置和 HTTP session
"""

import logging
import time
import functools

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger('datasources')

# --- Config ---
MAX_WORKERS = 30
POOL_SIZE = 100
TIMEOUT = 8       # 普通 API 请求
TIMEOUT_LONG = 15 # 数据量较大的 API 请求 (板块排名、热度等)

# --- 批量任务超时 (秒) ---
# 用于 ThreadPoolExecutor as_completed / future.result 的整体超时
BATCH_TIMEOUT_LARGE = 300   # 大批量 (月K全量扫描 ~5000只)
BATCH_TIMEOUT_MEDIUM = 180  # 中批量 (验证、换手率、人气 ~100-200只)
BATCH_TIMEOUT_SMALL = 120   # 小批量 (概念、公告、日K预取)
BATCH_TIMEOUT_MINI = 90     # 微批量 (行业排名 ~84只)

# --- Retry policy (connection errors & 502/503/504) ---
_retry = Retry(
    total=2,
    backoff_factor=0.3,
    status_forcelist=[502, 503, 504],
    allowed_methods=['GET', 'POST'],
    raise_on_status=False,
)

# Shared session for all datasource modules
_adapter = HTTPAdapter(
    pool_connections=MAX_WORKERS,
    pool_maxsize=MAX_WORKERS,
    max_retries=_retry,
)
session = requests.Session()
session.mount("https://", _adapter)
session.mount("http://", _adapter)


# --- 通用重试装饰器 ---
def retry(retries=2, delay=0.3, backoff=2, default=None):
    """应用层重试装饰器，指数退避。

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
                        logger.warning(f"[retry] {fn.__name__} attempt {attempt+1} failed: {e}, "
                                       f"retrying in {wait:.1f}s...")
                        time.sleep(wait)
                        wait *= backoff
                    else:
                        logger.warning(f"[retry] {fn.__name__} all {1+retries} attempts failed: {e}")
            return default
        return wrapper
    return decorator
