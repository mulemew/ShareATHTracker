#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
磁盘 TTL 缓存 — 削减对上游接口的重复请求。

**必须落盘，不能用内存缓存**: 每轮扫描都是一个全新的子进程 (scan_once.py)，
进程内的缓存活不过一轮，跨轮命中率为零。

盘中每轮约 50 秒、一天 ~370 轮。有些数据每轮都在重复拉，但根本不会那么快变:
数据源连通性、个股概念标签、交易日历、人气排名 —— 这既是耗时大头，
也是从单一海外 IP 打向这些接口时被限流/封禁的主要来源。

## 什么不能缓存

凡是盘中随时在变、且直接进入选股判定的数据一律不缓存:
  - 实时行情 (今日最高价 —— 新高判定的左值)
  - 涨停/跌停/炸板池当日数据
  - 日K/月K (verify 阶段必须拿新鲜的)
给这类数据加缓存会直接让选股结果失真，比多发几个请求严重得多。

环境变量:
    CACHE_DIR=<path>    缓存目录 (默认 <repo>/.http_cache)
    DISABLE_CACHE=1     全局关闭缓存，回到每轮实拉 (排查数据问题时用)
"""

import functools
import hashlib
import logging
import os
import pickle
import random
import tempfile
import threading
import time

logger = logging.getLogger('datasources.cache')

_VERSION = 1   # 缓存格式版本，改动后旧条目自动失效

_DEFAULT_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), '.http_cache')
CACHE_DIR = os.environ.get('CACHE_DIR') or _DEFAULT_DIR

# 超过这个年龄的缓存文件会被清理 (远大于任何单条 TTL)
_PRUNE_MAX_AGE = 48 * 3600
_PRUNE_PROBABILITY = 0.02   # 每次写入有 2% 概率触发一次清理


def is_disabled():
    return os.environ.get('DISABLE_CACHE', '').strip().lower() in ('1', 'true', 'yes', 'on')


def _key_path(namespace, key_material):
    digest = hashlib.sha1(
        f"{_VERSION}:{namespace}:{key_material}".encode('utf-8')).hexdigest()
    return os.path.join(CACHE_DIR, f"{digest}.pkl")


def _read(path, ttl):
    """命中返回 (True, value)，未命中返回 (False, None)。"""
    try:
        age = time.time() - os.path.getmtime(path)
    except OSError:
        return False, None
    if age > ttl:
        return False, None
    try:
        with open(path, 'rb') as f:
            return True, pickle.load(f)
    except Exception:
        # 缓存损坏 —— 当未命中处理，下面会重新写
        return False, None


def _write(path, value):
    try:
        os.makedirs(CACHE_DIR, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=CACHE_DIR, suffix='.tmp')
        try:
            with os.fdopen(fd, 'wb') as f:
                pickle.dump(value, f, protocol=pickle.HIGHEST_PROTOCOL)
            os.replace(tmp, path)
        except Exception:
            if os.path.exists(tmp):
                os.unlink(tmp)
            raise
    except Exception as e:
        # 缓存写失败绝不能影响主流程
        logger.debug(f"[cache] 写入失败 {path}: {e}")
        return
    if random.random() < _PRUNE_PROBABILITY:
        prune()


def prune(max_age=_PRUNE_MAX_AGE):
    """清理过期缓存文件，避免目录无限增长。"""
    try:
        now = time.time()
        removed = 0
        for name in os.listdir(CACHE_DIR):
            # .tmp 是被中途杀掉的写入残留 —— scan_once 用 os._exit 退出，
            # 正在写缓存的线程会被直接掐断。不清理的话会越积越多。
            if not name.endswith(('.pkl', '.tmp')):
                continue
            p = os.path.join(CACHE_DIR, name)
            try:
                if now - os.path.getmtime(p) > max_age:
                    os.unlink(p)
                    removed += 1
            except OSError:
                pass
        if removed:
            logger.debug(f"[cache] 清理了 {removed} 个过期条目")
    except OSError:
        pass


def cached(ttl, namespace=None, skip_if=None, stale_ttl=None):
    """磁盘 TTL 缓存装饰器。

    Args:
        ttl:       缓存有效期 (秒)
        namespace: 缓存键前缀，默认用函数限定名
        skip_if:   可选断言 (返回值) -> bool，为 True 时不写缓存。
                   默认不缓存 None —— 失败返回的 None 缓存下来会把
                   一次偶发失败放大成 ttl 秒内的持续失败。
        stale_ttl: 陈旧容忍期 (秒)。缓存超过 ttl 但未超过 stale_ttl 时，
                   **立即返回旧值**并在后台线程刷新 —— 调用方一秒都不用等。
                   用于那些"必须有值但不必最新"的数据 (典型是数据源连通性
                   探测: 它只是自检，却曾占掉单轮扫描一半的时间)。

    缓存读写的任何异常都被吞掉并回退到实际调用，缓存层永远不会
    成为新的故障点。
    """
    def decorator(fn):
        ns = namespace or f"{fn.__module__}.{fn.__qualname__}"
        refreshing = set()
        refresh_lock = threading.Lock()

        def _refresh_async(path, args, kwargs):
            """后台刷新。同一个 key 同时只允许一个刷新在跑。"""
            with refresh_lock:
                if path in refreshing:
                    return
                refreshing.add(path)

            def _work():
                try:
                    result = fn(*args, **kwargs)
                    should_skip = (result is None) if skip_if is None else skip_if(result)
                    if not should_skip:
                        _write(path, result)
                        logger.debug(f"[cache] 后台刷新完成 {ns}")
                except Exception as e:
                    logger.debug(f"[cache] 后台刷新失败 {ns}: {e}")
                finally:
                    with refresh_lock:
                        refreshing.discard(path)

            threading.Thread(target=_work, name=f"cache-refresh-{ns}",
                             daemon=True).start()

        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            if is_disabled():
                return fn(*args, **kwargs)

            try:
                key_material = repr(args) + repr(sorted(kwargs.items()))
                path = _key_path(ns, key_material)
            except Exception:
                return fn(*args, **kwargs)   # 参数不可 repr，直接放行

            hit, value = _read(path, ttl)
            if hit:
                logger.debug(f"[cache] 命中 {ns}")
                return value

            if stale_ttl:
                stale_hit, stale_value = _read(path, stale_ttl)
                if stale_hit:
                    logger.debug(f"[cache] 用陈旧值 {ns}，后台刷新中")
                    _refresh_async(path, args, kwargs)
                    return stale_value

            result = fn(*args, **kwargs)

            should_skip = (result is None) if skip_if is None else skip_if(result)
            if not should_skip:
                _write(path, result)
            return result

        wrapper.cache_namespace = ns
        wrapper.cache_ttl = ttl
        return wrapper
    return decorator
