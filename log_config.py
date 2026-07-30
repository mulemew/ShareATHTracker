#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
统一日志配置。

盘中每轮扫描约 55 秒，一天跑 ~370 轮。默认全 INFO 时单轮打 ~60 行，
一天 2 万多行，加上前端每几秒轮询 /api/status 的访问日志，容器日志
只涨不降 —— HF Spaces 上没法配 docker 的 log rotation，只能从源头减量。

默认只留每轮 2 行 (摘要 + 耗时) 和所有 WARNING/ERROR。
需要详细过程时用环境变量打开，不用改代码重新部署镜像。

环境变量:
    LOG_LEVEL=DEBUG      全局日志级别 (默认 INFO)
    VERBOSE_SCAN=1       打开逐步骤的 INFO 日志 (默认关闭)
    ACCESS_LOG=1         打开 /api/status /healthz 的访问日志 (默认关闭)
"""

import logging
import os
import sys
import traceback

FORMAT = "%(asctime)s [%(levelname)s] %(message)s"
DATEFMT = "%Y-%m-%d %H:%M:%S"

# 这些 logger 承载逐步骤的过程日志，非 verbose 模式下压到 WARNING。
# 子 logger (如 datasources.easyquotation) 会继承父级设置。
_CHATTY_LOGGERS = ("datasources", "fetch_data", "generate_report")

# 每轮扫描的单行摘要走这个 logger，永不降级
SUMMARY_LOGGER = "scan"

# 前端轮询产生的访问日志，无诊断价值
_NOISY_PATHS = ("/api/status", "/healthz")


def _flag(name, default=False):
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def is_verbose():
    return _flag("VERBOSE_SCAN")


class _AccessLogFilter(logging.Filter):
    """滤掉健康探针和状态轮询的访问日志。"""

    def filter(self, record):
        msg = record.getMessage()
        return not any(p in msg for p in _NOISY_PATHS)


def configure():
    """配置根 logger。app.py 与 scan_once.py 都在最开始调用一次。"""
    level_name = os.environ.get("LOG_LEVEL", "INFO").strip().upper()
    level = getattr(logging, level_name, logging.INFO)

    root = logging.getLogger()
    if not root.handlers:
        logging.basicConfig(level=level, format=FORMAT, datefmt=DATEFMT)
    else:
        root.setLevel(level)

    # DEBUG 模式下用户显然想看全部，不做压制
    if level > logging.DEBUG and not is_verbose():
        for name in _CHATTY_LOGGERS:
            logging.getLogger(name).setLevel(logging.WARNING)

    # 摘要 logger 始终可见
    logging.getLogger(SUMMARY_LOGGER).setLevel(logging.INFO)

    if not _flag("ACCESS_LOG"):
        logging.getLogger("uvicorn.access").addFilter(_AccessLogFilter())


def summary_logger():
    """返回单行摘要专用 logger (不受 VERBOSE_SCAN 影响)。"""
    return logging.getLogger(SUMMARY_LOGGER)


def compact_traceback(exc=None, base_dir=None):
    """只保留本项目代码的调用帧，滤掉 requests/urllib3/multiprocessing 的内部栈。

    一个网络异常的完整 traceback 有 60 行，其中 50 多行是第三方库的内部
    调用链，对定位问题毫无帮助。而故障往往每轮复现 —— 一天 370 轮就是
    两万多行纯噪音，正好把真正有用的信息淹掉。

    保留: 本项目的调用帧 + 异常类型和消息 (含最内层 cause)。
    需要完整栈时设 VERBOSE_SCAN=1 或 LOG_LEVEL=DEBUG。
    """
    if exc is None:
        exc = sys.exc_info()[1]
    if exc is None:
        return "(无异常信息)"

    if is_verbose() or os.environ.get("LOG_LEVEL", "").strip().upper() == "DEBUG":
        return "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))

    base_dir = base_dir or os.path.dirname(os.path.abspath(__file__))
    lines = []
    for frame in traceback.extract_tb(exc.__traceback__):
        if os.path.abspath(frame.filename).startswith(base_dir):
            src = f" | {frame.line.strip()}" if frame.line else ""
            lines.append(f"  {os.path.basename(frame.filename)}:{frame.lineno} "
                         f"in {frame.name}{src}")
    if not lines:
        lines.append("  (调用栈全在第三方库内)")

    # 异常链: 最内层的 cause 往往才是真实原因
    chain = []
    cur, depth = exc, 0
    while cur is not None and depth < 4:
        chain.append(f"{type(cur).__name__}: {cur}")
        cur = cur.__cause__ or cur.__context__
        depth += 1

    return ("\n".join(lines) + "\n  " + "\n  caused by ".join(chain)
            + "\n  (完整调用栈: 设 VERBOSE_SCAN=1)")
