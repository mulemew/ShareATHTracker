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
