#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
单轮扫描入口 — 由 app.py 作为独立子进程调用。

独立进程的意义: Python 无法中断卡在阻塞系统调用里的线程，
一旦某个数据源挂起，同进程内的扫描就再也回不来 (线程池 shutdown 会一直等它)。
放到子进程里，父进程可以直接 kill 掉，Web 服务和磁盘缓存都不受影响。

退出码:
    0  扫描完成，报告已重新生成
    2  本轮跳过 (核心数据源不可达 / 无结果文件)，报告保持上一版
    1  出错
"""

import logging
import os
import sys

_DIR = os.path.dirname(os.path.abspath(__file__))
if _DIR not in sys.path:
    sys.path.insert(0, _DIR)

import log_config

log_config.configure()
log = logging.getLogger("scan_once")

RESULT_FILE = os.path.join(_DIR, "new_high_stocks.json")

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_SKIPPED = 2


def main() -> int:
    import fetch_data
    import generate_report

    status = fetch_data.main()

    if status == "skipped":
        log.warning("核心数据源不可达，本轮跳过，保留上一版报告")
        return EXIT_SKIPPED

    if not os.path.exists(RESULT_FILE):
        log.warning("结果文件不存在，跳过报告生成")
        return EXIT_SKIPPED

    generate_report.main()
    return EXIT_OK


def _exit(code: int):
    """os._exit 而非 sys.exit — 绕过解释器退出时对非守护线程的 join。

    aggregator.bounded_pool 会故意放弃卡住的 worker 线程，正常退出流程
    会一直等它们，等于把超时机制又还回去了。所有状态都已原子落盘 (见
    fetch_data._write_json_atomic)，直接退出是安全的。
    """
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)


if __name__ == "__main__":
    try:
        _exit(main())
    except Exception as e:
        # 不用 log.exception —— 一个网络异常的完整 traceback 有 60 行，
        # 其中 50 多行是第三方库内部栈。故障往往每轮复现，一天 370 轮
        # 就是两万多行噪音，反而把有用信息淹了。
        log.error("扫描失败:\n%s", log_config.compact_traceback(e, _DIR))
        _exit(EXIT_ERROR)
