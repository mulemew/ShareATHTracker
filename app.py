#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
A股历史新高雷达 - Hugging Face Spaces (FastAPI) 入口

本进程只做三件事: 提供 Web 服务、按计划触发扫描、把报告推到 R2。
扫描本身跑在独立子进程 (scan_once.py) 里并带硬超时 —— Python 无法中断
卡在阻塞系统调用里的线程，同进程扫描一旦挂起就再也回不来，
APScheduler 的 max_instances=1 会把之后每次触发都跳过，报告永久停更。
子进程可以直接 kill，Web 服务和磁盘缓存都不受影响。
"""

import json
import os
import sys
import hashlib
import hmac
import subprocess

import threading
import logging
import requests as req_lib
from contextlib import asynccontextmanager
from datetime import datetime, timezone, timedelta, time as dt_time

import uvicorn
from fastapi import FastAPI
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import HTMLResponse, JSONResponse

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
CST = timezone(timedelta(hours=8))

# 扫描节奏: 跑完歇 SCAN_MIN_GAP_SECONDS 再跑下一轮，而不是按固定间隔触发。
# 固定间隔 (原来是 60s) 有个隐蔽的量化损失: 只要单轮耗时超过间隔一点点，
# 下一轮就得等到再下一个整点，实际周期被向上取整。实测单轮 77s / 间隔 60s
# 时实际周期是 120s —— 白白扔掉 43 秒。自循环下周期就是"耗时 + 间隙"。
SCAN_MIN_GAP_SECONDS = 5
# 非交易时段的空转检查间隔
IDLE_POLL_SECONDS = 60
# 发布线程的轮询间隔。这是报告刷新延迟的上界: 扫描一落检查点，
# 最多这么久之后报告就会更新，与扫描本身跑多久、是否超时无关。
REPORT_PUBLISH_POLL = 10

# 子进程硬超时。冷启动要把全市场 ~5000 只的月K缓存建起来 (BATCH_TIMEOUT['large']=300s)，
# 所以首轮给足；缓存建好后正常一轮只要几十秒，超时收紧到能卡住一轮但不卡住一天。
SCAN_TIMEOUT_WARM = 420
SCAN_TIMEOUT_COLD = 1500
# 连续超时时逐轮放宽预算的上限。固定预算会陷入死循环:
# 每轮都在同一个值上被杀 -> 每轮零产出 -> 报告永不更新。
SCAN_TIMEOUT_MAX = 2400

# 月K缓存覆盖数低于此值即视为"仍在重建"，本轮按冷启动给长超时。
# 全市场 A 股约 5200 只 (剔除北交所后)。
CACHE_COMPLETE_MIN = 4500

# Cloudflare R2 deployment config (via HF Spaces Secrets)
R2_ENDPOINT = os.environ.get("R2_ENDPOINT", "")
R2_BUCKET = os.environ.get("R2_BUCKET", "")
R2_ACCESS_KEY = os.environ.get("R2_ACCESS_KEY", "")
R2_SECRET_KEY = os.environ.get("R2_SECRET_KEY", "")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
INDEX_FILE = os.path.join(BASE_DIR, "index.html")
CACHE_FILE = os.path.join(BASE_DIR, "historical_highs.json")  # 覆盖度 = 是否冷启动
RESULT_FILE = os.path.join(BASE_DIR, "new_high_stocks.json")  # 检查点，发布线程盯它
SCAN_SCRIPT = os.path.join(BASE_DIR, "scan_once.py")

# scan_once.py 的退出码
EXIT_OK = 0
EXIT_ERROR = 1
EXIT_SKIPPED = 2

if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
import log_config

log_config.configure()
log = logging.getLogger("app")

# ---------------------------------------------------------------------------
# Shared state
# ---------------------------------------------------------------------------
_lock = threading.Lock()
_state = {
    "last_update": "尚未更新",
    "is_running": False,
    "running_since": None,     # monotonic 时间戳，用于算已运行时长
    "last_error": "",
    "last_duration": 0.0,
    "initial_scan_done": False,
    "consecutive_failures": 0,
    "consecutive_timeouts": 0,
    "timeouts": 0,
}


def _now_cst() -> datetime:
    return datetime.now(CST)


def _cache_coverage() -> int:
    """historical_highs.json 里已缓存的股票数。文件不存在返回 0。

    这是判断冷启动的依据 —— 全市场约 5200 只，明显少于这个数就说明
    月K缓存还没建完，本轮仍属于重建阶段，需要更长的超时预算。
    """
    try:
        with open(CACHE_FILE, "r", encoding="utf-8") as f:
            return len(json.load(f))
    except (OSError, ValueError):
        return 0


# 交易日判断缓存。"是交易日"缓存整天；"非交易日"只缓存 10 分钟 ——
# 开盘前接口尚未翻页时会误判 False，短缓存保证当天还会重新确认。
_trading_day_cache = {"date": "", "is_trading": False, "checked_at": 0.0}
_NEGATIVE_TTL = 600.0


def _is_trading_day() -> bool:
    """Check if today is an A-share trading day using Eastmoney/Tencent index data."""
    import time as _time
    today_str = _now_cst().strftime("%Y-%m-%d")
    now_mono = _time.monotonic()

    if _trading_day_cache["date"] == today_str:
        if _trading_day_cache["is_trading"]:
            return True
        if now_mono - _trading_day_cache["checked_at"] < _NEGATIVE_TTL:
            return False

    # Quick weekend check
    if _now_cst().weekday() >= 5:
        _trading_day_cache.update({"date": today_str, "is_trading": False,
                                   "checked_at": now_mono})
        return False

    is_trading = None

    # Try Eastmoney first
    try:
        url = ("https://push2his.eastmoney.com/api/qt/stock/kline/get"
               "?secid=1.000001&fields1=f1&fields2=f51&klt=101&fqt=0"
               "&end=20991231&lmt=1")
        r = req_lib.get(url, timeout=10)
        last_trade_date = r.json()["data"]["klines"][-1].split(",")[0]
        is_trading = (last_trade_date == today_str)
    except Exception as e:
        log.warning(f"Trading day check (EM) failed: {e}")

    # Fallback to Tencent if EM failed or said non-trading (二次确认)
    if not is_trading:
        try:
            import json as _json
            url = 'https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=sh000001,day,,,1,qfq'
            r = req_lib.get(url, timeout=10)
            data = _json.loads(r.text)
            stock_data = (data.get('data') or {}).get('sh000001', {})
            klines = stock_data.get('qfqday') or stock_data.get('day')
            if klines and len(klines) > 0:
                last_trade_date = klines[-1][0]
                is_trading = (last_trade_date == today_str)
                log.info(f"Trading day check (Tencent fallback): last={last_trade_date}, "
                         f"is_trading={is_trading}")
        except Exception as e2:
            log.warning(f"Trading day check (Tencent fallback) also failed: {e2}")

    if is_trading is None:
        # 接口都不通时，工作日默认当交易日（宁可多跑一次也不漏扫）
        fallback = _now_cst().weekday() < 5
        log.warning(f"Trading day check failed on all sources, "
                    f"fallback to weekday check: {'交易日' if fallback else '周末'}")
        is_trading = fallback

    _trading_day_cache.update({"date": today_str, "is_trading": is_trading,
                               "checked_at": now_mono})
    return is_trading


def _is_trading_window() -> bool:
    if not _is_trading_day():
        return False
    t = _now_cst().time()
    return dt_time(9, 15) <= t <= dt_time(15, 0)


# ---------------------------------------------------------------------------
# Cloudflare R2 deployment (S3v4 signed PUT)
# ---------------------------------------------------------------------------
def _sign_s3v4(method, url, headers, payload_hash, access_key, secret_key,
               region="auto", service="s3"):
    """Minimal AWS Signature V4 signer for a single request."""
    from urllib.parse import urlparse
    parsed = urlparse(url)
    host = parsed.hostname
    path = parsed.path or "/"

    now = datetime.now(timezone.utc)
    date_stamp = now.strftime("%Y%m%d")
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    credential_scope = f"{date_stamp}/{region}/{service}/aws4_request"

    headers_to_sign = {
        "host": host,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }
    if "content-type" in {k.lower() for k in headers}:
        for k, v in headers.items():
            if k.lower() == "content-type":
                headers_to_sign["content-type"] = v

    signed_header_keys = sorted(headers_to_sign.keys())
    signed_headers_str = ";".join(signed_header_keys)
    canonical_headers = "".join(
        f"{k}:{headers_to_sign[k]}\n" for k in signed_header_keys
    )
    canonical_request = (
        f"{method}\n{path}\n\n{canonical_headers}\n"
        f"{signed_headers_str}\n{payload_hash}"
    )
    cr_hash = hashlib.sha256(canonical_request.encode()).hexdigest()
    string_to_sign = (
        f"AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{cr_hash}"
    )

    def _hmac(key, msg):
        return hmac.new(key, msg.encode(), hashlib.sha256).digest()

    k_date = _hmac(f"AWS4{secret_key}".encode(), date_stamp)
    k_region = _hmac(k_date, region)
    k_service = _hmac(k_region, service)
    k_signing = _hmac(k_service, "aws4_request")
    signature = hmac.new(k_signing, string_to_sign.encode(),
                         hashlib.sha256).hexdigest()

    auth = (f"AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, "
            f"SignedHeaders={signed_headers_str}, Signature={signature}")

    return {
        "Authorization": auth,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }


def deploy_to_r2():
    """Upload index.html to Cloudflare R2 bucket.
    Non-blocking — errors are logged but do not affect the scan pipeline."""
    if not R2_ENDPOINT or not R2_ACCESS_KEY or not R2_SECRET_KEY:
        log.debug("R2 deploy skipped: credentials not configured")
        return
    if not os.path.exists(INDEX_FILE):
        log.warning("R2 deploy skipped: index.html not found")
        return
    try:
        with open(INDEX_FILE, "rb") as f:
            content = f.read()
        payload_hash = hashlib.sha256(content).hexdigest()
        url = f"{R2_ENDPOINT}/{R2_BUCKET}/index.html"
        headers = {"Content-Type": "text/html; charset=utf-8"}
        sig_headers = _sign_s3v4(
            "PUT", url, headers, payload_hash, R2_ACCESS_KEY, R2_SECRET_KEY,
        )
        headers.update(sig_headers)
        resp = req_lib.put(url, data=content, headers=headers, timeout=60)
        if resp.status_code in (200, 201):
            log.info("R2 deploy succeeded: index.html uploaded")
        else:
            log.error(f"R2 deploy failed ({resp.status_code}): {resp.text[:200]}")
    except Exception as e:
        log.error(f"R2 deploy error: {e}")


# ---------------------------------------------------------------------------
# Core scan pipeline — 子进程 + 硬超时
# ---------------------------------------------------------------------------
def _run_scan_subprocess(timeout: int):
    """跑一轮 scan_once.py，超时则杀掉整个进程组。

    Returns:
        (exit_code, timed_out)
    """
    kwargs = {}
    if os.name == "posix":
        # 新建进程组，超时时能连同它派生的所有子进程一起杀干净
        kwargs["start_new_session"] = True

    proc = subprocess.Popen(
        [sys.executable, "-u", SCAN_SCRIPT],
        cwd=BASE_DIR,
        stdout=None,   # 直接继承，日志汇入容器 stdout
        stderr=None,
        **kwargs,
    )
    try:
        return proc.wait(timeout=timeout), False
    except subprocess.TimeoutExpired:
        log.error(f"扫描子进程超过 {timeout}s 未完成，强制终止 (pid={proc.pid})")
        _kill_process_tree(proc)
        return None, True


def _kill_process_tree(proc):
    """先温和终止再强杀，确保卡在系统调用里的子进程一定被清掉。

    Windows 上没有 SIGKILL，用 terminate()/kill() 兜底 (两者都是
    TerminateProcess，重复调一次无害)。
    """
    import signal

    def _signal_all(hard: bool):
        if os.name == "posix":
            sig = signal.SIGKILL if hard else signal.SIGTERM
            try:
                # 杀整个进程组 — 扫描进程自己可能还派生了子进程
                os.killpg(os.getpgid(proc.pid), sig)
                return
            except (ProcessLookupError, PermissionError, OSError):
                pass
        try:
            proc.kill() if hard else proc.terminate()
        except OSError:
            pass

    _signal_all(hard=False)
    try:
        proc.wait(timeout=10)
        return
    except subprocess.TimeoutExpired:
        pass

    _signal_all(hard=True)
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        log.error(f"子进程 {proc.pid} 强杀后仍未退出")


def _publish_checkpoint() -> bool:
    """只要检查点比现有报告新，就发布一版报告。

    由独立的发布线程周期性调用 (见 _publish_loop) —— **报告发布不能和扫描
    的生命周期绑死**。原来只在扫描结束时才发布，于是:
      - 扫描被超时杀掉 -> 那轮零产出
      - 连续超时把预算放宽到 2400s -> 报告 40 分钟才更新一次
    刷新频率和"让慢扫描跑完"这两个目标不该互相牵制。解耦之后，
    扫描负责写检查点，发布器只管盯着检查点，各管各的。

    fetch_data 在做富化 (概念/换手/公告/人气) 之前就会把新高名单和全部
    价格类指标写盘，所以富化还在跑的时候报告就已经能更新了。

    只在检查点确实比现有报告新时才重新生成，避免拿旧数据刷时间戳。
    generate_report 是纯本地操作 (读 JSON 写 HTML)，不发任何网络请求。

    Returns:
        True 表示报告已更新。
    """
    try:
        result_mtime = os.path.getmtime(RESULT_FILE)
    except OSError:
        return False
    try:
        if result_mtime <= os.path.getmtime(INDEX_FILE):
            return False      # 检查点不比现有报告新，没什么可发布的
    except OSError:
        pass                  # 还没有报告，那就更该生成

    try:
        proc = subprocess.run(
            [sys.executable, "-u", "-c",
             "import generate_report; generate_report.main()"],
            cwd=BASE_DIR, timeout=60,
        )
        if proc.returncode == 0:
            log.info("已用检查点数据发布报告 (缺题材/人气，价格指标完整)")
            deploy_to_r2()
            return True
        log.warning(f"检查点报告生成失败 (exit={proc.returncode})")
    except subprocess.TimeoutExpired:
        log.warning("检查点报告生成超时")
    except Exception as e:
        log.warning(f"检查点报告生成出错: {e}")
    return False


def run_scan() -> str:
    import time as _time

    with _lock:
        if _state["is_running"]:
            return "扫描正在进行中"
        _state["is_running"] = True
        _state["running_since"] = _time.monotonic()

    trading_note = ""
    if not _is_trading_window():
        trading_note = "（当前非交易时段，数据可能为上一交易日）"

    # 冷启动判据必须看缓存**完整度**，不能只看文件在不在。
    # 一次没建完的重建会留下一个残缺的 historical_highs.json，
    # 之后每轮都被当成 warm (420s) —— 而重建本身就要几百秒，于是每轮都在
    # 420s 被强杀，进度不落盘，缓存永远建不起来，Pass 1 筛不出候选，
    # 报告一直是"新高 0 只"。这个坑在线上真实发生过。
    is_cold = _cache_coverage() < CACHE_COMPLETE_MIN
    timeout = SCAN_TIMEOUT_COLD if is_cold else SCAN_TIMEOUT_WARM
    # 连续超时说明这个预算根本不够 (网络慢/冷启动数据量大)。固定预算会
    # 让每轮都在同一个值上被杀，永远跑不完 —— 逐轮翻倍直到封顶。
    with _lock:
        _consec_timeouts = _state["consecutive_timeouts"]
    if _consec_timeouts:
        widened = min(timeout * (2 ** _consec_timeouts), SCAN_TIMEOUT_MAX)
        if widened > timeout:
            log.warning(f"已连续超时 {_consec_timeouts} 轮，本轮预算放宽到 {widened}s")
            timeout = widened
    started = _time.monotonic()

    try:
        if is_cold:
            # 这条必须是 INFO: 缓存没建完时报告会一直是"新高 0 只"，
            # 不把重建进度暴露出来，看日志的人根本无从判断
            log.info(f"月K缓存重建中 ({_cache_coverage()}/{CACHE_COMPLETE_MIN}+ 只)，"
                     f"本轮按冷启动执行 (超时 {timeout}s)")
        else:
            log.debug(f"开始扫描 ... (子进程, 超时 {timeout}s)")
        code, timed_out = _run_scan_subprocess(timeout)
        duration = _time.monotonic() - started

        if timed_out:
            with _lock:
                _state["last_error"] = f"scan timeout after {timeout}s"
                _state["consecutive_failures"] += 1
                _state["consecutive_timeouts"] += 1
                _state["timeouts"] += 1
                _state["last_duration"] = duration
            # 立刻发一次，不等发布线程下一次轮询 (被杀那轮的检查点已落盘)
            published = _publish_checkpoint()
            msg = (f"扫描超时 ({timeout}s) 已终止，"
                   f"{'已用检查点数据出报告' if published else '保留上一版报告'} {trading_note}")
            log.error(msg)
            return msg

        if code == EXIT_OK:
            deploy_to_r2()
            now_str = _now_cst().strftime("%Y-%m-%d %H:%M:%S")
            status = f"最近更新: {now_str} CST {trading_note}"
            log.info(f"{status} (耗时 {duration:.1f}s)")
            with _lock:
                _state["last_update"] = status
                _state["last_error"] = ""
                _state["initial_scan_done"] = True
                _state["consecutive_failures"] = 0
                _state["consecutive_timeouts"] = 0
                _state["last_duration"] = duration
            return status

        if code == EXIT_SKIPPED:
            msg = f"本轮跳过 (数据源不可达或无结果)，保留上一版报告 {trading_note}"
            log.warning(msg)
            with _lock:
                _state["last_error"] = "scan skipped: datasources unreachable"
                _state["consecutive_failures"] += 1
                _state["consecutive_timeouts"] = 0
                _state["last_duration"] = duration
                # 跳过也算跑通了一轮，避免非交易日永远卡在"首扫未完成"
                _state["initial_scan_done"] = True
            return msg

        msg = f"扫描出错 (exit={code}) {trading_note}"
        log.error(msg)
        with _lock:
            _state["last_error"] = f"scan exited with code {code}"
            _state["consecutive_failures"] += 1
            _state["last_duration"] = duration
        return msg

    except Exception as exc:
        log.error("扫描调度出错:\n%s", log_config.compact_traceback(exc, BASE_DIR))
        with _lock:
            _state["last_error"] = str(exc)
            _state["consecutive_failures"] += 1
        return f"扫描出错: {exc} {trading_note}"

    finally:
        with _lock:
            _state["is_running"] = False
            _state["running_since"] = None


# ---------------------------------------------------------------------------
# Scan loop
# ---------------------------------------------------------------------------
_stop_event = threading.Event()


_last_skip_reason = None


def _should_scan_now() -> bool:
    """首扫未完成时无条件跑；之后只在交易时段跑。

    跳过原因只在**状态变化时**打一行 —— 非交易时段每 60 秒轮询一次，
    每次都打的话一夜就是上千行纯噪音。
    """
    global _last_skip_reason
    with _lock:
        initial_done = _state["initial_scan_done"]

    reason = None
    if not initial_done:
        pass
    elif not _is_trading_day():
        reason = "非交易日"
    elif not _is_trading_window():
        reason = "非交易时段"

    if reason != _last_skip_reason:
        if reason:
            log.info(f"{reason}，暂停扫描 (恢复交易时段后自动继续)")
        elif _last_skip_reason:
            log.info("进入交易时段，恢复扫描")
        _last_skip_reason = reason

    return reason is None


def _scan_loop():
    """自循环: 跑完歇一小会再跑下一轮。

    取代原来的 APScheduler 固定间隔触发 —— 那种模式下单轮一旦超过间隔，
    下一轮要等到再下一个整点，而且会持续打印
    `maximum number of running instances reached (1)`，
    和真正的挂死长得一模一样，非常容易误判。
    """
    while not _stop_event.is_set():
        gap = SCAN_MIN_GAP_SECONDS
        try:
            if _should_scan_now():
                run_scan()
            else:
                gap = IDLE_POLL_SECONDS
        except Exception:
            log.exception("Background scan failed")
        _stop_event.wait(gap)


def _publish_loop():
    """独立的发布线程: 检查点一落盘就发布报告，不等扫描结束。

    这条线程是"报告刷新频率"的下界保证 —— 无论扫描跑多久、是否被超时
    杀掉、预算被放宽到多少，只要 fetch_data 落了新检查点，
    最多 REPORT_PUBLISH_POLL 秒之后报告就会更新。
    """
    while not _stop_event.is_set():
        try:
            _publish_checkpoint()
        except Exception:
            log.exception("Checkpoint publish failed")
        _stop_event.wait(REPORT_PUBLISH_POLL)


def _start_background_work():
    """启动扫描循环和发布循环。由 FastAPI lifespan 调用，不在 import 时执行 ——
    import 时启副作用会让多 worker 部署重复扫描，也让模块无法被安全导入。"""
    threading.Thread(target=_scan_loop, name="scan-loop", daemon=True).start()
    threading.Thread(target=_publish_loop, name="publish-loop", daemon=True).start()
    log.info(f"Scan loop started (轮次间隔 {SCAN_MIN_GAP_SECONDS}s, "
             f"空闲轮询 {IDLE_POLL_SECONDS}s), "
             f"报告发布轮询 {REPORT_PUBLISH_POLL}s")


# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------
@asynccontextmanager
async def lifespan(_app: FastAPI):
    _start_background_work()
    yield
    _stop_event.set()


app = FastAPI(title="A股历史新高雷达", lifespan=lifespan)
app.add_middleware(GZipMiddleware, minimum_size=1024)

_LOADING_PAGE = """<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>A股历史新高雷达</title>
<meta http-equiv="refresh" content="30">
<style>body{margin:0;background:#0a0a1a;display:flex;align-items:center;
justify-content:center;height:100vh;color:#8888aa;font-family:sans-serif;
font-size:1.2rem}</style></head>
<body>报告生成中，请稍候...</body></html>"""

# index.html 有 90KB+，每次请求都重读整个文件很浪费；按 mtime 缓存
_index_cache = {"mtime": None, "content": None}
_index_lock = threading.Lock()


def _read_index():
    """Return the current report HTML, or None if it hasn't been generated yet."""
    try:
        mtime = os.path.getmtime(INDEX_FILE)
    except OSError:
        return None
    with _index_lock:
        if _index_cache["mtime"] == mtime:
            return _index_cache["content"]
    try:
        with open(INDEX_FILE, "r", encoding="utf-8") as f:
            content = f.read()
    except OSError:
        return None
    with _index_lock:
        _index_cache.update({"mtime": mtime, "content": content})
    return content


@app.get("/", response_class=HTMLResponse)
async def root():
    """Serve the report HTML directly as the main page."""
    content = _read_index()
    if content is None:
        return HTMLResponse(content=_LOADING_PAGE)
    return HTMLResponse(content=content,
                        headers={"Cache-Control": "no-cache"})


@app.get("/api/status")
async def status():
    """Return scan status as JSON."""
    import time as _time
    with _lock:
        running_since = _state["running_since"]
        payload = {
            "last_update": _state["last_update"],
            "is_running": _state["is_running"],
            "last_error": _state["last_error"],
            "last_duration_sec": round(_state["last_duration"], 1),
            "consecutive_failures": _state["consecutive_failures"],
            "timeouts": _state["timeouts"],
            "consecutive_timeouts": _state["consecutive_timeouts"],
            "running_for_sec": (round(_time.monotonic() - running_since, 1)
                                if running_since else 0),
        }
    try:
        payload["report_age_sec"] = round(_time.time() - os.path.getmtime(INDEX_FILE), 1)
    except OSError:
        payload["report_age_sec"] = None
    return JSONResponse(payload)


@app.get("/healthz")
async def healthz():
    """存活探针: 报告长时间不更新即视为不健康 (交易时段内)。"""
    import time as _time
    try:
        age = _time.time() - os.path.getmtime(INDEX_FILE)
    except OSError:
        age = None
    stale = _is_trading_window() and (age is None or age > 15 * 60)
    return JSONResponse(
        {"ok": not stale, "report_age_sec": None if age is None else round(age, 1)},
        status_code=503 if stale else 200,
    )


# ---------------------------------------------------------------------------
# Launch
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=7860)
