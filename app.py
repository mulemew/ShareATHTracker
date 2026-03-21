#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
A股历史新高雷达 - Hugging Face Spaces (FastAPI) 入口
自动定时扫描A股全市场，找出创历史新高的股票并生成可视化报告。
"""

import os
import sys
import subprocess
import threading
import traceback
import logging
import requests as req_lib
from datetime import datetime, timezone, timedelta

import uvicorn
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse
from apscheduler.schedulers.background import BackgroundScheduler

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
CST = timezone(timedelta(hours=8))
SCAN_INTERVAL_SECONDS = 60
KEEP_ALIVE_URL = "https://huggingface.co/spaces/kuailedubage/AShareATHTracker"
KEEP_ALIVE_INTERVAL_SECONDS = 300

# EdgeOne Pages deployment config
EDGEONE_TOKEN = "REDACTED"
EDGEONE_PROJECT = "ashare-ath-tracker"
EDGEONE_PROJECT_ID = "pages-m1g8jexzh8rt"
EDGEONE_API = "https://pages-api.edgeone.ai/v1"

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
INDEX_FILE = os.path.join(BASE_DIR, "index.html")
CACHE_FILE = os.path.join(BASE_DIR, "historical_highs.json")
RESULT_FILE = os.path.join(BASE_DIR, "new_high_stocks.json")

if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("app")

# ---------------------------------------------------------------------------
# Shared state
# ---------------------------------------------------------------------------
_lock = threading.Lock()
_state = {
    "last_update": "尚未更新",
    "is_running": False,
    "last_error": "",
    "initial_scan_done": False,
}


def _now_cst() -> datetime:
    return datetime.now(CST)


_trading_day_cache = {"date": "", "is_trading": False}


def _is_trading_day() -> bool:
    """Check if today is an A-share trading day using Eastmoney index data.
    Result is cached per calendar day to avoid repeated API calls."""
    today_str = _now_cst().strftime("%Y-%m-%d")
    if _trading_day_cache["date"] == today_str:
        return _trading_day_cache["is_trading"]

    # Quick weekend check
    if _now_cst().weekday() >= 5:
        _trading_day_cache.update({"date": today_str, "is_trading": False})
        return False

    try:
        url = ("https://push2his.eastmoney.com/api/qt/stock/kline/get"
               "?secid=1.000001&fields1=f1&fields2=f51&klt=101&fqt=0"
               "&end=20991231&lmt=1")
        r = req_lib.get(url, timeout=10)
        last_trade_date = r.json()["data"]["klines"][-1].split(",")[0]
        is_trading = (last_trade_date == today_str)
    except Exception as e:
        log.warning(f"Trading day check failed: {e}, assuming yes")
        is_trading = True

    _trading_day_cache.update({"date": today_str, "is_trading": is_trading})
    return is_trading


def _is_trading_window() -> bool:
    if not _is_trading_day():
        return False
    t = _now_cst().time()
    from datetime import time as dt_time
    return dt_time(9, 15) <= t <= dt_time(15, 0)


# ---------------------------------------------------------------------------
# EdgeOne Pages deployment
# ---------------------------------------------------------------------------
def deploy_to_edgeone():
    """Deploy index.html to EdgeOne Pages. Non-blocking — errors are logged but
    do not affect the scan pipeline."""
    if not os.path.exists(INDEX_FILE):
        log.warning("EdgeOne deploy skipped: index.html not found")
        return
    try:
        deploy_dir = os.path.join(BASE_DIR, "_edgeone_deploy")
        os.makedirs(deploy_dir, exist_ok=True)
        # Copy index.html to a clean deploy directory
        import shutil
        shutil.copy2(INDEX_FILE, os.path.join(deploy_dir, "index.html"))

        result = subprocess.run(
            ["edgeone", "pages", "deploy", deploy_dir,
             "-n", EDGEONE_PROJECT, "-t", EDGEONE_TOKEN],
            capture_output=True, text=True, timeout=120,
        )
        if result.returncode == 0:
            # Extract deploy URL from output
            for line in result.stdout.splitlines():
                if line.startswith("EDGEONE_DEPLOY_URL="):
                    url = line.split("=", 1)[1]
                    log.info(f"EdgeOne Pages deployed: {url}")
                    break
            else:
                log.info("EdgeOne Pages deploy succeeded")

            # Disable access protection (deployment re-enables it each time)
            try:
                resp = req_lib.post(EDGEONE_API, json={
                    "Action": "ModifyPagesProject",
                    "ProjectId": EDGEONE_PROJECT_ID,
                    "AccessControl": {"Switch": "off"},
                }, headers={
                    "Content-Type": "application/json",
                    "Authorization": f"Bearer {EDGEONE_TOKEN}",
                }, timeout=15)
                log.info(f"EdgeOne access control disabled: {resp.json().get('Code', '?')}")
            except Exception as e2:
                log.warning(f"EdgeOne disable access control failed: {e2}")
        else:
            log.error(f"EdgeOne deploy failed (rc={result.returncode}): "
                       f"{result.stderr or result.stdout}")
    except Exception as e:
        log.error(f"EdgeOne deploy error: {e}")


# ---------------------------------------------------------------------------
# Core scan pipeline
# ---------------------------------------------------------------------------
def run_scan() -> str:
    with _lock:
        if _state["is_running"]:
            return "扫描正在进行中"
        _state["is_running"] = True

    trading_note = ""
    if not _is_trading_window():
        trading_note = "（当前非交易时段，数据可能为上一交易日）"

    try:
        log.info("开始扫描 ...")
        import fetch_data
        import generate_report

        fetch_data.main()
        generate_report.main()

        # Deploy to EdgeOne Pages
        deploy_to_edgeone()

        now_str = _now_cst().strftime("%Y-%m-%d %H:%M:%S")
        status = f"最近更新: {now_str} CST {trading_note}"
        log.info(status)

        with _lock:
            _state["last_update"] = status
            _state["last_error"] = ""
            _state["initial_scan_done"] = True
        return status

    except Exception as exc:
        tb = traceback.format_exc()
        log.error("扫描出错:\n%s", tb)
        err_msg = f"扫描出错: {exc} {trading_note}"
        with _lock:
            _state["last_error"] = str(exc)
        return err_msg

    finally:
        with _lock:
            _state["is_running"] = False


# ---------------------------------------------------------------------------
# Background scheduler
# ---------------------------------------------------------------------------
scheduler = BackgroundScheduler(daemon=True)


def _scheduled_scan():
    with _lock:
        initial_done = _state["initial_scan_done"]
    if not _is_trading_window() and initial_done:
        log.info("非交易时段，跳过扫描")
        return
    if not initial_done:
        log.info("首次扫描尚未完成，继续执行")
    try:
        run_scan()
    except Exception:
        log.exception("Background scan failed")


scheduler.add_job(
    _scheduled_scan,
    "interval",
    seconds=SCAN_INTERVAL_SECONDS,
    id="periodic_scan",
    max_instances=1,
    coalesce=True,
)


def _keep_alive():
    try:
        r = req_lib.get(KEEP_ALIVE_URL, timeout=15)
        log.info(f"Keep-alive ping: {r.status_code}")
    except Exception as e:
        log.warning(f"Keep-alive ping failed: {e}")


scheduler.add_job(
    _keep_alive,
    "interval",
    seconds=KEEP_ALIVE_INTERVAL_SECONDS,
    id="keep_alive",
    max_instances=1,
    coalesce=True,
)

# ---------------------------------------------------------------------------
# Initial scan
# ---------------------------------------------------------------------------
def _initial_scan():
    log.info("Running initial scan on startup ...")
    run_scan()
    log.info("Initial scan complete.")


threading.Thread(target=_initial_scan, daemon=True).start()
scheduler.start()

# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------
app = FastAPI(title="A股历史新高雷达")

_LOADING_PAGE = """<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>A股历史新高雷达</title>
<style>body{margin:0;background:#0a0a1a;display:flex;align-items:center;
justify-content:center;height:100vh;color:#8888aa;font-family:sans-serif;
font-size:1.2rem}</style></head>
<body>报告生成中，请稍候刷新页面...</body></html>"""


@app.get("/", response_class=HTMLResponse)
async def root():
    """Serve the report HTML directly as the main page."""
    if os.path.exists(INDEX_FILE):
        with open(INDEX_FILE, "r", encoding="utf-8") as f:
            return HTMLResponse(content=f.read())
    return HTMLResponse(content=_LOADING_PAGE)


@app.get("/api/status")
async def status():
    """Return scan status as JSON."""
    with _lock:
        return JSONResponse({
            "last_update": _state["last_update"],
            "is_running": _state["is_running"],
            "last_error": _state["last_error"],
        })


# ---------------------------------------------------------------------------
# Launch
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=7860)
