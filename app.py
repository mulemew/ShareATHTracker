#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
A股历史新高雷达 - Hugging Face Spaces (FastAPI) 入口
自动定时扫描A股全市场，找出创历史新高的股票并生成可视化报告。
"""

import os
import sys
import hashlib
import hmac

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

# Cloudflare R2 deployment config
R2_ENDPOINT = "https://REDACTED.r2.cloudflarestorage.com"
R2_BUCKET = "ashare-ath-tracker"
R2_ACCESS_KEY = "REDACTED"
R2_SECRET_KEY = "REDACTED"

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
    """Check if today is an A-share trading day using Eastmoney/Tencent index data.
    Result is cached per calendar day to avoid repeated API calls."""
    today_str = _now_cst().strftime("%Y-%m-%d")
    if _trading_day_cache["date"] == today_str and _trading_day_cache["is_trading"]:
        # 只缓存"是交易日"的结果；"非交易日"不缓存，下次重新判断
        # 避免开盘前误判False后整天不再检查
        return True

    # Quick weekend check
    if _now_cst().weekday() >= 5:
        _trading_day_cache.update({"date": today_str, "is_trading": False})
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
            url = f'https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=sh000001,day,,,1,qfq'
            r = req_lib.get(url, timeout=10)
            data = _json.loads(r.text)
            stock_data = (data.get('data') or {}).get('sh000001', {})
            klines = stock_data.get('qfqday') or stock_data.get('day')
            if klines and len(klines) > 0:
                last_trade_date = klines[-1][0]
                is_trading = (last_trade_date == today_str)
                log.info(f"Trading day check (Tencent fallback): last={last_trade_date}, is_trading={is_trading}")
        except Exception as e2:
            log.warning(f"Trading day check (Tencent fallback) also failed: {e2}")

    if is_trading is None:
        # 接口都不通时，工作日默认当交易日（宁可多跑一次也不漏扫）
        weekday = _now_cst().weekday()
        fallback = weekday < 5  # 周一~周五
        log.warning(f"Trading day check failed on all sources, "
                    f"fallback to weekday check: {'交易日' if fallback else '周末'}")
        is_trading = fallback

    _trading_day_cache.update({"date": today_str, "is_trading": is_trading})
    return is_trading


def _is_trading_window() -> bool:
    if not _is_trading_day():
        return False
    t = _now_cst().time()
    from datetime import time as dt_time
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

        # Deploy to Cloudflare R2
        deploy_to_r2()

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
    if initial_done and not _is_trading_day():
        log.info("非交易日，跳过扫描")
        return
    if initial_done and not _is_trading_window():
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
