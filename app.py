#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
A股历史新高雷达 - Hugging Face Spaces (Gradio) 入口
自动定时扫描A股全市场，找出创历史新高的股票并生成可视化报告。
"""

import gradio as gr
import os
import sys
import html
import threading
import traceback
import logging
import requests
from datetime import datetime, timezone, timedelta

from apscheduler.schedulers.background import BackgroundScheduler

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
CST = timezone(timedelta(hours=8))
SCAN_INTERVAL_SECONDS = 60
KEEP_ALIVE_URL = "https://huggingface.co/spaces/kuailedubage/AShareATHTracker"
KEEP_ALIVE_INTERVAL_SECONDS = 300  # 5 minutes, enough to prevent sleep

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
INDEX_FILE = os.path.join(BASE_DIR, "index.html")
RESULT_FILE = os.path.join(BASE_DIR, "new_high_stocks.json")

# Ensure our directory is on sys.path so we can import the helper modules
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
# Shared state (guarded by a lock)
# ---------------------------------------------------------------------------
_lock = threading.Lock()
_state = {
    "last_update": "尚未更新",
    "is_running": False,
    "last_error": "",
    "report_html_cache": "",       # cached rendered HTML
    "report_mtime": 0,             # index.html modification time when cache was built
}


def _now_cst() -> datetime:
    return datetime.now(CST)


def _is_trading_window() -> bool:
    """Return True if current CST time is within A-share extended session
    (09:15 - 15:00 on weekdays)."""
    now = _now_cst()
    if now.weekday() >= 5:  # Saturday / Sunday
        return False
    t = now.time()
    from datetime import time as dt_time
    return dt_time(9, 15) <= t <= dt_time(15, 0)


# ---------------------------------------------------------------------------
# Core scan pipeline
# ---------------------------------------------------------------------------
def run_scan() -> str:
    """Execute fetch_data.main() then generate_report.main().

    Returns a human-readable status string.
    """
    with _lock:
        if _state["is_running"]:
            return "⏳ 扫描正在进行中，请稍候..."
        _state["is_running"] = True

    trading_note = ""
    if not _is_trading_window():
        trading_note = "（当前非交易时段，数据可能为上一交易日）"

    try:
        log.info("开始扫描 ...")

        # Import fresh each time so module-level caches are reusable across
        # calls but we don't need importlib.reload.
        import fetch_data
        import generate_report

        fetch_data.main()
        generate_report.main()

        now_str = _now_cst().strftime("%Y-%m-%d %H:%M:%S")
        status = f"✅ 最近更新: {now_str} CST {trading_note}"
        log.info(status)

        with _lock:
            _state["last_update"] = status
            _state["last_error"] = ""
        return status

    except Exception as exc:
        tb = traceback.format_exc()
        log.error("扫描出错:\n%s", tb)
        err_msg = f"❌ 扫描出错: {exc} {trading_note}"
        with _lock:
            _state["last_error"] = str(exc)
        return err_msg

    finally:
        with _lock:
            _state["is_running"] = False


# ---------------------------------------------------------------------------
# Report rendering helpers
# ---------------------------------------------------------------------------
_IFRAME_TEMPLATE = (
    '<iframe srcdoc="{srcdoc}" '
    'style="width:100%;height:80vh;border:none;background:#0a0a1a;" '
    'sandbox="allow-scripts allow-same-origin allow-popups" '
    'loading="lazy"></iframe>'
)

_PLACEHOLDER_HTML = (
    '<div style="display:flex;align-items:center;justify-content:center;'
    "height:60vh;background:#0a0a1a;color:#8888aa;font-size:1.2rem;"
    'font-family:sans-serif;">'
    "{msg}</div>"
)


def get_report_html() -> str:
    """Return an HTML string to embed the generated report via iframe srcdoc.
    Uses a cache to avoid re-reading and re-escaping the ~60KB file on every call.
    """
    if not os.path.exists(INDEX_FILE):
        return _PLACEHOLDER_HTML.format(msg="报告尚未生成，请点击「刷新数据」")

    try:
        mtime = os.path.getmtime(INDEX_FILE)
    except OSError:
        mtime = 0

    # Return cached version if file hasn't changed
    with _lock:
        if _state["report_html_cache"] and _state["report_mtime"] == mtime:
            return _state["report_html_cache"]

    try:
        with open(INDEX_FILE, "r", encoding="utf-8") as fh:
            content = fh.read()
    except Exception as exc:
        return _PLACEHOLDER_HTML.format(msg=f"读取报告失败: {exc}")

    if not content.strip():
        return _PLACEHOLDER_HTML.format(msg="报告文件为空")

    # Escape content for safe embedding inside srcdoc="..."
    escaped = html.escape(content, quote=True)
    result = _IFRAME_TEMPLATE.format(srcdoc=escaped)

    with _lock:
        _state["report_html_cache"] = result
        _state["report_mtime"] = mtime

    return result


# ---------------------------------------------------------------------------
# Gradio callbacks
# ---------------------------------------------------------------------------
def refresh_callback():
    """Triggered by the refresh button."""
    status = run_scan()
    report = get_report_html()
    return status, report


def load_current():
    """Return current status + whatever report exists on disk (if any)."""
    with _lock:
        status = _state["last_update"]
    report = get_report_html()
    return status, report


# ---------------------------------------------------------------------------
# Background scheduler
# ---------------------------------------------------------------------------
scheduler = BackgroundScheduler(daemon=True)


def _scheduled_scan():
    """Wrapper called by APScheduler."""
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
    """Ping own Space URL to prevent HF free-tier sleep."""
    try:
        r = requests.get(KEEP_ALIVE_URL, timeout=15)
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
# Initial scan (runs once at startup in a background thread)
# ---------------------------------------------------------------------------
def _initial_scan():
    log.info("Running initial scan on startup ...")
    run_scan()
    log.info("Initial scan complete.")


threading.Thread(target=_initial_scan, daemon=True).start()

# Start the periodic scheduler after the initial scan thread is kicked off
scheduler.start()

# ---------------------------------------------------------------------------
# Build Gradio UI
# ---------------------------------------------------------------------------
with gr.Blocks(
    title="A股历史新高雷达",
    theme=gr.themes.Base(),
    css="""
    #report-frame { min-height: 80vh; }
    .gradio-container { max-width: 100% !important; padding: 0.5rem !important; }
    """,
) as demo:
    gr.Markdown(
        "## A股历史新高雷达\n"
        "实时扫描A股全市场，发现创历史新高的股票。每 1 分钟自动刷新。"
    )

    with gr.Row():
        status_box = gr.Textbox(
            value="正在初始化，首次扫描可能需要数分钟...",
            label="状态",
            interactive=False,
            scale=4,
        )
        refresh_btn = gr.Button("刷新数据", variant="primary", scale=1)
        auto_refresh = gr.Timer(value=60)

    report_html = gr.HTML(
        value=_PLACEHOLDER_HTML.format(msg="正在加载，请稍候..."),
        elem_id="report-frame",
    )

    # Wire up the refresh button
    refresh_btn.click(
        fn=refresh_callback,
        inputs=[],
        outputs=[status_box, report_html],
    )

    # Auto-refresh display every 60 seconds (shows latest data without re-scanning)
    auto_refresh.tick(
        fn=load_current,
        inputs=[],
        outputs=[status_box, report_html],
    )

    # On page load, show whatever is already available
    demo.load(
        fn=load_current,
        inputs=[],
        outputs=[status_box, report_html],
    )

# ---------------------------------------------------------------------------
# Launch
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    demo.launch(server_name="0.0.0.0", server_port=7860)
