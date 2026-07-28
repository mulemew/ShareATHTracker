#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
从 new_high_stocks.json 读取数据，注入 output_report.html 模板，生成 index.html
"""

import json
import re
import os
import logging
from datetime import datetime, timezone, timedelta

logger = logging.getLogger('generate_report')

TEMPLATE_FILE = os.path.join(os.path.dirname(__file__), 'output_report.html')
DATA_FILE = os.path.join(os.path.dirname(__file__), 'new_high_stocks.json')
SENTIMENT_FILE = os.path.join(os.path.dirname(__file__), 'market_sentiment.json')
BOARD_RANKS_FILE = os.path.join(os.path.dirname(__file__), 'board_ranks.json')
INDUSTRY_CHG_FILE = os.path.join(os.path.dirname(__file__), 'industry_chg.json')
SENTIMENT_HISTORY_FILE = os.path.join(os.path.dirname(__file__), 'sentiment_history.json')
OUTPUT_FILE = os.path.join(os.path.dirname(__file__), 'index.html')


def _write_atomic(path, text):
    """先写临时文件再 os.replace —— 读者要么看到旧版本要么看到新版本，不会看到半截。"""
    import tempfile
    directory = os.path.dirname(os.path.abspath(path))
    fd, tmp_path = tempfile.mkstemp(dir=directory, suffix='.tmp')
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as f:
            f.write(text)
        os.replace(tmp_path, path)
    except Exception:
        if os.path.exists(tmp_path):
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
        raise


def main():
    # Read data
    with open(DATA_FILE, 'r', encoding='utf-8') as f:
        stocks = json.load(f)

    if not stocks:
        logger.info("数据文件为空, 生成空报告")

    # Read sentiment data
    sentiment = {}
    if os.path.exists(SENTIMENT_FILE):
        with open(SENTIMENT_FILE, 'r', encoding='utf-8') as f:
            sentiment = json.load(f)

    # Read template
    with open(TEMPLATE_FILE, 'r', encoding='utf-8') as f:
        html = f.read()

    # 1. Replace DATA array (between placeholder markers)
    data_json = json.dumps(stocks, ensure_ascii=False, separators=(',', ':'))
    # Escape </ sequences to prevent premature </script> tag closure in HTML
    data_json = data_json.replace('</', '<\\/')
    html = html.replace(
        '/*__DATA__*/[]/*__DATA_END__*/',
        f'/*__DATA__*/{data_json}/*__DATA_END__*/',
    )

    # 1b. Replace SENTIMENT object
    sentiment_json = json.dumps(sentiment, ensure_ascii=False, separators=(',', ':'))
    sentiment_json = sentiment_json.replace('</', '<\\/')
    html = html.replace(
        '/*__SENTIMENT__*/{}/*__SENTIMENT_END__*/',
        f'/*__SENTIMENT__*/{sentiment_json}/*__SENTIMENT_END__*/',
    )

    # 1c. Replace BOARD_RANKS object (concept board rankings for treemap)
    board_ranks = {}
    if os.path.exists(BOARD_RANKS_FILE):
        with open(BOARD_RANKS_FILE, 'r', encoding='utf-8') as f:
            board_ranks = json.load(f)
    board_ranks_json = json.dumps(board_ranks, ensure_ascii=False, separators=(',', ':'))
    board_ranks_json = board_ranks_json.replace('</', '<\\/')
    html = html.replace(
        '/*__BOARD_RANKS__*/{}/*__BOARD_RANKS_END__*/',
        f'/*__BOARD_RANKS__*/{board_ranks_json}/*__BOARD_RANKS_END__*/',
    )

    # 1d. Replace INDUSTRY_CHG object (industry index changes)
    industry_chg = {}
    if os.path.exists(INDUSTRY_CHG_FILE):
        with open(INDUSTRY_CHG_FILE, 'r', encoding='utf-8') as f:
            industry_chg = json.load(f)
    industry_chg_json = json.dumps(industry_chg, ensure_ascii=False, separators=(',', ':'))
    industry_chg_json = industry_chg_json.replace('</', '<\\/')
    html = html.replace(
        '/*__INDUSTRY_CHG__*/{}/*__INDUSTRY_CHG_END__*/',
        f'/*__INDUSTRY_CHG__*/{industry_chg_json}/*__INDUSTRY_CHG_END__*/',
    )

    # 1e. Replace SENTIMENT_HISTORY array
    sentiment_history = []
    if os.path.exists(SENTIMENT_HISTORY_FILE):
        with open(SENTIMENT_HISTORY_FILE, 'r', encoding='utf-8') as f:
            sentiment_history = json.load(f)
    sh_json = json.dumps(sentiment_history, ensure_ascii=False, separators=(',', ':'))
    sh_json = sh_json.replace('</', '<\\/')
    html = html.replace(
        '/*__SENTIMENT_HISTORY__*/[]/*__SENTIMENT_HISTORY_END__*/',
        f'/*__SENTIMENT_HISTORY__*/{sh_json}/*__SENTIMENT_HISTORY_END__*/',
    )

    # 2. Update date/time in title and hero section
    CST = timezone(timedelta(hours=8))
    now = datetime.now(CST)
    today = now.strftime('%Y-%m-%d')
    today_dot_time = now.strftime('%Y.%m.%d %H:%M:%S')

    # <title>A股历史新高雷达 | 2026-03-18</title>
    html = re.sub(
        r'(<title>A股历史新高雷达 \| )\d{4}-\d{2}-\d{2}(</title>)',
        rf'\g<1>{today}\2',
        html,
    )
    # Hero date line: 2026.03.18 · NEON NOIR EDITION → 2026.03.20 15:30:45 · NEON NOIR EDITION
    html = re.sub(
        r'\d{4}\.\d{2}\.\d{2}[\d: ]*( · NEON NOIR EDITION)',
        rf'{today_dot_time}\1',
        html,
    )

    # Write output — 原子替换。扫描跑在独立子进程里，Web 进程随时可能读这个文件，
    # 直接覆盖写会让请求读到写了一半的 HTML。
    _write_atomic(OUTPUT_FILE, html)

    logger.info(f"报告生成完成: {OUTPUT_FILE}, {len(stocks)}只股票, 日期={today}")


if __name__ == '__main__':
    main()
