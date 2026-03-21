#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
从 new_high_stocks.json 读取数据，注入 output_report.html 模板，生成 index.html
"""

import json
import re
import os
from datetime import datetime, timezone, timedelta

TEMPLATE_FILE = os.path.join(os.path.dirname(__file__), 'output_report.html')
DATA_FILE = os.path.join(os.path.dirname(__file__), 'new_high_stocks.json')
SENTIMENT_FILE = os.path.join(os.path.dirname(__file__), 'market_sentiment.json')
BOARD_RANKS_FILE = os.path.join(os.path.dirname(__file__), 'board_ranks.json')
OUTPUT_FILE = os.path.join(os.path.dirname(__file__), 'index.html')


def main():
    # Read data
    with open(DATA_FILE, 'r', encoding='utf-8') as f:
        stocks = json.load(f)

    if not stocks:
        print("No stocks in data file, generating empty report.")

    # Read sentiment data
    sentiment = {}
    if os.path.exists(SENTIMENT_FILE):
        with open(SENTIMENT_FILE, 'r', encoding='utf-8') as f:
            sentiment = json.load(f)

    # Read template
    with open(TEMPLATE_FILE, 'r', encoding='utf-8') as f:
        html = f.read()

    # 1. Replace DATA array
    #    Match: const DATA=[...]; (the entire array, which may span multiple lines)
    data_json = json.dumps(stocks, ensure_ascii=False, separators=(',', ':'))
    # Escape </ sequences to prevent premature </script> tag closure in HTML
    data_json = data_json.replace('</', '<\\/')
    # Use lambda replacement to avoid re.sub interpreting backslash sequences
    # (e.g. \n in JSON strings would otherwise become literal newlines)
    replacement = f'const DATA={data_json};'
    html = re.sub(
        r'const DATA=\[.*?\];',
        lambda m: replacement,
        html,
        count=1,
        flags=re.DOTALL,
    )

    # 1b. Replace SENTIMENT object
    sentiment_json = json.dumps(sentiment, ensure_ascii=False, separators=(',', ':'))
    sentiment_json = sentiment_json.replace('</', '<\\/')
    sentiment_replacement = f'const SENTIMENT={sentiment_json};'
    html = re.sub(
        r'const SENTIMENT=\{.*?\};',
        lambda m: sentiment_replacement,
        html,
        count=1,
        flags=re.DOTALL,
    )

    # 1c. Replace BOARD_RANKS object (concept board rankings for treemap)
    board_ranks = {}
    if os.path.exists(BOARD_RANKS_FILE):
        with open(BOARD_RANKS_FILE, 'r', encoding='utf-8') as f:
            board_ranks = json.load(f)
    board_ranks_json = json.dumps(board_ranks, ensure_ascii=False, separators=(',', ':'))
    board_ranks_json = board_ranks_json.replace('</', '<\\/')
    board_ranks_replacement = f'const BOARD_RANKS={board_ranks_json};'
    html = re.sub(
        r'const BOARD_RANKS=\{.*?\};',
        lambda m: board_ranks_replacement,
        html,
        count=1,
        flags=re.DOTALL,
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

    # Write output
    with open(OUTPUT_FILE, 'w', encoding='utf-8') as f:
        f.write(html)

    print(f"Generated {OUTPUT_FILE} with {len(stocks)} stocks, date={today}")


if __name__ == '__main__':
    main()
