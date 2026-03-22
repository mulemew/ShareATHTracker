#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
回补近30个交易日的情绪历史数据（通过东方财富接口）。
涨跌家数(advance/decline)无历史接口，无法回补。
运行一次即可，后续由 fetch_data.py 日常追加。
"""

import json
import os
import time
from datetime import date, timedelta

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

_DIR = os.path.dirname(os.path.abspath(__file__))
HISTORY_FILE = os.path.join(_DIR, 'sentiment_history.json')

# --- HTTP setup ---
_retry = Retry(total=2, backoff_factor=0.3, status_forcelist=[502, 503, 504],
               allowed_methods=['GET'], raise_on_status=False)
_adapter = HTTPAdapter(pool_connections=5, pool_maxsize=5, max_retries=_retry)
session = requests.Session()
session.mount("https://", _adapter)
session.mount("http://", _adapter)
HEADERS = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'}
TIMEOUT = 10


def get_trading_days(n=30):
    """Generate last n calendar days, filtering weekends.
    Not perfect (misses holidays), but EM API returns empty for non-trading days."""
    days = []
    d = date.today()
    while len(days) < n:
        d -= timedelta(days=1)
        if d.weekday() < 5:  # Mon-Fri
            days.append(d)
    return list(reversed(days))


def fetch_em_pool(pool_type, date_str):
    """Fetch pool data from Eastmoney.
    pool_type: 'ZT' (涨停), 'DT' (跌停), 'ZB' (炸板)
    Returns pool list or empty list.
    """
    url_map = {
        'ZT': f'https://push2ex.eastmoney.com/getTopicZTPool?ut=7eea3edcaed734bea9c3&dpt=wz.ztzt&Sessionl=&sort=fbt:asc&date={date_str}',
        'DT': f'https://push2ex.eastmoney.com/getTopicDTPool?ut=7eea3edcaed734bea9c3&dpt=wz.ztzt&Sessionl=&sort=fund:asc&date={date_str}',
        'ZB': f'https://push2ex.eastmoney.com/getTopicZBPool?ut=7eea3edcaed734bea9c3&dpt=wz.ztzt&Sessionl=&sort=fbt:asc&date={date_str}',
    }
    try:
        r = session.get(url_map[pool_type], timeout=TIMEOUT, headers=HEADERS)
        return (r.json().get('data') or {}).get('pool', [])
    except Exception as e:
        print(f"  [WARN] {pool_type} pool fetch failed for {date_str}: {e}")
        return []


def detect_cycle_score(limit_up, limit_down, broken_rate, consecutive_limit_up):
    """Calculate cycle score (same logic as fetch_data.py + broken_rate)."""
    score = 0

    # 涨停数量
    if limit_up < 20:
        score -= 3
    elif limit_up < 40:
        score -= 1
    elif limit_up < 70:
        score += 1
    elif limit_up < 120:
        score += 3
    else:
        score += 4

    # 炸板率
    if broken_rate > 50:
        score -= 2
    elif broken_rate > 35:
        score -= 1
    elif broken_rate < 20:
        score += 1

    # 连板数
    if consecutive_limit_up == 0:
        score -= 2
    elif consecutive_limit_up <= 3:
        score += 0
    elif consecutive_limit_up <= 8:
        score += 2
    else:
        score += 3

    # 跌停数量
    if limit_down > 30:
        score -= 2
    elif limit_down > 15:
        score -= 1
    elif limit_down < 5:
        score += 1

    return score


def score_to_phase(score):
    if score >= 7:
        return '高潮'
    elif score >= 2:
        return '回暖'
    elif score >= -3:
        return '退潮'
    else:
        return '冰点'


def main():
    # Load existing history
    history = []
    if os.path.exists(HISTORY_FILE):
        try:
            with open(HISTORY_FILE, 'r', encoding='utf-8') as f:
                history = json.load(f)
        except Exception:
            history = []

    existing_dates = {e['date'] for e in history}
    trading_days = get_trading_days(30)

    print(f"Backfilling sentiment history for {len(trading_days)} candidate days...")
    print(f"Existing records: {len(existing_dates)}")

    new_count = 0
    for d in trading_days:
        date_str = d.strftime('%Y%m%d')
        date_iso = d.strftime('%Y-%m-%d')

        if date_iso in existing_dates:
            # Check if existing record has cycle_score, if not, recalculate
            rec = next((e for e in history if e['date'] == date_iso), None)
            if rec and 'cycle_score' in rec and 'broken_rate' in rec:
                print(f"  {date_iso}: already exists with score, skipping")
                continue
            elif rec:
                print(f"  {date_iso}: exists but missing fields, will update")
            else:
                continue

        print(f"  {date_iso}: fetching...", end=' ')

        # Fetch pools
        zt_pool = fetch_em_pool('ZT', date_str)
        dt_pool = fetch_em_pool('DT', date_str)
        zb_pool = fetch_em_pool('ZB', date_str)

        limit_up = len(zt_pool)
        limit_down = len(dt_pool)
        broken_limit_up = len(zb_pool)

        # Skip if all zero (non-trading day / holiday)
        if limit_up == 0 and limit_down == 0:
            print("empty (non-trading day), skipping")
            time.sleep(0.2)
            continue

        consecutive_limit_up = len([s for s in zt_pool if s.get('zbc', 0) >= 2])
        total_attempted = limit_up + broken_limit_up
        broken_rate = round(broken_limit_up / total_attempted * 100, 1) if total_attempted > 0 else 0

        score = detect_cycle_score(limit_up, limit_down, broken_rate, consecutive_limit_up)
        phase = score_to_phase(score)

        print(f"涨停={limit_up} 跌停={limit_down} 炸板={broken_limit_up}({broken_rate}%) "
              f"连板={consecutive_limit_up} score={score} phase={phase}")

        entry = {
            'date': date_iso,
            'cycle_phase': phase,
            'cycle_score': score,
            'limit_up': limit_up,
            'limit_down': limit_down,
            'broken_limit_up': broken_limit_up,
            'broken_rate': broken_rate,
            'consecutive_limit_up': consecutive_limit_up,
        }

        # Update or append
        if date_iso in existing_dates:
            history = [e if e['date'] != date_iso else {**e, **entry} for e in history]
        else:
            history.append(entry)
            existing_dates.add(date_iso)

        new_count += 1
        time.sleep(0.3)  # Rate limit

    # Sort by date, keep last 60
    history.sort(key=lambda x: x['date'])
    history = history[-60:]

    with open(HISTORY_FILE, 'w', encoding='utf-8') as f:
        json.dump(history, f, ensure_ascii=False, indent=2)

    print(f"\nDone! Added/updated {new_count} records. Total: {len(history)} records.")
    print(f"Saved to {HISTORY_FILE}")


if __name__ == '__main__':
    main()
