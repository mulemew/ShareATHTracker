#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据源: 乐咕乐股 (legulegu.com)
提供: 市场活跃度/涨跌停统计 (涨跌家数、真实涨停/跌停、活跃度)
底层接口: https://legulegu.com/stockdata/market-activity
"""

from bs4 import BeautifulSoup

from datasources import session, TIMEOUT, logger

LEGU_URL = 'https://legulegu.com/stockdata/market-activity'
LEGU_HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                  '(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
}


def _parse_int(s):
    """安全解析数字字符串为 int。"""
    try:
        return int(float(s))
    except (ValueError, TypeError):
        return 0


def fetch_market_activity():
    """获取乐咕乐股市场活跃度数据 (赚钱效应分析)。

    Returns:
        dict {
            'advance': 上涨家数,
            'decline': 下跌家数,
            'flat': 平盘家数,
            'halt': 停牌家数,
            'limit_up': 涨停 (含ST),
            'limit_up_real': 真实涨停 (不含ST),
            'limit_up_st': ST涨停,
            'limit_down': 跌停 (含ST),
            'limit_down_real': 真实跌停 (不含ST),
            'limit_down_st': ST跌停,
            'activity': 活跃度百分比字符串 (如 '8.86%'),
            'stat_time': 统计时间,
        }
    """
    r = session.get(LEGU_URL, headers=LEGU_HEADERS, timeout=TIMEOUT)
    soup = BeautifulSoup(r.text, 'html.parser')

    # 解析表格
    table = soup.find('table')
    if not table:
        raise ValueError("乐咕页面未找到数据表格")

    rows = table.find_all('tr')
    # 表格结构 (每行6列):
    # row0: 上涨 | val | 下跌 | val | 平盘 | val
    # row1: 涨停 | val | 跌停 | val | 停牌 | val
    # row2: 真实涨停 | val | 真实跌停 | val
    # row3: st st*涨停 | val | st st*跌停 | val
    cells = {}
    for row in rows:
        tds = [td.text.strip() for td in row.find_all('td')]
        for i in range(0, len(tds) - 1, 2):
            cells[tds[i]] = tds[i + 1]

    # 活跃度
    activity_div = soup.find('div', class_='current-index')
    activity = ''
    if activity_div:
        text = activity_div.text.strip()
        # "活跃度：8.86%" → "8.86%"
        if '：' in text:
            activity = text.split('：', 1)[1].strip()

    # 统计日期
    stat_div = soup.find('div', class_='current-data')
    stat_time = stat_div.text.strip() if stat_div else ''

    result = {
        'advance': _parse_int(cells.get('上涨', 0)),
        'decline': _parse_int(cells.get('下跌', 0)),
        'flat': _parse_int(cells.get('平盘', 0)),
        'halt': _parse_int(cells.get('停牌', 0)),
        'limit_up': _parse_int(cells.get('涨停', 0)),
        'limit_up_real': _parse_int(cells.get('真实涨停', 0)),
        'limit_up_st': _parse_int(cells.get('st st*涨停', 0)),
        'limit_down': _parse_int(cells.get('跌停', 0)),
        'limit_down_real': _parse_int(cells.get('真实跌停', 0)),
        'limit_down_st': _parse_int(cells.get('st st*跌停', 0)),
        'activity': activity,
        'stat_time': stat_time,
    }

    logger.info(f"[LEGU] 市场活跃度: 涨{result['advance']} 跌{result['decline']} "
                f"涨停{result['limit_up']} 跌停{result['limit_down']} "
                f"活跃度{result['activity']}")
    return result


def fetch_advance_decline():
    """获取涨跌家数 (三元组格式, 兼容 aggregator 接口)。

    Returns:
        (advance, decline, flat)
    """
    data = fetch_market_activity()
    flat = data['flat'] + data['halt']  # 停牌计入 flat, 与 EM/THS 保持一致
    return (data['advance'], data['decline'], flat)
