#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
生成 100 只模拟创历史新高股票的 mock 数据，用于前端报告本地测试。
用法: python mock_data.py
生成文件: new_high_stocks.json, market_sentiment.json, board_ranks.json,
          industry_chg.json, sentiment_history.json
然后执行 python generate_report.py 即可生成 index.html 预览。
"""

import json
import os
import random
from datetime import datetime, timedelta

_DIR = os.path.dirname(os.path.abspath(__file__))
random.seed(42)

BOARDS = ['主板', '创业板', '科创板', '北交所']
INDUSTRIES = [
    '半导体', '光伏设备', '消费电子', '汽车零部件', '医疗器械',
    '白酒', '银行', '证券', '软件开发', '通信设备',
    '电池', '军工电子', '化学制药', '游戏', '互联网服务',
    '航空装备', '稀有金属', '工程机械', '农牧饲渔', '房地产开发',
]
CONCEPTS_POOL = [
    '人工智能', '机器人', '华为概念', '新能源车', '光刻机',
    '芯片', 'CPO', '存储芯片', '固态电池', '算力',
    '低空经济', '卫星导航', '数据要素', '车路云', '钙钛矿',
    '脑机接口', '量子计算', 'AIGC', '碳中和', '虚拟电厂',
    '特斯拉', '苹果概念', '减肥药', '中药', '创新药',
    '一带一路', '国企改革', '专精特新', '新型工业化', '数字经济',
]
NAMES_POOL = [
    '科创信息', '智芯微电', '华鑫光电', '锐捷网络', '中科曙光',
    '三安光电', '天合光能', '隆基绿能', '宁德时代', '比亚迪',
    '迈瑞医疗', '恒瑞医药', '贵州茅台', '五粮液', '招商银行',
    '中信证券', '科大讯飞', '寒武纪', '金山办公', '中微公司',
    '通威股份', '阳光电源', '汇川技术', '先导智能', '北方华创',
    '中芯国际', '长电科技', '韦尔股份', '圣邦股份', '卓胜微',
    '药明康德', '爱尔眼科', '智飞生物', '片仔癀', '东方财富',
    '同花顺', '万华化学', '海螺水泥', '紫金矿业', '赣锋锂业',
    '三花智控', '拓普集团', '福耀玻璃', '华域汽车', '德赛西威',
    '传音控股', '歌尔股份', '立讯精密', '蓝思科技', '鹏鼎控股',
    '盛新锂能', '天齐锂业', '华友钴业', '洛阳钼业', '北方稀土',
    '三一重工', '中联重科', '徐工机械', '柳工', '山推股份',
    '牧原股份', '温氏股份', '海大集团', '新希望', '正邦科技',
    '万科A', '保利发展', '金地集团', '招商蛇口', '中国建筑',
    '中航光电', '航发动力', '西部超导', '中直股份', '洪都航空',
    '国防军工A', '星网宇达', '中科星图', '航天电子', '航天发展',
    '浪潮信息', '中科创达', '虹软科技', '万兴科技', '格灵深瞳',
    '用友网络', '广联达', '恒生电子', '中望软件', '金蝶国际',
    '中兴通讯', '烽火通信', '亿联网络', '光迅科技', '新易盛',
    '天孚通信', '中际旭创', '源杰科技', '太辰光', '博创科技',
]

def gen_code(i):
    r = random.random()
    if r < 0.4:
        return f'{600000 + i:06d}'
    elif r < 0.7:
        return f'{300000 + i:06d}'
    elif r < 0.9:
        return f'{1 + i:06d}'
    else:
        return f'{688000 + i:06d}'

def gen_stocks(n=100):
    stocks = []
    today = datetime.now()

    for i in range(n):
        code = gen_code(i)
        prefix = 'sh' if code.startswith('6') else 'sz'
        name = NAMES_POOL[i % len(NAMES_POOL)]
        board = random.choice(BOARDS)
        industry = random.choice(INDUSTRIES)

        # 价格体系
        base_price = round(random.uniform(5, 200), 2)
        change_pct = round(random.uniform(-3, 10), 2)
        now_price = round(base_price * (1 + change_pct / 100), 2)
        today_high = round(now_price * random.uniform(1.0, 1.05), 2)
        prev_ath = round(today_high * random.uniform(0.90, 0.999), 2)
        close_yesterday = round(now_price / (1 + change_pct / 100), 2)
        today_low = round(now_price * random.uniform(0.95, 1.0), 2)
        today_open = round(random.uniform(today_low, today_high), 2)

        # 日期
        days_back = random.randint(1, 500)
        prev_ath_date = (today - timedelta(days=days_back)).strftime('%Y-%m-%d')
        ipo_days = random.randint(365, 5000)
        ipo_date = (today - timedelta(days=ipo_days)).strftime('%Y-%m-%d')

        # 指标
        consecutive = random.randint(1, 15)
        true_consec = random.randint(1, min(consecutive, 10))
        pullback = round(random.uniform(0, 5), 2)
        strength = round(random.uniform(15, 95), 1)
        ma5_dev = round(random.uniform(-2, 8), 2)
        ma20_dev = round(random.uniform(-3, 15), 2)
        vol_ratio = round(random.uniform(0.5, 5.0), 2)
        gain_924 = round(random.uniform(-10, 300), 2)
        gain_low = round(random.uniform(50, 5000), 2)
        turnover = round(random.uniform(0.5, 25), 2)
        market_cap = round(random.uniform(20, 5000), 0)
        float_cap = round(market_cap * random.uniform(0.3, 0.9), 0)

        # 概念
        n_concepts = random.randint(2, 6)
        concepts = random.sample(CONCEPTS_POOL, n_concepts)
        driving = concepts[0]
        concept_codes = [f'885{random.randint(100,999)}' for _ in concepts]
        concept_chgs = [str(round(random.uniform(-3, 5), 2)) for _ in concepts]

        # 人气
        em_rank = random.randint(0, 100)
        ths_rank = random.randint(0, 100)
        xq_rank = random.randint(0, 50)

        stocks.append({
            'code': code,
            'prefix': prefix,
            'name': name,
            'board': board,
            'industry': industry,
            'concept': '/'.join(concepts),
            'concept_codes': '/'.join(concept_codes),
            'concept_board_chg': '/'.join(concept_chgs),
            'driving_concept': driving,
            'driving_concept_rank': random.randint(1, 50),
            'today_high': today_high,
            'now_price': now_price,
            'close_yesterday': close_yesterday,
            'open': today_open,
            'low': today_low,
            'prev_ath': prev_ath,
            'prev_ath_date': prev_ath_date,
            'change_pct': change_pct,
            'pullback_pct': pullback,
            'strength_score': strength,
            'consecutive_new_high_days': consecutive,
            'true_consecutive_ath_days': true_consec,
            'longest_daily_higher_high': max(consecutive, random.randint(consecutive, consecutive + 5)),
            'days_since_prev_ath': days_back,
            'ma5_deviation': ma5_dev,
            'ma5': round(now_price * (1 - ma5_dev / 100), 2),
            'ma10': round(now_price * random.uniform(0.95, 1.0), 2),
            'ma20': round(now_price * (1 - ma20_dev / 100), 2),
            'ma20_deviation': ma20_dev,
            'volume_ratio': vol_ratio,
            'gain_since_924': gain_924,
            'price_at_924': round(now_price / (1 + gain_924 / 100), 2) if gain_924 != -100 else 1,
            'gain_from_low': gain_low,
            'all_time_low': round(now_price / (1 + gain_low / 100), 2),
            'low_date': (today - timedelta(days=random.randint(500, 3000))).strftime('%Y-%m-%d'),
            'ipo_date': ipo_date,
            'ipo_price': round(random.uniform(1, 50), 2),
            'first_open': round(random.uniform(1, 50), 2),
            'turnover': turnover,
            'market_cap': market_cap,
            'float_cap': float_cap,
            'pe': round(random.uniform(5, 200), 2),
            'pb': round(random.uniform(0.5, 20), 2),
            'amplitude': round(random.uniform(1, 15), 2),
            'gap_to_new_high': round((today_high - now_price) / now_price * 100, 2),
            'drop_to_break_ma5': round(ma5_dev, 2),
            'broke_ma5_after_ath': random.choice([True, False]),
            'broke_ma10_after_ath': random.choice([True, False]),
            'broke_ma20_after_ath': random.choice([True, False]),
            'popularity_rank': em_rank,
            'em_rank': em_rank,
            'em_rank_change': random.randint(-20, 20),
            'ths_rank': ths_rank,
            'ths_rank_change': random.randint(-15, 15),
            'ths_hot_value': str(random.randint(100, 9999)),
            'ths_analysis': '',
            'xq_rank': xq_rank,
            'xq_follow': random.randint(100, 50000),
            'xq_tweet': random.randint(10, 5000),
            'xq_follow7d': random.randint(50, 10000),
            'xq_rank_change': random.randint(-10, 10),
            'recent_announcements': [],
        })

    stocks.sort(key=lambda x: x['strength_score'], reverse=True)
    return stocks


def gen_sentiment():
    return {
        'limit_up': random.randint(30, 120),
        'limit_down': random.randint(2, 20),
        'broken_limit_up': random.randint(5, 30),
        'broken_rate': round(random.uniform(10, 40), 1),
        'consecutive_limit_up': random.randint(3, 15),
        'advance': random.randint(1500, 3500),
        'decline': random.randint(800, 2500),
        'flat': random.randint(50, 200),
        'advance_decline_ratio': round(random.uniform(0.5, 3.0), 2),
        'cycle_phase': random.choice(['回暖', '高潮', '退潮', '冰点']),
        'cycle_description': '模拟数据',
        'cycle_score': random.randint(-5, 10),
        'display_phase': '回暖',
        'phase_consecutive': random.randint(1, 5),
        'ice_consecutive': 0,
        'ath_hot_industry': '半导体',
        'ath_hot_industry_cnt': random.randint(5, 15),
        'ath_hot_concept': '人工智能',
        'ath_hot_concept_cnt': random.randint(5, 20),
        'vol_concentration': round(random.uniform(15, 35), 1),
        'vol_total_amount': round(random.uniform(8000, 15000), 0),
        'persistent_hot_concepts': [
            {'name': '人工智能', 'days': 5, 'rank': 1, 'lu': 8, 'cn': 3, 'chg': 2.5, 'score': 85,
             'stocks': [{'name': '科大讯飞', 'code': '002230', 'type': 'both'},
                        {'name': '寒武纪', 'code': '688256', 'type': 'new_high'},
                        {'name': '格灵深瞳', 'code': '688207', 'type': 'limit_up'}]},
            {'name': '机器人', 'days': 3, 'rank': 2, 'lu': 5, 'cn': 2, 'chg': 1.8, 'score': 72,
             'stocks': [{'name': '汇川技术', 'code': '300124', 'type': 'new_high'},
                        {'name': '拓普集团', 'code': '601689', 'type': 'both'}]},
            {'name': '低空经济', 'days': 4, 'rank': 3, 'lu': 6, 'cn': 1, 'chg': 3.1, 'score': 68,
             'stocks': [{'name': '中科星图', 'code': '688568', 'type': 'new_high'}]},
        ],
    }


def gen_board_ranks():
    ranks = {}
    for c in CONCEPTS_POOL:
        ranks[c] = round(random.uniform(-3, 5), 2)
    return ranks


def gen_industry_chg():
    chg = {}
    for ind in INDUSTRIES:
        chg[ind] = round(random.uniform(-3, 5), 2)
    return chg


def gen_sentiment_history(n=30):
    history = []
    today = datetime.now()
    phases = ['回暖', '回暖', '高潮', '退潮', '退潮', '冰点', '回暖']
    for i in range(n, 0, -1):
        d = today - timedelta(days=i)
        if d.weekday() >= 5:
            continue
        phase = phases[i % len(phases)]
        history.append({
            'date': d.strftime('%Y-%m-%d'),
            'cycle_phase': phase,
            'cycle_score': random.randint(-5, 10),
            'limit_up': random.randint(20, 120),
            'limit_down': random.randint(1, 25),
            'broken_limit_up': random.randint(3, 25),
            'broken_rate': round(random.uniform(10, 45), 1),
            'consecutive_limit_up': random.randint(2, 12),
            'advance_decline_ratio': round(random.uniform(0.3, 3.5), 2),
            'hot_boards': [
                {'name': random.choice(CONCEPTS_POOL), 'chg': round(random.uniform(-1, 5), 2),
                 'lu': random.randint(1, 10), 'cn': random.randint(0, 3), 'days': random.randint(1, 5)}
                for _ in range(5)
            ],
        })
    return history


def main():
    stocks = gen_stocks(100)
    with open(os.path.join(_DIR, 'new_high_stocks.json'), 'w', encoding='utf-8') as f:
        json.dump(stocks, f, ensure_ascii=False, indent=2)
    print(f'Generated {len(stocks)} mock stocks -> new_high_stocks.json')

    sentiment = gen_sentiment()
    with open(os.path.join(_DIR, 'market_sentiment.json'), 'w', encoding='utf-8') as f:
        json.dump(sentiment, f, ensure_ascii=False, indent=2)
    print('Generated market_sentiment.json')

    board_ranks = gen_board_ranks()
    with open(os.path.join(_DIR, 'board_ranks.json'), 'w', encoding='utf-8') as f:
        json.dump(board_ranks, f, ensure_ascii=False, separators=(',', ':'))
    print('Generated board_ranks.json')

    industry_chg = gen_industry_chg()
    with open(os.path.join(_DIR, 'industry_chg.json'), 'w', encoding='utf-8') as f:
        json.dump(industry_chg, f, ensure_ascii=False, separators=(',', ':'))
    print('Generated industry_chg.json')

    history = gen_sentiment_history(30)
    with open(os.path.join(_DIR, 'sentiment_history.json'), 'w', encoding='utf-8') as f:
        json.dump(history, f, ensure_ascii=False, indent=2)
    print(f'Generated {len(history)} sentiment history records -> sentiment_history.json')

    print('\nDone! Now run: python generate_report.py')


if __name__ == '__main__':
    main()
