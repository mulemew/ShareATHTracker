#!/usr/bin/env python3
"""生成模拟数据，用于本地预览报告。"""

import json
import os
import random
from datetime import date, timedelta

_DIR = os.path.dirname(os.path.abspath(__file__))

random.seed(42)

INDUSTRIES = ['电子', '计算机', '医药生物', '电力设备', '机械设备', '汽车', '食品饮料',
              '有色金属', '基础化工', '通信', '国防军工', '家用电器', '银行', '非银金融',
              '建筑材料', '轻工制造', '纺织服饰', '公用事业', '交通运输', '房地产']

CONCEPTS_POOL = [
    '人工智能', '机器人', '光刻机', '算力', 'CPO', '低空经济', '固态电池',
    '华为概念', '军工', '半导体', '消费电子', '新能源汽车', '储能', '光伏',
    '医药创新', '白酒', '数据要素', '卫星互联网', '量子计算', '6G',
    '充电桩', '智能驾驶', '工业母机', 'AIGC', '减肥药', '钙钛矿',
    '芯片', '信创', '东数西算', '碳中和',
]

BOARDS = ['主板', '创业板', '科创板']
BOARD_WEIGHTS = [0.5, 0.3, 0.2]

NAMES_SH = ['贵州茅台', '中国平安', '招商银行', '宁德时代', '比亚迪', '海康威视',
            '恒瑞医药', '紫光国微', '中际旭创', '三一重工', '立讯精密', '隆基绿能',
            '歌尔股份', '汇川技术', '中芯国际', '通威股份', '阳光电源', '长城汽车']
NAMES_SZ = ['中兴通讯', '迈瑞医疗', '宁波银行', '东方财富', '智飞生物', '亿纬锂能',
            '金山办公', '圣邦股份', '北方华创', '卓胜微', '传音控股', '天赐材料',
            '晶澳科技', '天合光能', '先导智能', '拓普集团', '德赛西威', '华测检测']
NAMES_KC = ['中微公司', '澜起科技', '华润微', '思瑞浦', '安路科技', '天奈科技']

ALL_NAMES = NAMES_SH + NAMES_SZ + NAMES_KC

def gen_code(i, board):
    if board == '科创板':
        return f'68{i:04d}'
    elif board == '创业板':
        return f'30{i:04d}'
    else:
        return f'{600000 + i:06d}' if random.random() > 0.4 else f'00{i:04d}'

def gen_stocks(n=42):
    stocks = []
    for i in range(n):
        board = random.choices(BOARDS, BOARD_WEIGHTS)[0]
        prefix = 'sh' if board == '主板' and random.random() > 0.4 else 'sz'
        if board == '科创板':
            prefix = 'sh'
        code = gen_code(i, board)
        name = ALL_NAMES[i] if i < len(ALL_NAMES) else f'模拟股{i:03d}'
        industry = random.choice(INDUSTRIES)

        concepts = random.sample(CONCEPTS_POOL, k=random.randint(2, 5))
        concept_str = '/'.join(concepts)
        concept_codes = '/'.join([f'885{random.randint(100,999)}' for _ in concepts])
        driving = concepts[0]

        chg = round(random.uniform(-3, 12), 2)
        price = round(random.uniform(8, 300), 2)
        high = round(price * random.uniform(1.0, 1.05), 2)
        mcap = round(random.uniform(30, 5000), 1)
        turnover = round(random.uniform(0.5, 25), 2)
        strength = round(random.uniform(20, 95), 1)
        pullback = round(random.uniform(0, 8), 2)
        consec = random.randint(1, 15)
        true_consec = random.randint(1, consec)
        longest = random.randint(consec, consec + 10)
        gain924 = round(random.uniform(5, 200), 1)
        gain_low = round(random.uniform(50, 2000), 0)
        ipo_price = round(random.uniform(5, 80), 2)
        days_since = random.randint(1, 600)
        prev_date = (date.today() - timedelta(days=days_since)).strftime('%Y-%m-%d')

        em_rank = random.randint(1, 500)
        ths_rank = random.randint(1, 300)

        board_chgs = '/'.join([str(round(random.uniform(-3, 5), 2)) for _ in concepts])

        stocks.append({
            'code': code,
            'name': name,
            'prefix': prefix,
            'board': board,
            'industry': industry,
            'concept': concept_str,
            'concept_codes': concept_codes,
            'concept_board_chg': board_chgs,
            'driving_concept': driving,
            'driving_concept_rank': random.randint(1, 50),
            'change_pct': chg,
            'now_price': price,
            'today_high': high,
            'market_cap': mcap,
            'turnover': turnover,
            'strength_score': strength,
            'pullback_pct': pullback,
            'consecutive_new_high_days': consec,
            'true_consecutive_ath_days': true_consec,
            'longest_daily_higher_high': longest,
            'gain_since_924': gain924,
            'gain_from_low': gain_low,
            'ipo_price': ipo_price,
            'days_since_prev_ath': days_since,
            'prev_ath_date': prev_date,
            'broke_ma5_after_ath': random.choice([True, False]),
            'broke_ma10_after_ath': random.choice([True, False]),
            'broke_ma20_after_ath': random.choice([True, False]),
            'ma5_deviation': round(random.uniform(-3, 5), 2),
            'gap_to_new_high': round(random.uniform(0, 5), 2),
            'drop_to_break_ma5': round(random.uniform(-5, 0), 2),
            'em_rank': em_rank,
            'em_rank_change': random.randint(-50, 50),
            'ths_rank': ths_rank,
            'ths_rank_change': random.randint(-30, 30),
            'ths_hot_value': str(random.randint(100, 9999)),
            'ths_analysis': random.choice(['关注', '增持', '买入', '']),
            'popularity_rank': min(em_rank, ths_rank),
            'announcement': random.choice(['', '业绩预增', '股权激励', '重大合同']),
        })
    return stocks


def gen_sentiment():
    return {
        'limit_up': random.randint(30, 80),
        'limit_down': random.randint(5, 20),
        'broken_limit_up': random.randint(5, 15),
        'consecutive_limit_up': random.randint(10, 30),
        'advance': random.randint(2000, 3500),
        'decline': random.randint(1000, 2500),
        'flat': random.randint(100, 300),
        'market_hot_industry': '电子',
        'market_hot_industry_chg': 2.35,
        'market_hot_concept': '人工智能',
        'market_hot_concept_chg': 3.12,
        'market_hot_concept_lu_num': 8,
        'top_heat_theme': '机器人',
        'top_heat_score': 45,
        'top_heat_detail': '涨停8只 连板3只',
        'ath_hot_industry': '计算机',
        'ath_hot_industry_cnt': 6,
        'ath_hot_concept': '算力',
        'ath_hot_concept_cnt': 5,
        'persistent_hot_concepts': [
            {'name': '人工智能', 'days': 8, 'rank': 1, 'lu': 7, 'cn': 3, 'chg': 3.12, 'score': 95.2,
             'stocks': [
                 {'code': '300124', 'name': '汇川技术', 'type': 'both', 'change': 8.5, 'detail': '涨停(2天2板) + 创新高 强度88'},
                 {'code': '002415', 'name': '海康威视', 'type': 'new_high', 'change': 4.2, 'detail': '创新高 强度82'},
                 {'code': '688396', 'name': '华润微', 'type': 'limit_up', 'change': 10.0, 'detail': '涨停(首板)'},
                 {'code': '603986', 'name': '兆易创新', 'type': 'new_high', 'change': 3.1, 'detail': '创新高 强度75'},
             ]},
            {'name': '机器人', 'days': 6, 'rank': 3, 'lu': 5, 'cn': 2, 'chg': 1.85, 'score': 78.5,
             'stocks': [
                 {'code': '300124', 'name': '汇川技术', 'type': 'both', 'change': 8.5, 'detail': '涨停(2天2板) + 创新高 强度88'},
                 {'code': '601012', 'name': '隆基绿能', 'type': 'new_high', 'change': 2.8, 'detail': '创新高 强度70'},
                 {'code': '300015', 'name': '爱尔眼科', 'type': 'new_high', 'change': 1.5, 'detail': '创新高 强度65'},
             ]},
            {'name': '算力', 'days': 5, 'rank': 8, 'lu': 3, 'cn': 1, 'chg': 0.52, 'score': 65.3,
             'stocks': [
                 {'code': '002049', 'name': '紫光国微', 'type': 'new_high', 'change': 3.8, 'detail': '创新高 强度85'},
                 {'code': '688981', 'name': '中芯国际', 'type': 'new_high', 'change': 2.1, 'detail': '创新高 强度72'},
             ]},
            {'name': '低空经济', 'days': 7, 'rank': 12, 'lu': 2, 'cn': 0, 'chg': -0.35, 'score': 55.0,
             'stocks': [
                 {'code': '300014', 'name': '亿纬锂能', 'type': 'new_high', 'change': 2.6, 'detail': '创新高 强度68'},
                 {'code': '002475', 'name': '立讯精密', 'type': 'new_high', 'change': 1.2, 'detail': '创新高 强度60'},
                 {'code': '300750', 'name': '宁德时代', 'type': 'new_high', 'change': 0.8, 'detail': '创新高 强度55'},
             ]},
            {'name': 'CPO', 'days': 4, 'rank': 15, 'lu': 1, 'cn': 0, 'chg': 0.22, 'score': 48.2,
             'stocks': [
                 {'code': '300474', 'name': '景嘉微', 'type': 'new_high', 'change': 5.2, 'detail': '创新高 强度78'},
             ]},
            {'name': '固态电池', 'days': 3, 'rank': 18, 'lu': 2, 'cn': 1, 'chg': -1.2, 'score': 42.0,
             'stocks': [
                 {'code': '300750', 'name': '宁德时代', 'type': 'both', 'change': 7.5, 'detail': '涨停(首板) + 创新高 强度90'},
                 {'code': '002812', 'name': '恩捷股份', 'type': 'new_high', 'change': 3.1, 'detail': '创新高 强度62'},
             ]},
            {'name': '半导体', 'days': 5, 'rank': 6, 'lu': 4, 'cn': 1, 'chg': 1.65, 'score': 60.5,
             'stocks': [
                 {'code': '688981', 'name': '中芯国际', 'type': 'new_high', 'change': 2.1, 'detail': '创新高 强度72'},
                 {'code': '002049', 'name': '紫光国微', 'type': 'new_high', 'change': 3.8, 'detail': '创新高 强度85'},
                 {'code': '603501', 'name': '韦尔股份', 'type': 'limit_up', 'change': 10.0, 'detail': '涨停(首板)'},
             ]},
        ],
    }


def gen_board_ranks():
    ranks = {}
    for c in CONCEPTS_POOL[:20]:
        ranks[c] = round(random.uniform(-3, 6), 2)
    return ranks


def gen_industry_chg():
    chg = {}
    for ind in INDUSTRIES:
        chg[ind] = round(random.uniform(-4, 5), 2)
    return chg


def gen_sentiment_history(days=20):
    history = []
    d = date.today() - timedelta(days=1)
    for _ in range(days):
        while d.weekday() >= 5:
            d -= timedelta(days=1)
        lu = random.randint(20, 80)
        ld = random.randint(3, 25)
        broken = random.randint(3, 15)
        total = lu + broken
        br = round(broken / total * 100, 1) if total > 0 else 0
        clu = random.randint(5, 25)
        cycle = round(random.uniform(20, 90), 1)
        history.append({
            'date': d.strftime('%Y-%m-%d'),
            'limit_up': lu,
            'limit_down': ld,
            'broken_limit_up': broken,
            'broken_rate': br,
            'consecutive_limit_up': clu,
            'cycle_score': cycle,
        })
        d -= timedelta(days=1)
    return list(reversed(history))


def main():
    stocks = gen_stocks(42)
    with open(os.path.join(_DIR, 'new_high_stocks.json'), 'w') as f:
        json.dump(stocks, f, ensure_ascii=False, indent=2)

    sentiment = gen_sentiment()
    with open(os.path.join(_DIR, 'market_sentiment.json'), 'w') as f:
        json.dump(sentiment, f, ensure_ascii=False, indent=2)

    board_ranks = gen_board_ranks()
    with open(os.path.join(_DIR, 'board_ranks.json'), 'w') as f:
        json.dump(board_ranks, f, ensure_ascii=False, separators=(',', ':'))

    industry_chg = gen_industry_chg()
    with open(os.path.join(_DIR, 'industry_chg.json'), 'w') as f:
        json.dump(industry_chg, f, ensure_ascii=False, separators=(',', ':'))

    history = gen_sentiment_history(20)
    with open(os.path.join(_DIR, 'sentiment_history.json'), 'w') as f:
        json.dump(history, f, ensure_ascii=False, indent=2)

    print(f"Mock data generated: {len(stocks)} stocks, {len(history)} history days")
    print(f"  Industries: {len(industry_chg)}, Board ranks: {len(board_ranks)}")
    print(f"  Sentiment: LU={sentiment['limit_up']} LD={sentiment['limit_down']}")


if __name__ == '__main__':
    main()
