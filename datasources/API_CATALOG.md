# 数据源 API 能力目录

> 维护目的：AI 助手 / 开发者快速查阅各数据源能力边界，避免反复查源码。
> 最后更新：2026-03-22

---

## 一、数据源总览

| 数据源 | 模块 | 免费 | 核心能力 | 备注 |
|--------|------|------|----------|------|
| 东方财富 (EM) | `eastmoney.py` | 是 | K线/涨跌家数/涨跌停池/人气排名/公告/换手率/概念板块 | 覆盖最广，核心备用源 |
| 同花顺 (THS) | `ths.py` | 是(AKShare) | 涨跌停池/概念热度/行业排名/人气排名/概念标签 | 情绪主源 |
| 腾讯财经 | `tencent.py` | 是 | K线(日/月/后复权) | K线主源，稳定 |
| easyquotation | `easyquotation_ds.py` | 是 | 全市场股票列表/实时行情 | 本地库，零网络成本 |
| 新浪 | (内联于aggregator) | 是 | 实时行情/交易日判断 | 仅用于交易日判断后备 |

---

## 二、各源详细 API 清单

### 2.1 东方财富 (`eastmoney.py`) — 17 个函数

#### K线类
| 函数 | 参数 | 返回 | API 端点 |
|------|------|------|----------|
| `fetch_monthly_kline(prefix, code)` | 市场前缀+代码 | dict(all_time_high, high_date, ath_excl_current_month, all_time_low, ipo_date, first_open, month_count) | `push2his.eastmoney.com` klt=103 fqt=1 |
| `fetch_daily_kline(prefix, code, days=60)` | 市场前缀+代码+天数 | list[[date,open,close,high,low,vol,...]] | `push2his.eastmoney.com` klt=101 fqt=1 |
| `get_hfq_monthly(prefix, code)` | 市场前缀+代码 | list(后复权月K) 或 None | `push2his.eastmoney.com` klt=103 fqt=2 |
| `gain_from_low_hfq(prefix, code)` | 市场前缀+代码 | float(距历史低点涨幅%) 或 None | 基于 hfq 月K计算 |
| `ipo_price_hfq(prefix, code)` | 市场前缀+代码 | float(后复权IPO价) 或 None | 基于 hfq 月K计算 |
| `clear_hfq_cache()` | 无 | None | 清除后复权缓存 |

#### 市场情绪类
| 函数 | 参数 | 返回 | API 端点 |
|------|------|------|----------|
| `fetch_advance_decline()` | 无 | (advance, decline, flat) | `push2.eastmoney.com/api/qt/clist/get` 全市场统计 |
| `fetch_limit_up_pool_fallback(today_str)` | YYYYMMDD | (pool_count, consecutive_count) | `push2ex.eastmoney.com/getTopicZTPool` |
| `fetch_limit_down_pool_fallback(today_str)` | YYYYMMDD | int(跌停数) | `push2ex.eastmoney.com/getTopicDTPool` |
| `fetch_broken_pool_fallback(today_str)` | YYYYMMDD | int(炸板数) | `push2ex.eastmoney.com/getTopicZBPool` |
| `fetch_sentiment_for_date(date_str)` | YYYYMMDD | dict(limit_up/down/broken/consecutive) 或 None | 聚合上面三个接口 |

#### 板块/排名类
| 函数 | 参数 | 返回 | API 端点 |
|------|------|------|----------|
| `fetch_concept_board_rankings()` | 无 | (by_name_dict, by_code_dict) | `emdatah5.eastmoney.com` 概念板块涨跌排名 |
| `fetch_stock_rank(prefix, code)` | 市场前缀+代码 | dict(em_rank, em_rank_change) | `emappdata.eastmoney.com/stockrank` |
| `fetch_popularity_top100()` | 无 | dict{code: {em_rank, em_rank_change}} | `emappdata.eastmoney.com/stockrank/getAllCurrentList` |

#### 基本面/公告类
| 函数 | 参数 | 返回 | API 端点 |
|------|------|------|----------|
| `fetch_free_float_turnover_for_stock(stock)` | stock dict | (code, turnover%) | `datacenter.eastmoney.com` 自由流通换手率 |
| `fetch_announcements_for_stock(stock, start, end)` | stock dict+日期 | (code, items_list) | `np-anotice-stock.eastmoney.com` + `search-api-web.eastmoney.com` |
| `get_news_cache()` | 无 | dict引用 | 内存日缓存 |

---

### 2.2 同花顺 (`ths.py`) — 11 个函数

#### 市场情绪类
| 函数 | 参数 | 返回 | API 端点 |
|------|------|------|----------|
| `fetch_limit_up_pool(date_str=None)` | YYYYMMDD 或 None | (count, consecutive_count) | `data.10jqka.com.cn/dataapi/limit_up/limit_up_pool/` |
| `fetch_limit_down_pool(date_str=None)` | YYYYMMDD 或 None | int(跌停数) | `data.10jqka.com.cn/dataapi/limit_up/lower_limit_pool/` |
| `fetch_broken_pool(date_str=None)` | YYYYMMDD 或 None | int(炸板数) | `data.10jqka.com.cn/dataapi/limit_up/open_limit_pool/` |
| `fetch_sentiment_for_date(date_str)` | YYYYMMDD | dict(limit_up/down/broken/consecutive) 或 None | 聚合上面三个接口 |

#### 概念/行业类
| 函数 | 参数 | 返回 | API 端点 |
|------|------|------|----------|
| `fetch_stock_concepts(code)` | 6位代码 | (industry, concepts, concept_codes, chg_map, industry_codes) | `d.10jqka.com.cn/v2/stockblock/hs_{code}/last.js` |
| `fetch_concept_heat()` | 无 | (by_code, by_name, history_names) | `data.10jqka.com.cn/dataapi/limit_up/block_top/` |
| `fetch_industry_ranking()` | 无 | list[(code, name, chg%)] 降序 | `d.10jqka.com.cn/v4/time/bk_{code}/last.js` |
| `fetch_top_heat_theme()` | 无 | dict(name, heat_score, detail) 或 {} | `data.10jqka.com.cn/dataapi/limit_up/block_top/` |
| `fetch_market_hot_concept()` | 无 | (name, chg%, lu_num) 或 (None,None,0) | `data.10jqka.com.cn/dataapi/limit_up/block_top/` |

#### 人气排名类
| 函数 | 参数 | 返回 | API 端点 |
|------|------|------|----------|
| `fetch_stock_rank(code, today, yesterday, cache)` | 代码+日期 | dict(ths_rank, ths_rank_change, ths_hot_value, ths_analysis, ths_news) | `eq.10jqka.com.cn/earlyInterpret/index.php` |
| `fetch_popularity_for_stocks(codes, fetch_kline_fn)` | 代码列表+回调 | dict{code: result} | 并行调用 fetch_stock_rank |

#### THS 不提供的数据
- **涨跌家数** (advance/decline) — 无此接口
- **K线数据** — 付费 quantapi 接口，项目未使用
- **换手率/公告/龙虎榜/融资融券** — 无免费接口

---

### 2.3 腾讯财经 (`tencent.py`) — 5 个函数

| 函数 | 参数 | 返回 | API 端点 |
|------|------|------|----------|
| `fetch_monthly_kline(prefix, code)` | 市场前缀+代码 | dict(all_time_high, high_date等) | `web.ifzq.gtimg.cn/appstock/app/fqkline/get` month,qfq |
| `fetch_daily_kline(prefix, code, days=60)` | 市场前缀+代码+天数 | list[[date,open,close,high,low,vol]] | `web.ifzq.gtimg.cn/appstock/app/fqkline/get` day,qfq |
| `gain_from_low_hfq(prefix, code)` | 市场前缀+代码 | float(涨幅%) 或 None | 基于 hfq 月K |
| `ipo_price_hfq(prefix, code)` | 市场前缀+代码 | float(IPO价) 或 None | 基于 hfq 月K |
| `clear_hfq_cache()` | 无 | None | 清除后复权缓存 |

#### 腾讯不提供的数据
- **涨跌家数/涨停池/跌停池** — 无此接口
- **概念/行业板块** — 无此接口
- **资金流/人气排名/公告** — 无此接口
- 仅提供 K 线和实时行情

---

### 2.4 easyquotation (`easyquotation_ds.py`) — 2 个函数

| 函数 | 参数 | 返回 | 说明 |
|------|------|------|------|
| `get_all_codes()` | 无 | list[(prefix, code, board)] | 本地股票列表，零网络 |
| `get_realtime_data(stock_list)` | stock_list | dict{code: 实时行情} | 腾讯源实时数据，含涨跌幅 |

#### 潜力：可从 realtime 数据计算涨跌家数 (advance/decline)
easyquotation 返回全市场实时数据，包含每只股票涨跌幅。可在本地统计：
- `涨 = sum(1 for s in data if s['涨跌幅'] > 0)`
- `跌 = sum(1 for s in data if s['涨跌幅'] < 0)`
- `平 = sum(1 for s in data if s['涨跌幅'] == 0)`
零额外网络成本，可作为 EM 涨跌家数的 fallback。

---

## 三、Fallback 矩阵

| 数据类型 | 主源 | 备源 | 无 fallback 原因 |
|----------|------|------|-----------------|
| 月K线 | EM | 腾讯 | — |
| 日K线 | EM | 腾讯 | — |
| 后复权涨幅 | EM | 腾讯 | — |
| IPO价格 | EM | 腾讯 | — |
| 涨停池 | THS | EM | — |
| 跌停池 | THS | EM | — |
| 炸板池 | THS | EM | — |
| 情绪回补 | THS | EM | — |
| **涨跌家数** | **EM** | **无** | THS无此接口；可用easyquotation计算 |
| **概念标签** | **THS** | **无** | EM无等效接口 |
| **概念热度** | **THS** | **无** | EM无等效接口 |
| **概念板块排名** | **EM** | **无** | THS的行业排名是另一维度 |
| **行业排名** | **THS** | **无** | 无等效备源 |
| **换手率(自由流通)** | **EM** | **无** | 仅EM有此数据 |
| **公告+新闻** | **EM** | **无** | 仅EM有此接口 |
| **人气排名(EM)** | **EM** | **无** | 独立维度 |
| **人气排名(THS)** | **THS** | **无** | 独立维度 |
| **最热题材** | **THS** | **无** | 仅THS有此数据 |
| **市场最热概念** | **THS** | **无** | 仅THS有此数据 |
| **市场最热行业** | **THS** | **无** | 仅THS有此数据 |
| **交易日判断** | EM | 腾讯→新浪 | 三级链，非装饰器(鸡蛋问题) |

---

## 四、关键 API 端点速查

### 东方财富
| 域名 | 用途 | 备用节点 |
|------|------|----------|
| `push2his.eastmoney.com` | 历史K线 | `push21his` / `push22his` |
| `push2.eastmoney.com` | 实时行情/涨跌家数 | `push21` / `push22` |
| `push2ex.eastmoney.com` | 涨停/跌停/炸板池 | — |
| `datacenter.eastmoney.com` | 财务/融资融券 | `datainterface.eastmoney.com` |
| `emappdata.eastmoney.com` | 人气排名 | — |
| `emdatah5.eastmoney.com` | 概念板块排名 | — |
| `np-anotice-stock.eastmoney.com` | 公告 | — |
| `search-api-web.eastmoney.com` | 新闻搜索 | — |

> 请求头必须：`Referer: https://quote.eastmoney.com/`

### 同花顺
| 域名 | 用途 |
|------|------|
| `data.10jqka.com.cn` | 涨停池/概念热度/行业数据 |
| `d.10jqka.com.cn` | 个股概念标签/行业分时 |
| `eq.10jqka.com.cn` | 个股热度排名 |

> 通过 AKShare 封装使用，无需 Token

### 腾讯财经
| 域名 | 用途 |
|------|------|
| `web.ifzq.gtimg.cn` | K线(日/周/月/前复权/后复权) |
| `qt.gtimg.cn` | 实时行情(easyquotation底层) |

---

## 五、新增数据源检查清单

新增源时需确认：
1. 在 `datasources/` 下创建模块文件
2. 在 `aggregator.py` 中通过 `@datasource` 装饰器接入 fallback
3. 更新本文件的 API 清单和 fallback 矩阵
4. `fetch_data.py` 不应出现新源的名称引用
