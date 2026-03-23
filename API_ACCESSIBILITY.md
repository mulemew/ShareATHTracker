# API 可访问性测试记录

> 测试环境: Linux sandbox (非中国大陆网络)
> 测试日期: 2026-03-23

## 可访问 (13/16)

| 域名 | 用途 | 延迟 | 备注 |
|------|------|------|------|
| d.10jqka.com.cn | 同花顺 股票概念/行业标签 | ~2400ms | 正常返回概念数据 |
| data.10jqka.com.cn | 同花顺 涨停池/概念热度/行业排名 | ~1000-1500ms | 涨停池、block_top 均正常 |
| eq.10jqka.com.cn | 同花顺 个股热度排名 | ~1000ms | 正常 |
| web.ifzq.gtimg.cn | 腾讯 K线数据 | ~267ms | 正常，作为东财K线的fallback |
| qt.gtimg.cn | 腾讯 实时行情 | ~240ms | 正常 |
| hq.sinajs.cn | 新浪行情 | ~82ms | 最快，用于交易日判断等 |
| push2ex.eastmoney.com | 东财 涨跌停/炸板池 | ~1000ms | 正常 |
| datacenter.eastmoney.com | 东财 财务数据/换手率 | ~133ms | 正常 |
| emappdata.eastmoney.com | 东财 人气排名 | ~773ms | 正常返回排名数据 |
| np-anotice-stock.eastmoney.com | 东财 公告数据 | ~930ms | 正常 |
| search-api-web.eastmoney.com | 东财 新闻搜索 | ~846ms | 正常 |
| easyquotation (Python库) | 实时行情 (v0.7.7) | ~133ms | 正常，可获取5699只股票 |
| xueqiu.com | 雪球 个股热度排名 (screener) | ~500ms | 正常，无需cookie |

## 不可访问 (3/15)

| 域名 | 用途 | 错误类型 | 影响 | 备用方案 |
|------|------|----------|------|----------|
| push2his.eastmoney.com | 东财 历史K线 | DNS/网络不通 | 历史K线获取失败 | 已有腾讯K线 fallback |
| push2.eastmoney.com | 东财 实时行情/涨跌家数 | DNS/网络不通 | 涨跌家数无法获取 | **无备用源** |
| emdatah5.eastmoney.com | 东财 概念板块排名 | HTTP 500 | 概念板块排名不可用 | THS 概念热度可替代 |

## 结论

- 同花顺 (THS) 三个域名全部可访问，情绪数据 (涨停池/概念热度/行业排名) 完整可用
- 东财 push2 系列 (历史K线 + 实时行情) 不通，但项目已有腾讯 K线 fallback
- 唯一缺口：`push2.eastmoney.com` 的涨跌家数接口无备用数据源
- 本地可运行大部分数据流程，仅涨跌家数需依赖线上环境
