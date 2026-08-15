---
title: A股历史新高雷达
emoji: 📈
colorFrom: purple
colorTo: blue
sdk: docker
pinned: false
---

# A股历史新高雷达

全自动扫描 A 股全市场（~5000 只），筛选股价创上市以来历史新高的个股，计算多维度指标并生成可视化报告。

## 功能概览

- **全市场扫描** — 覆盖沪深主板、创业板、科创板全部 A 股
- **两阶段筛选** — 缓存快筛 + 实时 K 线验证，减少误判
- **11 项量化指标** — 回落幅度、连续新高天数、MA 偏离、牛市涨幅、综合强度评分等
- **多因子驱动题材** — 热度历史 × 当日热度 × 新高股共现度 × 涨跌方向，自动匹配每只股票的核心驱动概念
- **市场情绪周期** — 涨停/跌停/连板/涨跌比综合评分，划分冰点 / 回暖 / 高潮 / 退潮四个阶段
- **可视化报告** — 赛博朋克风格单页 HTML，ECharts 图表支持拖拽缩放，适配 100+ 只股票
- **定时运行** — 交易日盘中自动扫描，非交易时段使用上一交易日数据
- **CDN 部署** — 报告自动上传 Cloudflare R2，可对外访问

## 项目结构

```
AShareATHTracker/
├── app.py                    # FastAPI 入口 + 扫描循环 + 子进程监管
├── scan_once.py              # 单轮扫描入口 (独立子进程，可被硬超时 kill)
├── fetch_data.py             # 主流水线：筛选 → 指标计算 → 数据富化
├── generate_report.py        # 将 JSON 数据注入 HTML 模板生成报告
├── output_report.html        # 报告模板 (ECharts + TailwindCSS + GSAP)
├── datasources/
│   ├── __init__.py           # 共享配置、HTTP 连接池、重试装饰器
│   ├── aggregator.py         # 数据聚合层：并发调度、超时管理、降级逻辑
│   ├── easyquotation_ds.py   # 全部 A 股代码 & 实时行情
│   ├── tencent.py            # 月K线 / 日K线 / 后复权K线 (腾讯)
│   ├── ths.py                # 概念行业 / 热度排名 / 涨跌停池 (同花顺)
│   └── eastmoney.py          # 换手率 / 公告新闻 / 人气排名 (东方财富)
├── Dockerfile                # Docker 容器构建
├── requirements.txt          # Python 依赖
└── baseline_backup/          # 基线数据备份
```

## 架构设计

```
┌──────────────────────────────────────────────────────────┐
│  app.py — FastAPI + 扫描自循环 · 只做监管                 │
│    GET /           → 直接返回报告 HTML (按 mtime 缓存)    │
│    GET /api/status → 运行状态 JSON                       │
│    GET /healthz    → 报告陈旧则返回 503                  │
└──────────────┬──────────────────────┬────────────────────┘
               │ run_scan()           │ deploy_to_r2()
               │ ↓ subprocess + 硬超时 ▼
               │                ┌─────────────────┐
               │                │ Cloudflare R2   │
               │                └─────────────────┘
               ▼
┌──────────────────────────────────────────────────────────┐
│  scan_once.py (独立进程) → fetch_data.py (核心链路+附加)   │
│                          → generate_report.py            │
└──────────────┬───────────────────────────────────────────┘
               │ 只调用 aggregator
               ▼
┌──────────────────────────────────────────────────────────┐
│  aggregator.py — 数据聚合层                               │
│  ThreadPoolExecutor · as_completed 超时 · 降级回退        │
└───┬──────────┬───────────┬───────────┬───────────────────┘
    │          │           │           │
    ▼          ▼           ▼           ▼
easyquotation  tencent     ths       eastmoney
 (代码/行情)   (K线)     (概念/热度)  (换手/公告/人气)
```

**关键设计原则：**

- `fetch_data.py` 不直接调用任何数据源，统一通过 `aggregator.py` 访问
- 新增数据源只需：① 创建 `datasources/xxx.py` ② 在 `aggregator.py` 接入
- 三层重试机制：HTTP 层 (urllib3 Retry) → 批量任务超时 (ThreadPoolExecutor) → 应用层 (@retry 装饰器)

**为什么扫描跑在子进程里：**

Python 无法中断卡在阻塞系统调用里的线程。同进程扫描时，任意一个数据源挂起
（尤其是没传 `timeout` 的第三方库调用）就会让这一轮扫描永远回不来，
APScheduler 的 `max_instances=1` 于是把之后每次触发都跳过，报告永久停更 —— 
表现为日志里刷屏 `maximum number of running instances reached (1)`。

放进子进程后，父进程可以直接 kill 掉超时的那一轮，Web 服务、磁盘缓存
和上一版报告都不受影响，下一轮照常开始。配套的三条约束：

| 机制 | 位置 | 作用 |
|------|------|------|
| 子进程硬超时 | `app.py` `_run_scan_subprocess` | 温和终止 → 强杀整个进程组 |
| 线程池不等待卡死 worker | `aggregator.bounded_pool` | `shutdown(wait=False, cancel_futures=True)`，让 `BATCH_TIMEOUT` 真正成为上限 |
| 退出跳过线程 join | `scan_once._exit` | `os._exit` 绕过对已放弃线程的等待 |

**扫描节奏不用固定间隔触发。** 固定间隔有个隐蔽的量化损失：只要单轮耗时
超过间隔一点点，下一轮就得等到再下一个整点，实际周期被向上取整
（实测单轮 77s / 间隔 60s → 实际周期 120s，白扔 43 秒）。
改成"跑完歇 5 秒再跑"后周期就是耗时 + 5s。

顺带也消除了 `maximum number of running instances reached (1)` 这条日志 ——
它在"扫描比间隔慢"和"扫描彻底挂死"两种情况下长得一模一样，极易误判。
现在判断只看 `/api/status` 的 `report_age_sec` 有没有在推进。

所有 JSON 与报告 HTML 均为**原子写**（临时文件 + `os.replace`），
扫描进程被杀不会留下损坏的缓存，Web 进程也不会读到写了一半的报告。

## 主流水线

流水线分成**核心链路**和**附加内容**两段，中间隔一个检查点。核心链路只有
实时行情和候选验证走网络，稳态下十几秒就落盘；检查点之后的都是"锦上添花"，
再慢也只影响自己。

**核心链路 — 决定报告主体，永远跑完**

| 步骤 | 说明 | 并发方式 |
|------|------|---------|
| Step 1 | 获取全部 A 股代码 (~5000) | 单次调用，按日缓存 |
| Step 2 | 历史月K线最高价 | 30 并发，增量缓存 (缓存重建不计入预算) |
| Step 3 | 实时行情对比 | easyquotation 批量 |
| Step 4 | 两阶段筛选验证 | 20 并发，带保底预算 |
| Step 5 | 预取日K线 (250天) | 30 并发 (Step 4 已顺带取回) |
| Step 6 | 11 项指标计算 | 本地计算 |
| Step 7 | 扩展指标 (ATH 连续/MA 跌破) | 本地计算 |
| — | **检查点落盘** → 发布线程 10s 内出报告 | 本地写盘 |

**附加内容 — 时间不够就整段跳过，不影响已发布的核心结果**

| 步骤 | 说明 | 并发方式 |
|------|------|---------|
| Step 8 | 市场情绪 (涨停/跌停/连板/涨跌比/热门题材) | 9 任务并发，THS 优先 EM 回退 |
| Step 9-11 | 概念 + 换手率 + 公告 | 3 任务并行，每任务内 30 并发 |
| Step 12 | 驱动题材匹配 | 多因子评分 (本地) |
| Step 13 | 人气排名 (东财 + 同花顺) | 2 源并行 |

> 市场情绪**必须排在检查点之后**。它曾占着 Step 0 的位置，9 个请求还是串行的，
> 把整轮预算吃光后候选验证只剩 1 秒兜底，6 个候选一个都验不完，
> "新高 0 只"就覆盖掉了上一轮的正确结果。慢的内容不该决定快的内容何时更新。

## 指标说明

### 基础指标 (calculate_metrics)

| # | 指标 | 说明 |
|---|------|------|
| 1 | pullback_pct | 新高后回落幅度 % |
| 2 | consecutive_new_high_days | 连续新高天数 (日线逐日比较) |
| 3 | ma5_deviation | 当前价偏离 MA5 百分比 |
| 4 | gap_to_new_high | 隔日再创新高所需涨幅 % |
| 5 | drop_to_break_ma5 | 隔日跌破 MA5 所需跌幅 % |
| 6 | gain_from_low | 距历史最低价涨幅 % |
| 7 | gain_since_924 | 本轮牛市涨幅 (自 2024-09-24) |
| 8 | ipo_price | IPO 发行价 (后复权修正) |
| 9 | ma10 / ma20 / ma20_deviation | 均线及偏离度 |
| 10 | volume_ratio | 量比 (今日成交量 / 5日均量) |
| 11 | strength_score | 综合强度评分 (0-100) |

### 扩展指标 (add_extra_metrics)

| 指标 | 说明 |
|------|------|
| true_consecutive_ath_days | 真实连续历史新高天数 (对比月K历史最高) |
| days_since_prev_ath | 距上一次历史新高间隔天数 |
| longest_daily_higher_high | 近一年最长连续创高天数 |
| broke_ma5/10/20_after_ath | 上次新高后是否跌破过 MA5/10/20 |

### 综合强度评分权重

```
连续新高天数    × 5  (上限 30 分)
回落幅度       × 2  (上限 10 分)
MA5 正偏离     × 2  (上限 15 分)
MA20 正偏离    × 1  (上限 20 分)
量比           × 5  (上限 15 分)
牛市涨幅 >50%       (+10 分)
─────────────────────────────
总分上限: 100 分
```

## 市场情绪周期

根据 5 项指标综合评分判定短期市场周期阶段：

| 指标 | 权重说明 |
|------|---------|
| 涨停数量 | <20 扣分，>70 加分 |
| 涨跌比 | <0.4 扣分，>1.3 加分 |
| 炸板率 | >50% 扣分，<20% 加分 |
| 连板高度 | 0 扣分，>3 加分 |
| 跌停数量 | >30 扣分，<5 加分 |

| 评分区间 | 阶段 | 含义 |
|---------|------|------|
| ≥7 | 高潮 | 情绪亢奋，注意追高风险 |
| 2~6 | 回暖 | 赚钱效应修复，可适度参与 |
| -3~1 | 退潮 | 高位股分歧，控制仓位 |
| ≤-4 | 冰点 | 极度低迷，往往酝酿反转 |

## 报告可视化

报告为单页 HTML，包含以下图表（均支持 100+ 只股票）：

| 图表 | 类型 | 大数据量适配 |
|------|------|------------|
| 强势度评分排名 | 横向柱状图 | >30 只启用 Y 轴 dataZoom 滑块 |
| 连续新高 × 牛市涨幅 | 气泡散点图 | >30 只隐藏标签，>60 只缩小气泡 |
| 本轮牛市涨幅 vs 历史最大涨幅 | 分组柱状图 | >25 只启用 X 轴 dataZoom 滑块 |
| 换手率 × 新高后回落 | 散点图 | >30 只隐藏标签，>50 只降低透明度 |
| 风险收益矩阵 | 散点图 + 颜色映射 | 同上 |
| TOP6 多维雷达 | 雷达图 | 固定 6 只 |
| 板块分布 | 环形图 | 自适应 |
| 概念热度树图 | Treemap | 自适应 |

## 超时与容错配置

```python
# HTTP 请求超时 (datasources/__init__.py)
TIMEOUT      = 8s    # 普通 API
TIMEOUT_LONG = 15s   # 大数据量 API

# 批量任务超时 (bounded_pool + as_completed)
BATCH_TIMEOUT['large']  = 300s  # 月K全量扫描 (~5000 只，仅冷启动)
BATCH_TIMEOUT['medium'] = 15s   # 验证/换手率/人气
BATCH_TIMEOUT['small']  = 12s   # 概念/公告/日K预取
BATCH_TIMEOUT['mini']   = 10s   # 行业排名

# 情绪历史回补预算 (fetch_data.py)
BACKFILL_BUDGET_SECONDS = 90    # 超时即停，剩余日期下轮继续

# 数据源健康探测 (aggregator.py) — 8 个探测并发，取最慢者
HEALTH_PROBE_TIMEOUT = 20s

# 单轮扫描硬超时 (app.py)
SCAN_TIMEOUT_WARM = 420s        # 常规轮次
SCAN_TIMEOUT_COLD = 1500s       # 冷启动 (要重建全市场月K缓存)

# 扫描节奏 (app.py) — 跑完歇 5s 再跑，不是固定间隔触发
SCAN_MIN_GAP_SECONDS = 5        # 周期 = 单轮耗时 + 5s
IDLE_POLL_SECONDS    = 60       # 非交易时段的空转检查间隔

# HTTP 层自动重试
urllib3.Retry(total=2, backoff_factor=0.3, status_forcelist=[502, 503, 504])
```

> ⚠ `easyquotation` 库内部所有请求都**不传 timeout**（`helpers.update_stock_codes`
> 与 `basequotation.get_stocks_by_range`）。`datasources/easyquotation_ds.py`
> 负责把超时强制注入这两条路径 —— 换宿主机/出口 IP 后最容易在这里挂死。
> 新增任何绕过 `SmartSession` 的第三方 HTTP 调用时，务必确认它有超时。

## 部署

### Docker (Hugging Face Spaces)

```bash
docker build -t ath-tracker .
docker run -p 7860:7860 ath-tracker
```

访问 `http://localhost:7860` 查看报告。

### 本地运行

```bash
pip install -r requirements.txt
python scan_once.py         # 跑一轮完整扫描并生成报告 (退出码 0成功/2跳过/1出错)
python fetch_data.py        # 只跑数据流水线
python generate_report.py   # 只从已有 JSON 生成报告
python app.py               # 启动服务 + 定时任务
```

### 环境变量 (可选)

| 变量 | 用途 |
|------|------|
| `R2_ENDPOINT` | Cloudflare R2 端点 |
| `R2_ACCESS_KEY` | R2 Access Key |
| `R2_SECRET_KEY` | R2 Secret Key |
| `R2_BUCKET` | R2 Bucket 名称 |
| `KEEP_ALIVE_URL` | Hugging Face Spaces 保活 URL |
| `LOG_LEVEL` | 日志级别，默认 `INFO`；设 `DEBUG` 输出全部过程日志 |
| `VERBOSE_SCAN` | 设 `1` 打开逐步骤 INFO 日志（默认只留每轮 2 行摘要） |
| `ACCESS_LOG` | 设 `1` 打开 `/api/status`、`/healthz` 的访问日志（默认过滤） |
| `CACHE_DIR` | TTL 缓存目录，默认 `<repo>/.http_cache` |
| `DISABLE_CACHE` | 设 `1` 全局关闭 TTL 缓存（排查数据问题时用） |
| `RATE_PER_SECOND` | 每域名每秒请求上限，默认 `8` |
| `PROXY_POOL` | 逗号分隔的代理地址；**留空 = 不启用（默认）** |
| `PROXY_DOMAINS` | 只对这些域名走代理（逗号分隔子串匹配）；留空 = 全部走代理 |
| `PROXY_COOLDOWN` | 代理失败后的摘除时长，秒，默认 `120` |

### 反爬与请求量

从单一海外 IP 打这些接口，被限流/封禁是主要风险。四道措施：

| 措施 | 位置 | 说明 |
|------|------|------|
| 默认 User-Agent | `DEFAULT_HEADERS` | 原先什么都不设 = 所有请求带着 `python-requests/2.x` 出去，这是最容易被 WAF 识别的指纹 |
| 指数退避 | `SmartSession._check_ban` | 403/429/418 后 15s → 30s → … → 600s，成功即清零。原来固定 5s 就继续打，正是把软限流熬成硬封禁的做法 |
| 退避期快速失败 | `SmartSession._check_backoff` | 退避期内立刻抛 `SourceBackoff` 而不是睡等，让 `@datasource` 立即降级到备用源，而不是占死一个 worker |
| 每域名限速 | `RATE_PER_SECOND` | 从 50/s 降到 8/s |

**TTL 缓存**（`datasources/cache.py`）削减重复请求。必须落盘 —— 每轮扫描都是新子进程，
内存缓存跨轮命中率为零。

| 数据 | TTL | 理由 |
|------|-----|------|
| 数据源连通性 | 180s | 8 个请求 + ~11s/轮，可达性不会每分钟变 |
| 交易日历 | 6h | 一天只变一次 |
| 人气排名 | 150s | 上游本身分钟级更新，这段占 ~17s |
| 个股概念标签 | 90s | 标签几个月才变，但返回值里的板块涨跌幅是实时的，故意取短 |

**以下数据一律不缓存**，缓存会直接让选股结果失真：实时行情（今日最高价是新高判定的左值）、
当日涨跌停池、verify 阶段的日K/月K。

### 代理池

不配置 `PROXY_POOL` 时代理逻辑完全不参与请求路径，行为与没有该功能时一致。
配置后按轮换取用，失败的代理自动摘除 `PROXY_COOLDOWN` 秒；日志中代理密码会脱敏。

```bash
PROXY_POOL=http://user:pass@1.2.3.4:8080,socks5://5.6.7.8:1080
PROXY_DOMAINS=10jqka.com.cn,eastmoney.com   # 可选：只让这些域名走代理
```

### 日志量

盘中每轮约 55 秒、一天 ~370 轮。默认全 INFO 时单轮 ~60 行、一天 2 万多行，
加上前端每几秒轮询 `/api/status` 的访问日志，容器日志只涨不降 ——
HF Spaces 上没法配 docker 的 log rotation，只能从源头减量。

默认每轮只留两行：

```
2026-07-29 11:28:54 [INFO] 扫描完成 | 新高 3 只 | 涨停 58 跌停 21 炸板 21.6% | 周期 回暖 | 数据源 8/8
2026-07-29 11:28:54 [INFO] 最近更新: 2026-07-29 11:28:54 CST  (耗时 50.1s)
```

所有 WARNING / ERROR 一律保留，非交易时段的"跳过扫描"只在状态切换时打一次
（原来每 60 秒一条，一夜上千行）。排查问题时设 `VERBOSE_SCAN=1` 即可恢复全部
过程日志，不需要改代码重新构建镜像。

## 依赖

| 包 | 用途 |
|----|------|
| easyquotation | A 股代码列表 & 实时行情 |
| requests | HTTP 客户端 (共享连接池) |
| fastapi + uvicorn | Web 服务 |


## 免责声明

本项目仅供学习研究使用，不构成任何投资建议。股市有风险，投资需谨慎。
