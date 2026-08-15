#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
datasources 包 - 请求基础设施 & 数据源抽象

所有 HTTP 请求经由 SmartSession 统一管理:
  - 域名级令牌桶限速 (防 IP ban)
  - 自动检测 403/429 并降速
  - transport 层重试 (502/503/504)
  - 代理池 (预留接口)
  - 默认超时

所有多源 fallback 经由 @datasource 装饰器声明:
  - 按 _source_health 跳过不可达源
  - 依次尝试直到获得非 None 结果
  - 全部失败时执行被装饰函数体 (返回默认值)
"""

import json
import logging
import time
import threading
import functools
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from urllib.parse import urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger('datasources')

# 抑制 urllib3 传输层重试日志 — 应用层 @retry 和健康检查已报告最终结果
logging.getLogger('urllib3.util.retry').setLevel(logging.ERROR)
logging.getLogger('urllib3.connectionpool').setLevel(logging.ERROR)


# =====================================================================
#  错误分类 — 所有模块统一使用
# =====================================================================

def _innermost(msg):
    """从 urllib3 层层包裹的报错里抽出最内层的真实原因。

    典型形态:
      HTTPSConnectionPool(host='x', port=443): Max retries exceeded with url: /a
      (Caused by ProtocolError('Connection aborted.',
       RemoteDisconnected('Remote end closed connection without response')))
    只取 "Caused by" 之后的部分，避免日志里全是重复的 host/url 噪音。
    """
    marker = 'Caused by '
    idx = msg.find(marker)
    inner = msg[idx + len(marker):] if idx >= 0 else msg
    return inner.strip().rstrip(')').strip()[:160] or '未知'


def classify_error(e):
    """将异常分类为可读的错误类型字符串。

    分类:
      - 连接超时:   ConnectTimeout — 无法建立连接 (服务器不可达/IP被墙)
      - 读取超时:   ReadTimeout — 连接成功但响应太慢 (数据量大/服务端慢)
      - DNS解析失败: 域名无法解析 (网络断开/域名错误)
      - 连接被拒绝: 服务器主动拒绝连接 (端口未开/防火墙)
      - 连接被重置: 服务器中断连接 (IP被封/WAF拦截)
      - 网络不通:   其他连接层错误
      - IP被封:     HTTP 403 — 反爬/IP黑名单
      - 请求过频:   HTTP 429 — 触发限流
      - 反爬拦截:   HTTP 418 — JS验证未通过
      - 数据异常:   ValueError — 响应格式不符合预期
      - 解析错误:   JSON/HTML解析失败
    """
    from requests.exceptions import (
        ConnectionError as ReqConnErr, Timeout, ReadTimeout, ConnectTimeout
    )

    if type(e).__name__ == 'SourceBackoff':
        return f"反爬退避中({e})"
    if isinstance(e, ConnectTimeout):
        return "连接超时(服务器不可达)"
    if isinstance(e, (ReadTimeout, Timeout)):
        return "读取超时(响应过慢)"
    # concurrent.futures.TimeoutError (Python 3.11+ 是 builtin TimeoutError 的别名,
    # 而 TimeoutError 继承 OSError) — 必须在 OSError 之前检查
    if type(e).__name__ == 'TimeoutError' and not isinstance(e, (ReqConnErr, Timeout)):
        return "批量任务超时(线程池等待超限)"
    if isinstance(e, (ReqConnErr, ConnectionError, OSError)):
        msg = str(e)
        if 'Name or service not known' in msg or 'getaddrinfo' in msg:
            return "DNS解析失败(网络断开或域名错误)"
        if 'Connection refused' in msg:
            return "连接被拒绝(端口未开或防火墙)"
        if 'Connection reset' in msg or 'reset by peer' in msg:
            return "连接被重置(疑似IP被封)"
        if 'Max retries exceeded' in msg:
            # urllib3 wraps the real error
            if 'NameResolutionError' in msg or 'getaddrinfo' in msg:
                return "DNS解析失败(网络断开或域名错误)"
            if 'Connection refused' in msg:
                return "连接被拒绝(端口未开或防火墙)"
            if 'timed out' in msg or 'Timeout' in msg:
                return "连接超时(重试耗尽)"
            if 'RemoteDisconnected' in msg or 'without response' in msg:
                return "服务端主动断开连接(RemoteDisconnected)"
            if 'SSLError' in msg or 'TLS' in msg:
                return "TLS握手失败(重试耗尽)"
            # 兜底分类必须带上真实异常，否则这里是个黑洞:
            # 原来所有说不清的连接错误都打成"网络不通(重试耗尽)"，
            # 完全无法判断到底是限流、服务端抖动还是配置问题。
            return f"连接失败(重试耗尽): {_innermost(msg)}"
        return f"网络不通({type(e).__name__}: {msg[:120]})"
    if isinstance(e, json.JSONDecodeError):
        return "JSON解析失败(响应非JSON格式)"
    if isinstance(e, ValueError):
        return f"数据异常({e})"
    if isinstance(e, KeyError):
        return f"字段缺失({e})"
    return f"{type(e).__name__}: {e}"


def classify_http_status(status_code):
    """将HTTP状态码分类为错误描述，正常返回None。"""
    if status_code == 403:
        return "IP被封或反爬拦截(HTTP 403)"
    if status_code == 429:
        return "请求过频被限流(HTTP 429)"
    if status_code == 418:
        return "反爬JS验证未通过(HTTP 418)"
    if 500 <= status_code < 600:
        return f"服务端错误(HTTP {status_code})"
    if 400 <= status_code < 500:
        return f"客户端错误(HTTP {status_code})"
    return None


# =====================================================================
#  Config
# =====================================================================
import os

MAX_WORKERS = 30
POOL_SIZE = 100
TIMEOUT = 8        # 普通 API 请求
TIMEOUT_LONG = 15  # 数据量较大的 API 请求 (板块排名、热度等)

# 默认请求头。原先什么都不设 —— 也就是所有请求都带着 requests 默认的
# "python-requests/2.x" 出去，这是最容易被 WAF 一眼识别拦下的指纹，
# 比请求频率危险得多 (同花顺部分接口已经需要跑 JS 生成 v cookie 才能过)。
# Session 级请求头会被各模块传入的 headers 按 key 覆盖，不影响现有逻辑。
DEFAULT_HEADERS = {
    'User-Agent': ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
                   'AppleWebKit/537.36 (KHTML, like Gecko) '
                   'Chrome/126.0.0.0 Safari/537.36'),
    'Accept': '*/*',
    'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
    'Connection': 'keep-alive',
}

# 每域名每秒请求数上限。
#
# !! 别再想当然地往下调 !!  这个值和 BATCH_TIMEOUT 是乘法关系:
# 同一域名下单批次能完成的请求数上限 = RATE_PER_SECOND × 批次超时。
# 超过就必然被截断，而且是**静默**截断 —— 结果是数据缺失，不是报错。
#
# 决定下限的是冷启动: 容器重建后 historical_highs.json 没了，
# 要重新拉全市场 ~5000 只月K (BATCH_TIMEOUT['large']):
#     50/s -> 100s   充裕
#     20/s -> 250s   网络一抖就超预算，缓存建不完
#      8/s -> 625s   必然失败
# 缓存建不完 = find_new_high_stocks 的 Pass 1 筛不出候选 = 新高 0 只。
# 更糟的是扫描被硬超时强杀时进度不落盘，下一轮从头再来，永远建不起来。
#
# 曾经把它降到 8 又降到 20，两天线上日志里**一次 403/429 都没有** ——
# 所有失败都是 RemoteDisconnected / 读超时，即服务端抖动，不是限流。
# 也就是说降速在解决一个不存在的问题，代价是搞挂冷启动。
# 保持原项目的 50/s；真出现限流时 SmartSession 的指数退避会接管，
# 那时才有依据往下调 (日志里会有 [session] ... 退避)。
RATE_PER_SECOND = float(os.environ.get('RATE_PER_SECOND', '50'))

# 被判定为反爬拦截 (403/429/418) 后的退避。原来固定 5 秒就继续打 ——
# 这正是把"软限流"熬成"硬封禁"的标准做法。改为指数退避，
# 且退避期内直接快速失败 (不阻塞线程)，让 @datasource 立刻降级到备用源。
BAN_BACKOFF_BASE = 15.0
BAN_BACKOFF_MAX = 600.0


class SourceBackoff(Exception):
    """该域名正处于反爬退避期 —— 立即失败以便上层降级到备用数据源。

    刻意不去 sleep 等待: 退避可能长达数分钟，睡在这里会占死一个 worker，
    而 @datasource 本来就有备用源可用。
    """


class RealtimeUnavailable(Exception):
    """实时行情整体拿不到 —— 本轮应干净跳过，而不是抛栈把整轮打挂。

    实时行情是新高判定的左值 (今日最高价)，缺了就没法判定，
    没有降级空间。但它也不该以未捕获异常的形式冒到顶层:
    那样日志里是一大坨 traceback + exit=1，看着像程序崩了，
    实际只是上游抖了一下，下一轮就好。
    """


# =====================================================================
#  bounded_pool — 不等待卡死 worker 的线程池
# =====================================================================
@contextmanager
def bounded_pool(max_workers):
    """线程池，但退出时不等待卡住的 worker。

    默认的 `with ThreadPoolExecutor(...)` 退出时会 shutdown(wait=True)，
    一直等到所有 worker 结束 —— 这让 as_completed(timeout=...) 形同虚设:
    超时后 f.cancel() 只能取消还没开始的任务，已经在跑的取消不掉，
    于是一个挂死的请求就能把整条流水线拖住 (进而拖住整个调度器)。

    改成不等待 + 取消排队任务后，BATCH_TIMEOUT 才真正是上限。
    代价是可能泄漏几个卡住的线程 —— 扫描跑在一次性子进程里 (scan_once.py)，
    进程退出时会连同它们一起回收。

    放在基础设施层而不是 aggregator: 各数据源模块也要用，
    而它们不能反向 import aggregator (循环依赖)。
    """
    executor = ThreadPoolExecutor(max_workers=max_workers)
    try:
        yield executor
    finally:
        executor.shutdown(wait=False, cancel_futures=True)

# 批量任务超时 (秒) — ThreadPoolExecutor as_completed / future.result
# 单次 HTTP 超时 8s，重试 2 次最坏 ~25s/请求；10-30 线程并发下:
#   50 只新高股 → ceil(50/10)*25 ≈ 12.5s (极端)，正常 2-5s
#   200 只 → ceil(200/30)*25 ≈ 17s (极端)
# 增量扫描各步骤串行累计需控制在 ~50s 内，因此:
BATCH_TIMEOUT = {
    'large':  300,   # 月K全量扫描 ~5000只 (仅首次，有缓存后跳过)
    'medium': 15,    # 验证、换手率、人气 (~50-200只，10-30线程并发)
    'small':  12,    # 概念、公告、日K预取
    'mini':   10,    # 行业排名 ~84只
}

# 候选验证的保底秒数 (见 budget() 的 floor 参数)。候选通常只有几到几十只、
# 20 线程并发，10s 足够验完；给它保底是为了让"新高 0 只"永远意味着
# 真的没有新高，而不是没验完。
CORE_VERIFY_FLOOR = 10.0


# =====================================================================
#  全局截止时间 — 单轮扫描的硬预算
# =====================================================================
# 各批次预算相加会超过一分钟，靠"估计"永远保证不了单轮时长。
# 改成自顶向下: 扫描开始时定一个截止时刻，之后每个批次能用的时间
# 是 min(自己的预算, 距截止还剩多少)，可选阶段在时间不够时直接跳过。
# 这样单轮时长是**构造出来的上界**，不是观测出来的经验值。
_deadline = None


def set_deadline(monotonic_ts):
    """设定本轮扫描的截止时刻 (time.monotonic 时间戳)。None 表示不限时。"""
    global _deadline
    _deadline = monotonic_ts


def time_left():
    """距截止还剩多少秒。未设截止时返回 inf。"""
    if _deadline is None:
        return float('inf')
    return _deadline - time.monotonic()


def budget(key, reserve=0.0, floor=0.0):
    """本批次实际可用秒数 = min(该批次预算, 剩余时间 - 预留)。

    Args:
        reserve: 给后续必做步骤预留的秒数，不让本批次吃光。
        floor:   核心批次的保底秒数，**可以突破截止时刻**。

    floor 存在的理由: 没有它时，预算耗尽的批次会拿到 1.0s 兜底值，而 1 秒
    对一个网络批次等于必然超时、零产出。核心链路 (候选验证) 零产出的后果
    是"新高 0 只"覆盖掉上一轮的正确结果 —— 线上真实发生过:

        [budget] 剩余 -0.0s，跳过人气排名/行业涨跌幅   ← 上一轮已经吃穿
        候选验证超时(1.0s): 0/6完成                    ← 本轮核心被饿死
        扫描完成 | 新高 0 只                           ← 好数据被覆盖

    可选阶段超时只是少点装饰，核心阶段超时是数据错误，两者不该共用同一个
    兜底值。单轮总时长的硬上限由 app.py 的子进程 kill 兜底，不靠这里。
    """
    b = BATCH_TIMEOUT[key]
    left = time_left()
    if left == float('inf'):
        return b
    return max(1.0, floor, min(b, left - reserve))


# =====================================================================
#  代理池 — 默认完全不启用
# =====================================================================
class _ProxyPool:
    """轮换代理池，失效代理自动摘除一段时间。

    不配置 PROXY_POOL 时 from_env() 返回 None，整条代理逻辑不参与请求路径，
    行为与没有这个功能时完全一致。

    环境变量:
        PROXY_POOL          逗号分隔的代理地址，如
                            http://user:pass@1.2.3.4:8080,socks5://5.6.7.8:1080
                            留空 = 不启用 (默认)
        PROXY_DOMAINS       只对这些域名走代理 (逗号分隔子串匹配)。
                            留空 = 所有请求都走代理
        PROXY_COOLDOWN      代理失败后的摘除时长，秒 (默认 120)
    """

    def __init__(self, proxies, only_domains=None, cooldown=120.0):
        self._proxies = list(proxies)
        self._only_domains = [d.strip() for d in (only_domains or []) if d.strip()]
        self._cooldown = cooldown
        self._cursor = 0
        self._disabled_until = {}   # proxy -> timestamp
        self._lock = threading.Lock()

    @classmethod
    def from_env(cls):
        raw = os.environ.get('PROXY_POOL', '').strip()
        if not raw:
            return None
        proxies = [p.strip() for p in raw.split(',') if p.strip()]
        if not proxies:
            return None
        only = os.environ.get('PROXY_DOMAINS', '').strip()
        cooldown = float(os.environ.get('PROXY_COOLDOWN', '120'))
        pool = cls(proxies, only.split(',') if only else None, cooldown)
        logger.info(f"[proxy] 代理池已启用: {len(proxies)} 个代理"
                    f"{f', 仅限域名 {only}' if only else ''}")
        return pool

    def _applies_to(self, domain):
        if not self._only_domains:
            return True
        return any(d in domain for d in self._only_domains)

    def acquire(self, domain):
        """取一个可用代理；无可用代理时返回 None (直连)。"""
        if not self._applies_to(domain):
            return None
        now = time.monotonic()
        with self._lock:
            for _ in range(len(self._proxies)):
                proxy = self._proxies[self._cursor % len(self._proxies)]
                self._cursor += 1
                until = self._disabled_until.get(proxy)
                if until is None or now >= until:
                    self._disabled_until.pop(proxy, None)
                    return proxy
        logger.warning("[proxy] 所有代理均在冷却中，本次请求直连")
        return None

    def report_failure(self, proxy):
        with self._lock:
            self._disabled_until[proxy] = time.monotonic() + self._cooldown
        logger.warning(f"[proxy] 代理失败，冷却 {self._cooldown:.0f}s: "
                       f"{_mask_proxy(proxy)}")


def _mask_proxy(url):
    """打日志时隐去代理里的账号密码。"""
    try:
        parsed = urlparse(url)
        if parsed.password:
            netloc = f"{parsed.username}:***@{parsed.hostname}"
            if parsed.port:
                netloc += f":{parsed.port}"
            return f"{parsed.scheme}://{netloc}"
    except Exception:
        pass
    return url


# =====================================================================
#  SmartSession — 所有 HTTP 请求的唯一出口
# =====================================================================
class SmartSession:
    """带限速、防 ban 检测、代理支持的 HTTP Session。

    用法与 requests.Session 一致 (get / post)，内部自动处理:
      1. 域名级令牌桶限速
      2. 403/429/418 检测 & 自动降速
      3. transport 层 retry (502/503/504)
      4. 代理池 (通过 set_proxies 配置)
      5. 默认超时
    """

    def __init__(self, default_timeout=TIMEOUT, rate_per_second=RATE_PER_SECOND,
                 proxies=None):
        # Transport retry
        retry_policy = Retry(
            total=2,
            backoff_factor=0.3,
            status_forcelist=[502, 503, 504],
            allowed_methods=['GET', 'POST'],
            raise_on_status=False,
        )
        adapter = HTTPAdapter(
            pool_connections=MAX_WORKERS,
            pool_maxsize=MAX_WORKERS,
            max_retries=retry_policy,
        )
        self._session = requests.Session()
        self._session.mount("https://", adapter)
        self._session.mount("http://", adapter)
        self._session.headers.update(DEFAULT_HEADERS)

        self._default_timeout = default_timeout
        self._proxies = proxies
        self._proxy_pool = _ProxyPool.from_env()

        # Per-domain rate limiting (token bucket)
        self._rate_per_second = rate_per_second
        self._domain_buckets = {}   # domain -> [tokens, last_refill_time]
        self._bucket_lock = threading.Lock()

        # Per-domain backoff (when ban detected)
        self._backoff = {}          # domain -> backoff_until (timestamp)
        self._ban_strikes = {}      # domain -> 连续被拦次数 (用于指数退避)

    # --- Public API (drop-in replacement for requests.Session) ---

    def get(self, url, **kwargs):
        return self._request('GET', url, **kwargs)

    def post(self, url, **kwargs):
        return self._request('POST', url, **kwargs)

    def mount(self, prefix, adapter):
        self._session.mount(prefix, adapter)

    # --- Proxy management ---

    def set_proxies(self, proxies):
        """设置代理。proxies: dict like {'https': 'http://...'} 或 None 清除。"""
        self._proxies = proxies

    # --- Internal ---

    def _request(self, method, url, **kwargs):
        domain = urlparse(url).hostname or ''
        self._check_backoff(domain)
        self._wait_rate_limit(domain)
        kwargs.setdefault('timeout', self._default_timeout)

        proxy = None
        if self._proxies:
            kwargs.setdefault('proxies', self._proxies)
        elif self._proxy_pool:
            proxy = self._proxy_pool.acquire(domain)
            if proxy:
                kwargs.setdefault('proxies', {'http': proxy, 'https': proxy})

        try:
            resp = self._session.request(method, url, **kwargs)
        except Exception:
            if proxy:
                self._proxy_pool.report_failure(proxy)
            raise

        self._check_ban(resp, domain, proxy)
        return resp

    def _check_backoff(self, domain):
        """处于反爬退避期时立即抛错，而不是睡在这里等。

        睡等会占死一个 worker 长达数分钟，而 @datasource 本来就能降级到
        备用源 —— 快速失败才能让降级真正生效。
        """
        with self._bucket_lock:
            until = self._backoff.get(domain)
            if until is None:
                return
            remaining = until - time.monotonic()
            if remaining <= 0:
                del self._backoff[domain]
                return
        raise SourceBackoff(f"{domain} 处于反爬退避期，剩余 {remaining:.0f}s")

    def _wait_rate_limit(self, domain):
        """令牌桶限速: 每域名每秒 rate_per_second 个请求。"""
        with self._bucket_lock:
            now = time.monotonic()

            if domain not in self._domain_buckets:
                self._domain_buckets[domain] = [self._rate_per_second, now]
                return

            tokens, last_refill = self._domain_buckets[domain]
            elapsed = now - last_refill
            tokens = min(self._rate_per_second,
                         tokens + elapsed * self._rate_per_second)

            if tokens < 1.0:
                sleep_time = (1.0 - tokens) / self._rate_per_second
                self._domain_buckets[domain] = [0.0, now]
                # Release lock during sleep
                self._bucket_lock.release()
                try:
                    time.sleep(sleep_time)
                finally:
                    self._bucket_lock.acquire()
                now = time.monotonic()
                tokens = 1.0

            self._domain_buckets[domain] = [tokens - 1.0, now]

    def _check_ban(self, resp, domain, proxy=None):
        """检测疑似反爬拦截，指数退避。

        连续被拦时退避时间翻倍 (15s → 30s → 60s ... 上限 600s)，
        请求成功则清零。固定短退避会不断去戳一个已经在限流你的服务，
        很容易把临时限流升级成长期封禁。
        """
        if resp.status_code in (403, 429, 418):
            reason = classify_http_status(resp.status_code)
            with self._bucket_lock:
                strikes = self._ban_strikes.get(domain, 0) + 1
                self._ban_strikes[domain] = strikes
                delay = min(BAN_BACKOFF_BASE * (2 ** (strikes - 1)), BAN_BACKOFF_MAX)
                self._backoff[domain] = time.monotonic() + delay
            logger.warning(f"[session] {domain}: {reason} (第{strikes}次), "
                           f"退避 {delay:.0f}s，期间降级到备用源")
            if proxy and self._proxy_pool:
                self._proxy_pool.report_failure(proxy)
        elif resp.status_code < 400:
            with self._bucket_lock:
                if domain in self._ban_strikes:
                    del self._ban_strikes[domain]


# Singleton — 所有数据源模块 import 此实例
session = SmartSession()


# =====================================================================
#  @retry — 应用层重试装饰器
# =====================================================================
def _target_hint(args):
    """从调用参数里挑一个能定位问题的短标识，如股票代码。

    必须限长: 有些被装饰的函数第二个参数是整份股票代码表 (5000+ 项)，
    直接 format 进日志会往每条 WARNING 里灌几十 KB。
    """
    for a in args[1:2] or args[:1]:
        if isinstance(a, str) and 0 < len(a) <= 16:
            return f"({a})"
        if isinstance(a, (list, tuple, set, dict)):
            return f"({len(a)}项)"
    return ""


def retry(retries=2, delay=0.3, backoff=2, default=None):
    """指数退避重试。

    Args:
        retries: 最大重试次数 (不含首次)
        delay: 首次重试等待秒数
        backoff: 退避倍数
        default: 全部失败后的返回值
    """
    def decorator(fn):
        # 三个数据源模块里的函数同名 (都叫 fetch_monthly_kline / fetch_daily_kline)，
        # 只打函数名根本分不清是哪个源失败了 —— 必须带上模块名。
        source = fn.__module__.rsplit('.', 1)[-1]
        label = f"{source}.{fn.__name__}"

        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            wait = delay
            for attempt in range(1 + retries):
                try:
                    return fn(*args, **kwargs)
                except SourceBackoff as e:
                    # 退避期内重试毫无意义 —— 只会白等，还挡住降级路径
                    logger.debug(f"[retry] {label} 跳过重试: {e}")
                    return default
                except Exception as e:
                    err_type = classify_error(e)
                    if attempt < retries:
                        logger.debug(f"[retry] {label} 第{attempt+1}次失败: "
                                     f"{err_type}, {wait:.1f}s后重试...")
                        time.sleep(wait)
                        wait *= backoff
                    else:
                        logger.warning(f"[retry] {label}{_target_hint(args)} "
                                       f"{1+retries}次尝试均失败: {err_type}")
            return default
        return wrapper
    return decorator


# =====================================================================
#  @datasource — 多源 fallback 装饰器
# =====================================================================

# 数据源健康状态 (每轮扫描由 aggregator.check_datasource_health 更新)
# 按域名/功能分组，粒度细于"整个数据源"，避免一个域名挂导致全部跳过
# 默认 True (乐观): 首次 health check 之前所有源均可尝试
_source_health = {
    'ths_kline':   True,   # d.10jqka.com.cn          — K线 (主源)
    'em_kline':    True,   # push2his.eastmoney.com   — K线
    'em_pool':     True,   # push2ex.eastmoney.com    — 涨停/跌停/炸板池
    'em_market':   True,   # push2.eastmoney.com      — 涨跌家数/实时行情
    'tencent':     True,   # web.ifzq.gtimg.cn        — K线
    'ths_pool':    True,   # data.10jqka.com.cn       — 涨停池/概念热度/最热题材
    'ths_concept': True,   # d.10jqka.com.cn          — 个股概念标签/行业排名
    'ths_rank':    True,   # eq.10jqka.com.cn         — 个股热度排名
}


def set_source_health(health_dict):
    """更新数据源健康状态 (由 aggregator.check_datasource_health 调用)。"""
    global _source_health
    _source_health = dict(health_dict)


def get_source_health():
    """获取当前数据源健康状态。"""
    return dict(_source_health)


def datasource(*sources):
    """多源 fallback 装饰器。

    按 _source_health 跳过不可达源，依次尝试直到获得非 None 结果。
    全部失败时执行被装饰函数体 (通常返回默认值)。

    Args:
        *sources: (health_key, callable) 元组序列
            health_key: 对应 _source_health 的 key，如 'eastmoney'
                        传 None 表示不检查健康状态 (始终尝试)
            callable: 签名须与被装饰函数一致的获取函数

    Usage:
        @datasource(
            ('eastmoney', eastmoney.fetch_monthly_kline),
            ('tencent',   tencent.fetch_monthly_kline),
        )
        def fetch_monthly_kline(prefix, code):
            return None   # 所有源都失败时的默认值
    """
    def decorator(fn):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            for health_key, fetch_fn in sources:
                # 跳过不可达源
                if health_key and not _source_health.get(health_key, False):
                    continue
                try:
                    result = fetch_fn(*args, **kwargs)
                    if result is not None:
                        return result
                except Exception as e:
                    err_type = classify_error(e)
                    logger.debug(f"[fallback] {fetch_fn.__name__} 失败: {err_type}")
            # 所有源都失败或不可达，执行原函数体 (返回默认值)
            return fn(*args, **kwargs)
        return wrapper
    return decorator
