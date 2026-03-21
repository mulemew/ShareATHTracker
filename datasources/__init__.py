#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
datasources 包 - 共享配置和 HTTP session
"""

import logging
import time

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger('datasources')

# --- Config ---
MAX_WORKERS = 30
POOL_SIZE = 100
TIMEOUT = 8

# --- Retry policy (connection errors & 502/503/504) ---
_retry = Retry(
    total=2,
    backoff_factor=0.3,
    status_forcelist=[502, 503, 504],
    allowed_methods=['GET', 'POST'],
    raise_on_status=False,
)

# Shared session for all datasource modules
_adapter = HTTPAdapter(
    pool_connections=MAX_WORKERS,
    pool_maxsize=MAX_WORKERS,
    max_retries=_retry,
)
session = requests.Session()
session.mount("https://", _adapter)
session.mount("http://", _adapter)
