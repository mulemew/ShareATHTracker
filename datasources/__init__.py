#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
datasources 包 - 共享配置和 HTTP session
"""

import requests
from requests.adapters import HTTPAdapter

# --- Config ---
MAX_WORKERS = 30
POOL_SIZE = 100
TIMEOUT = 8

# Shared session for all datasource modules
_adapter = HTTPAdapter(pool_connections=MAX_WORKERS, pool_maxsize=MAX_WORKERS)
session = requests.Session()
session.mount("https://", _adapter)
session.mount("http://", _adapter)
