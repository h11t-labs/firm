"""firm-cache — database-backed cache store for Python.

from firm.cache import Cache

cache = Cache(database_url="sqlite:///cache.db")
cache.set("k", "v")
cache.get("k")
cache.fetch("expensive", lambda: compute())
"""

from __future__ import annotations

from .s3 import S3Cache
from .serialization import JSONCoder, MsgpackCoder, PickleCoder, generate_key
from .store import Cache

__version__ = "1.3.0"

__all__ = [
    "Cache",
    "JSONCoder",
    "MsgpackCoder",
    "PickleCoder",
    "S3Cache",
    "__version__",
    "generate_key",
]
