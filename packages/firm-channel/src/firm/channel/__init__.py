"""firm-channel — database-backed publish/subscribe for Python.

from firm.channel import Channel

ps = Channel(database_url="sqlite:///channel.db")
ps.subscribe("room:42", lambda payload: print(payload))
ps.broadcast("room:42", b'{"hello": "world"}')
"""

from __future__ import annotations

from .channel import Channel
from .s3 import S3Channel

__version__ = "1.2.0"

__all__ = ["Channel", "S3Channel", "__version__"]
