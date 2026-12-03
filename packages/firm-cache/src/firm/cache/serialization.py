"""Value coders + optional encryption.

A coder turns a cached value into bytes and back. **JSON is the default**: it covers typical
cache payloads and is safe to decode no matter who managed to write the table. ``MsgpackCoder``
covers the same value shapes in a more compact binary form (and is likewise safe to decode).
``PickleCoder`` handles arbitrary Python objects but executes code on load — opt in only when
every writer to the cache table is fully trusted. Wrapping a coder with
:func:`build_encrypted_coder` encrypts the serialized bytes at rest with AES-256-GCM (keys from
:func:`generate_key`). Legacy Fernet keys (AES-128-CBC) are still accepted so existing rows stay
readable; pass a list of keys to rotate: encrypts with the first, decrypts with any.
"""

from __future__ import annotations

import base64
import json
import os
import pickle  # opt-in only; see PickleCoder
import warnings
from collections.abc import Sequence
from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class Coder(Protocol):
    def dumps(self, value: Any) -> bytes: ...
    def loads(self, data: bytes) -> Any: ...


class PickleCoder:
    """Serializes arbitrary Python objects — at a price: ``pickle.loads`` executes code, so
    anyone who can write the cache table gains code execution in every process that reads it.
    Not the default for that reason; opt in only when the database is fully trusted."""

    def dumps(self, value: Any) -> bytes:
        return pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)

    def loads(self, data: bytes) -> Any:
        return pickle.loads(data)  # noqa: S301 -- opt-in coder; trusted-by-contract, see class docstring


class JSONCoder:
    def dumps(self, value: Any) -> bytes:
        return json.dumps(value).encode("utf-8")

    def loads(self, data: bytes) -> Any:
        return json.loads(data.decode("utf-8"))


# Every msgpack payload carries this one-byte tag. 0xc1 is the single byte msgpack itself
# never emits ("never used" in the spec), so a tagged payload can't be mistaken for a bare
# msgpack one — and no UTF-8 text, hence no JSON row, can start with it either. Without the
# tag, switching a live cache from the JSON default silently *misreads* rather than missing:
# JSON writes the int 1 as b"1", whose single byte 0x31 is a perfectly valid msgpack fixint 49.
# Counters are exactly the values small enough to hit that, and `increment` would persist the
# corruption. Costs one byte per entry; readers outside firm must strip it.
_MSGPACK_TAG = b"\xc1"


class MsgpackCoder:
    """Binary alternative to :class:`JSONCoder`: the same value shapes (dict/list/str/number/
    bool/None, plus raw ``bytes``) in smaller rows, and likewise no code execution on load.

    Two differences from JSON worth knowing: ``bytes`` round-trip as ``bytes`` instead of
    needing an encoding, and dict keys must be ``str``/``bytes`` — msgpack's unpacker rejects
    other key types by default (a hash-flooding guard that matters precisely because the cache
    table may be writable by others), so a dict keyed by ints writes fine but reads back as a
    miss. Requires the ``msgpack`` extra.
    """

    def __init__(self) -> None:
        try:
            import msgpack
        except ImportError as exc:
            raise ImportError(
                'The msgpack cache coder requires "msgpack". Install the msgpack extra: '
                'pip install "firm-cache[msgpack]"'
            ) from exc
        self._msgpack = msgpack

    def dumps(self, value: Any) -> bytes:
        return _MSGPACK_TAG + bytes(self._msgpack.packb(value))

    def loads(self, data: bytes) -> Any:
        if data[:1] != _MSGPACK_TAG:
            raise ValueError("not a msgpack payload written by MsgpackCoder")
        return self._msgpack.unpackb(data[1:])


#: Prefix that marks an AES-256-GCM key (vs. a bare legacy Fernet key, which has the same length).
KEY_PREFIX = "aes256gcm:"
_AES_KEY_BYTES = 32
_NONCE_BYTES = 12
# First byte of every AES-256-GCM row (also bound as associated data). Fernet tokens are
# URL-safe base64 text, so they can never start with this non-ASCII byte: the two formats
# coexist in one table and each row says which one it is.
_AESGCM_TAG = b"\xa2"


def generate_key() -> str:
    """Return a new random AES-256-GCM cache key (``"aes256gcm:<base64>"``); store it securely."""
    return KEY_PREFIX + base64.urlsafe_b64encode(os.urandom(_AES_KEY_BYTES)).decode("ascii")


def _parse_aes_key(key: str | bytes) -> bytes | None:
    """The raw 32-byte key for an ``aes256gcm:`` key, or ``None`` for a legacy Fernet key."""
    text = key.decode("ascii") if isinstance(key, bytes) else key
    if not text.startswith(KEY_PREFIX):
        return None
    raw = base64.urlsafe_b64decode(text[len(KEY_PREFIX) :])
    if len(raw) != _AES_KEY_BYTES:
        raise ValueError(f"an {KEY_PREFIX} key must decode to {_AES_KEY_BYTES} bytes")
    return raw


class _Cipher:
    """Encrypts with the first configured key; decrypts a row with any key of its format."""

    def __init__(self, keys: Sequence[str | bytes]) -> None:
        from cryptography.fernet import Fernet, MultiFernet
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM

        aes: list[Any] = []
        fernets: list[Any] = []
        for k in keys:
            raw = _parse_aes_key(k)
            if raw is not None:
                aes.append(AESGCM(raw))
            else:
                fernets.append(Fernet(k))
        self._aes = aes
        self._fernet = MultiFernet(fernets) if fernets else None
        self.writes_aes = _parse_aes_key(keys[0]) is not None

    def encrypt(self, plaintext: bytes) -> bytes:
        if not self.writes_aes:
            assert self._fernet is not None
            return self._fernet.encrypt(plaintext)
        nonce = os.urandom(_NONCE_BYTES)
        return _AESGCM_TAG + nonce + self._aes[0].encrypt(nonce, plaintext, _AESGCM_TAG)

    def decrypt(self, data: bytes) -> bytes:
        if data[:1] == _AESGCM_TAG:
            nonce, body = data[1 : 1 + _NONCE_BYTES], data[1 + _NONCE_BYTES :]
            for aes in self._aes:
                try:
                    return aes.decrypt(nonce, body, _AESGCM_TAG)
                except Exception:  # noqa: S112 -- wrong key: try the next one
                    continue
            raise ValueError("no configured AES-256-GCM key decrypts this entry")
        if self._fernet is None:
            raise ValueError("entry is a legacy Fernet token and no Fernet key is configured")
        return self._fernet.decrypt(data)


class EncryptedCoder:
    def __init__(self, inner: Coder, cipher: Any) -> None:
        self._inner = inner
        self._cipher = cipher

    def dumps(self, value: Any) -> bytes:
        return self._cipher.encrypt(self._inner.dumps(value))

    def loads(self, data: bytes) -> Any:
        return self._inner.loads(self._cipher.decrypt(data))


def build_encrypted_coder(inner: Coder, key: str | bytes | Sequence[str | bytes]) -> EncryptedCoder:
    """Wrap ``inner`` with at-rest encryption.

    Keys from :func:`generate_key` use AES-256-GCM. A bare Fernet key (AES-128-CBC) still works
    but is deprecated: to migrate, prepend a new key — ``[generate_key(), old_fernet_key]`` —
    so new writes use AES-256-GCM while old rows stay readable until they age out.

    Pass a sequence of keys to rotate without invalidating the cache: values are encrypted
    with the first key and decrypted with whichever matches — prepend the new key, keep the
    old one until its entries have aged out, then drop it.
    """
    try:
        import cryptography.fernet  # noqa: F401
    except ImportError as exc:
        raise ImportError(
            'At-rest cache encryption requires "cryptography". Install the encryption extra: '
            'pip install "firm-cache[encryption]"'
        ) from exc

    keys: Sequence[str | bytes] = [key] if isinstance(key, str | bytes) else key
    if not keys:
        raise ValueError("encrypt_key sequence must contain at least one key")
    cipher = _Cipher(keys)
    if not cipher.writes_aes:
        warnings.warn(
            "Fernet cache keys (AES-128-CBC) are deprecated; new writes should use AES-256-GCM. "
            "Prepend a key from firm.cache.generate_key(): encrypt_key=[new_key, old_key].",
            DeprecationWarning,
            stacklevel=3,
        )
    return EncryptedCoder(inner, cipher)
