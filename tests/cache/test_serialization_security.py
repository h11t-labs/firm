"""Coder defaults and encryption robustness (audit S-1 / S-3, PLAN 1.4).

JSON is the default coder — decoding it is safe no matter who managed to write the cache
table, whereas pickle executes code on load. Undecodable/undecryptable entries read as
misses, key rotation is supported via a key list, and legacy Fernet (AES-128) rows stay
readable while new writes use AES-256-GCM.
"""

from __future__ import annotations

import builtins
import pickle
import sys

import pytest
from sqlalchemy import select

from firm._core.database import transaction
from firm.cache import Cache, JSONCoder, MsgpackCoder, PickleCoder, generate_key, schema
from firm.cache.entries import compute_byte_size, write_entry
from firm.cache.keys import key_hash, normalize_key

_entries = schema.entries


def test_default_coder_is_json(db_url) -> None:
    with Cache(database_url=db_url, auto_expire=False) as cache:
        assert isinstance(cache.coder, JSONCoder)
        cache.set("k", {"name": "Ada", "admin": True})
        assert cache.get("k") == {"name": "Ada", "admin": True}


def test_pickle_coder_is_an_explicit_opt_in(db_url) -> None:
    with Cache(database_url=db_url, coder=PickleCoder(), auto_expire=False) as cache:
        value = {"tuple": (1, 2)}  # not JSON-representable as-is
        cache.set("k", value)
        assert cache.get("k") == value


def test_msgpack_coder_round_trips_json_shaped_values(db_url) -> None:
    pytest.importorskip("msgpack")
    with Cache(database_url=db_url, coder=MsgpackCoder(), auto_expire=False) as cache:
        value = {"name": "Ada", "admin": True, "scores": [1, 2.5, None]}
        cache.set("k", value)
        assert cache.get("k") == value

        # Unlike JSON, bytes survive as bytes — no base64/encoding dance.
        cache.set("blob", b"\x00\xff")
        assert cache.get("blob") == b"\x00\xff"

        # increment/decrement go through the coder too.
        cache.increment("hits", 3)
        assert cache.get("hits") == 3


def test_msgpack_coder_rejects_non_string_dict_keys_on_read(db_url) -> None:
    """Documented quirk: msgpack's unpacker refuses non-str/bytes map keys (hash-flooding
    guard), so an int-keyed dict writes fine but reads back as a miss rather than raising."""
    pytest.importorskip("msgpack")
    with Cache(database_url=db_url, coder=MsgpackCoder(), auto_expire=False) as cache:
        cache.set("k", {1: "a"})
        assert cache.get("k") is None


def test_json_rows_never_decode_as_msgpack_values(db_url) -> None:
    """Switching a live cache to msgpack must *miss* on JSON rows, never misread them.

    Without a payload tag it silently misreads the values most likely to be there: JSON writes
    the int 1 as b"1", and that single byte 0x31 is a valid msgpack fixint 49 — so `get` would
    return 49 and `increment` would persist 50. Small ints are exactly what counters hold.
    """
    pytest.importorskip("msgpack")
    with Cache(database_url=db_url, auto_expire=False) as cache:  # JSON default
        for i in range(10):
            cache.set(f"counter:{i}", i)
        cache.set("big", 4242)

    with Cache(database_url=db_url, coder=MsgpackCoder(), auto_expire=False) as cache:
        for i in range(10):
            assert cache.get(f"counter:{i}") is None, f"JSON int {i} misread as msgpack"
        assert cache.get("big") is None

        # A miss, so increment restarts the counter instead of compounding a bogus value.
        assert cache.increment("counter:1") == 1


def test_msgpack_rows_never_decode_as_json_or_pickle_values(db_url) -> None:
    """The reverse direction, and the pickle default before it: also misses, never misreads."""
    pytest.importorskip("msgpack")
    with Cache(database_url=db_url, coder=MsgpackCoder(), auto_expire=False) as cache:
        for i in range(10):
            cache.set(f"counter:{i}", i)

    for coder in (JSONCoder(), PickleCoder()):
        with Cache(database_url=db_url, coder=coder, auto_expire=False) as cache:
            for i in range(10):
                assert cache.get(f"counter:{i}") is None


def test_msgpack_coder_composes_with_encryption(db_url) -> None:
    pytest.importorskip("cryptography")
    pytest.importorskip("msgpack")
    key = generate_key()
    with Cache(
        database_url=db_url, coder=MsgpackCoder(), encrypt_key=key, auto_expire=False
    ) as cache:
        cache.set("creds", {"password": "super-secret-token"})
        assert cache.get("creds") == {"password": "super-secret-token"}

        with transaction(cache.engine) as conn:
            row = conn.execute(
                select(_entries.c.value).where(
                    _entries.c.key_hash == key_hash(normalize_key("creds"))
                )
            ).first()
        assert row is not None
        assert b"super-secret-token" not in bytes(row.value)


def test_msgpack_coder_names_the_extra_when_msgpack_is_missing(monkeypatch) -> None:
    real_import = builtins.__import__

    def without_msgpack(name: str, *args, **kwargs):
        if name == "msgpack":
            raise ImportError("No module named 'msgpack'")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", without_msgpack)
    monkeypatch.delitem(sys.modules, "msgpack", raising=False)
    with pytest.raises(ImportError, match=r"firm-cache\[msgpack\]"):
        MsgpackCoder()


def test_undecodable_entry_reads_as_miss_not_error(db_url) -> None:
    """Old pickle rows after switching to the JSON default must degrade to misses."""
    with Cache(database_url=db_url, auto_expire=False) as cache:
        with cache.engine.begin() as conn:
            write_entry(conn, b"legacy", pickle.dumps(object), False)

        assert cache.get("legacy") is None
        assert cache.get_multi(["legacy"]) == {"legacy": None}
        assert cache.fetch("legacy", lambda: "recomputed") == "recomputed"
        assert cache.get("legacy") == "recomputed"


def test_encryption_key_rotation_via_key_list(db_url) -> None:
    pytest.importorskip("cryptography")
    old_key = generate_key()
    new_key = generate_key()

    with Cache(database_url=db_url, encrypt_key=old_key, auto_expire=False) as cache:
        cache.set("secret", "s3kr3t")

    # Rotated: new key first (used for writes), old key still readable.
    with Cache(database_url=db_url, encrypt_key=[new_key, old_key], auto_expire=False) as cache:
        assert cache.get("secret") == "s3kr3t"
        cache.set("secret2", "n3w")

    # Old key dropped: its entries read as misses (fetch recomputes), never a crash.
    with Cache(database_url=db_url, encrypt_key=[new_key], auto_expire=False) as cache:
        assert cache.get("secret") is None
        assert cache.get("secret2") == "n3w"
        assert cache.fetch("secret", lambda: "recomputed") == "recomputed"


def test_wrong_key_reads_as_miss(db_url) -> None:
    pytest.importorskip("cryptography")
    key_a = generate_key()
    key_b = generate_key()

    with Cache(database_url=db_url, encrypt_key=key_a, auto_expire=False) as cache:
        cache.set("secret", "s3kr3t")
    with Cache(database_url=db_url, encrypt_key=key_b, auto_expire=False) as cache:
        assert cache.get("secret") is None


def test_encrypted_with_custom_settings(db_url: str) -> None:
    """Upstream: encryption_test.rb "encrypted with custom settings". A JSON coder + AES-256 key
    round-trips, the plaintext is absent from the raw DB bytes, and the encrypted byte_size
    overhead differs from the unencrypted overhead."""
    pytest.importorskip("cryptography")

    key = generate_key()
    store = Cache(
        database_url=db_url,
        coder=JSONCoder(),
        encrypt_key=key,
        max_size=None,
        max_age=None,
        auto_expire=False,
    )
    try:
        secret = {"password": "super-secret-token"}
        store.set("creds", secret)
        assert store.get("creds") == secret

        with transaction(store.engine) as conn:
            row = conn.execute(
                select(_entries.c.value, _entries.c.byte_size).where(
                    _entries.c.key_hash == key_hash(normalize_key("creds"))
                )
            ).first()
        assert row is not None
        raw = bytes(row.value)
        assert b"super-secret-token" not in raw

        # The recorded byte_size uses the encryption overhead (170) not the plain overhead (140).
        kb = normalize_key("creds")
        encrypted_size = compute_byte_size(kb, raw, encrypted=True)
        plain_size = compute_byte_size(kb, raw, encrypted=False)
        assert encrypted_size != plain_size
        assert int(row.byte_size) == encrypted_size
    finally:
        store.close()


def _raw_value(cache: Cache, key: str) -> bytes:
    with transaction(cache.engine) as conn:
        row = conn.execute(
            select(_entries.c.value).where(_entries.c.key_hash == key_hash(normalize_key(key)))
        ).first()
    assert row is not None
    return bytes(row.value)


def test_aes256_key_writes_aes256_gcm_rows(db_url) -> None:
    pytest.importorskip("cryptography")
    key = generate_key()
    assert key.startswith("aes256gcm:")
    with Cache(database_url=db_url, encrypt_key=key, auto_expire=False) as cache:
        cache.set("k", "v")
        raw = _raw_value(cache, "k")
        # tag + 12-byte nonce + ciphertext + 16-byte GCM tag
        assert raw[:1] == b"\xa2"
        assert len(raw) == 1 + 12 + len(b'"v"') + 16
        # Each write uses a fresh nonce.
        cache.set("k2", "v")
        assert _raw_value(cache, "k2")[1:13] != raw[1:13]


def test_tampered_aes256_row_reads_as_miss(db_url) -> None:
    pytest.importorskip("cryptography")
    with Cache(database_url=db_url, encrypt_key=generate_key(), auto_expire=False) as cache:
        cache.set("k", "v")
        raw = bytearray(_raw_value(cache, "k"))
        raw[-1] ^= 0x01
        with transaction(cache.engine) as conn:
            write_entry(conn, normalize_key("k"), bytes(raw), True)
        assert cache.get("k") is None


def test_legacy_fernet_key_still_works_but_is_deprecated(db_url) -> None:
    fernet = pytest.importorskip("cryptography.fernet")
    key = fernet.Fernet.generate_key()
    with (
        pytest.warns(DeprecationWarning, match="AES-128"),
        Cache(database_url=db_url, encrypt_key=key, auto_expire=False) as cache,
    ):
        cache.set("k", "v")
        assert cache.get("k") == "v"
        assert _raw_value(cache, "k")[:1] != b"\xa2"


def test_migrate_from_fernet_to_aes256(db_url) -> None:
    """Prepending an AES-256 key keeps Fernet rows readable; new writes use AES-256-GCM."""
    fernet = pytest.importorskip("cryptography.fernet")
    old_key = fernet.Fernet.generate_key()
    new_key = generate_key()

    with (
        pytest.warns(DeprecationWarning),
        Cache(database_url=db_url, encrypt_key=old_key, auto_expire=False) as cache,
    ):
        cache.set("legacy", "old")

    with Cache(database_url=db_url, encrypt_key=[new_key, old_key], auto_expire=False) as cache:
        assert cache.get("legacy") == "old"
        cache.set("fresh", "new")
        assert _raw_value(cache, "fresh")[:1] == b"\xa2"

    with Cache(database_url=db_url, encrypt_key=new_key, auto_expire=False) as cache:
        assert cache.get("legacy") is None  # Fernet key dropped: a miss, never a crash
        assert cache.get("fresh") == "new"


def test_aes256_key_must_be_32_bytes() -> None:
    pytest.importorskip("cryptography")
    with pytest.raises(ValueError, match="32 bytes"):
        Cache(database_url="sqlite://", encrypt_key="aes256gcm:c2hvcnQ=", create_schema=False)
