"""Write-once editions of closed Fjell Item sets. Use a trusted, application-owned DuckDB file."""

from __future__ import annotations

from collections.abc import Iterable
from contextlib import closing
from dataclasses import dataclass, field
from typing import Any

from duckdb import DuckDBPyConnection
from fjell_core import Duplicate
from fjell_store_codec import StoreCodec, label
from fjell_types import Item, Key, check
from fjell_validation import validate_result

from . import _sql as sql

__all__ = ["DuckArchive", "Edition", "MissingEdition"]


class MissingEdition(LookupError):
    """This edition has never been captured in the authorized space."""


class DuckArchive:
    """Use an independent cursor per operation. The caller owns the database."""

    def __init__(self, connection: DuckDBPyConnection, codec: StoreCodec) -> None:
        self._db = connection
        self._codec = codec

    def initialize(self) -> None:
        with closing(self._db.cursor()) as conn:
            conn.begin()
            conn.execute(sql.CREATE_EDITIONS)
            conn.execute(sql.CREATE_ITEMS)
            conn.commit()

    def capture(self, name: str, rows: Iterable[Item]) -> None:
        """Validate the closed set first. Disconnecting on any failure rolls back."""
        key = (self._codec.space, label(name))
        packets = [self._codec.pack(item) for item in self._codec.snapshot(rows)]
        with closing(self._db.cursor()) as conn:
            conn.begin()
            if conn.execute(sql.CLAIM, [*key, len(packets)]).fetchone() is None:
                raise Duplicate
            if packets:
                conn.executemany(
                    sql.INSERT, [[*key, p.token, p.kind, p.owner, p.body] for p in packets]
                )
            conn.commit()

    def at(self, name: str) -> Edition:
        edition = label(name)
        with closing(self._db.cursor()) as conn:
            size = conn.execute(sql.SIZE, [self._codec.space, edition]).fetchone()
        if size is None:
            raise MissingEdition
        return Edition(self._db, self._codec, edition, int(size[0]))


@dataclass(frozen=True, slots=True)
class Edition:
    """Use DuckArchive.at to obtain a reader bound to one named snapshot."""

    _db: DuckDBPyConnection = field(repr=False)
    _codec: StoreCodec = field(repr=False)
    name: str
    size: int

    @property
    def _partition(self) -> list[str]:
        return [self._codec.space, self.name]

    def _decode(self, row: tuple[Any, ...]) -> Item:
        token, kind, owner, body, valid = row
        check(valid is True, "damaged edition")
        item = self._codec.unpack(body)
        parent = item.key.parent()
        check(
            token == item.key.token()
            and kind == item.key.kt
            and owner == (parent.token() if parent else ""),
            "inconsistent edition",
        )
        return item

    def get(self, key: Key) -> Item | None:
        self._codec.address(key)
        with closing(self._db.cursor()) as conn:
            row = conn.execute(sql.GET, [*self._partition, key.token()]).fetchone()
        item = self._decode(row) if row else None
        validate_result(key, item)
        return item

    def children(
        self, kt: str, parent: Key | None, *, limit: int = 50, offset: int = 0
    ) -> list[Item]:
        owner = self._codec.group(kt, parent, limit, offset)
        with closing(self._db.cursor()) as conn:
            rows = conn.execute(
                sql.CHILDREN, [*self._partition, kt, owner, limit, offset]
            ).fetchall()
        return [self._decode(r) for r in rows]

    def total(self, kt: str, parent: Key | None, metric: str) -> int:
        """Sum a required integer across direct siblings. Reject inconsistent currencies."""
        owner = self._codec.group(kt, parent)
        self._codec.check_metric(kt, metric)
        with closing(self._db.cursor()) as conn:
            row = conn.execute(
                sql.SUM, ["/item/" + metric, *self._partition, kt, owner]
            ).fetchone()
        if row is None or row[1] is not True:
            raise ValueError("inconsistent units or damaged edition")
        result = int(row[0])
        check(abs(result) <= 2**53 - 1, "nonportable total")
        return result

    def verify(self) -> int:
        """Read the whole edition, validate closure and return its cardinality."""
        with closing(self._db.cursor()) as conn:
            rows = conn.execute(sql.ALL, self._partition).fetchall()
        check(len(rows) == self.size, "edition count mismatch")
        return len(self._codec.snapshot(self._decode(row) for row in rows))
