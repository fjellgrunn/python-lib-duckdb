import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import duckdb
import pytest
from fjell_core import Duplicate, Reader
from fjell_store_codec import StoreCodec
from fjell_types import Invalid, loads

from fjell_lib_duckdb import DuckArchive, MissingEdition

fix = Path(__file__).resolve().parents[1] / "fixtures"
domain = json.loads((fix / "ledger.json").read_text())
rows = loads((fix / "ledger-items.json").read_text())
entry = rows[2]
parent = rows[1].key


def archive(db, scope="Trial"):
    return DuckArchive(db, StoreCodec(domain, scope))


@pytest.fixture()
def lab():
    with duckdb.connect(config={"threads": 2}) as db:
        a = archive(db)
        a.initialize()
        yield db, a


def test_capture_and_reopen(tmp_path):
    path = tmp_path / "edition.duckdb"
    with duckdb.connect(str(path)) as db:
        a = archive(db)
        a.initialize()
        a.initialize()
        a.capture("November", reversed(rows))
        with pytest.raises(Duplicate):
            a.capture("November", [])
        a.capture("november", [])
        archive(db, "trial").capture("November", [])
    with duckdb.connect(str(path), read_only=True) as db:
        a = archive(db)
        saved = a.at("November")
        reader: Reader = saved
        assert saved.verify() == saved.size == len(rows)
        assert [reader.get(r.key) for r in rows] == rows
        assert reader.get(parent.child("entry", 2)) is None
        assert saved.children("entry", parent) == rows[2:4]
        assert saved.children("account", None) == [rows[0]]
        assert saved.children("entry", parent, limit=1, offset=1) == [rows[3]]
        assert saved.total("entry", parent, "amountMinor") == -3550
        assert saved.total("entry", rows[0].key.child("statement", "other"), "amountMinor") == 0
        assert a.at("november").verify() == 0
        assert archive(db, "trial").at("November").get(entry.key) is None
        with pytest.raises(MissingEdition):
            a.at("never")
        with pytest.raises(Invalid):
            saved.children("entry", None)
        with pytest.raises(Invalid):
            saved.children("entry", parent, limit=0)
        for field in ["category", "missing", "amountMinor.x"]:
            with pytest.raises(Invalid):
                saved.total("entry", parent, field)


def test_closed_snapshots_and_empty_labels(lab):
    _, a = lab
    for data in [rows[1:], rows[:-1], [*rows, rows[0]]]:
        with pytest.raises(ValueError):
            a.capture("try", data)
    with pytest.raises(MissingEdition):
        a.at("try")
    with pytest.raises(Invalid):
        a.capture("a:b", [])
    a.capture("try", [])
    with pytest.raises(Duplicate):
        a.capture("try", rows)
    assert a.at("try").verify() == 0


def test_interrupted_capture_rolls_back_both_tables(lab):
    db, a = lab
    db.execute("CREATE UNIQUE INDEX one_kind ON fjell_s1_items(kind)")
    with pytest.raises(duckdb.ConstraintException):
        a.capture("fail", rows)
    with pytest.raises(MissingEdition):
        a.at("fail")
    assert db.execute("SELECT count(*) FROM fjell_s1_items").fetchone() == (0,)
    db.execute("DROP INDEX one_kind")
    a.capture("fail", rows)
    assert a.at("fail").verify() == 5


@pytest.mark.parametrize(
    "change", [{"amountMinor": -(2**53 - 1)}, {"currency": "EUR"}, {"currency": "usd"}]
)
def test_no_lossy_or_mixed_totals(lab, change):
    _, a = lab
    data = rows.copy()
    data[2] = entry.with_fields(**change)
    a.capture("limits", data)
    saved = a.at("limits")
    assert saved.verify() == 5
    with pytest.raises(ValueError):
        saved.total("entry", parent, "amountMinor")


def test_damage_is_visible(lab):
    db, a = lab
    a.capture("test", rows)
    v = a.at("test")
    db.execute("UPDATE fjell_s1_items SET checksum='bad' WHERE kind='entry'")
    with pytest.raises(Invalid):
        v.get(entry.key)
    with pytest.raises(ValueError):
        v.total("entry", parent, "amountMinor")
    db.execute("DELETE FROM fjell_s1_items WHERE kind='entry'")
    with pytest.raises(Invalid):
        v.verify()
    with pytest.raises(ValueError):
        v.total("entry", parent, "amountMinor")


def test_one_racing_capture_wins(lab):
    _, a = lab
    gate = Barrier(3)

    def attempt(i):
        data = rows.copy()
        data[2] = entry.with_fields(category="attempt" + str(i))
        gate.wait(timeout=15)
        try:
            a.capture("simultaneous", data)
        except (Duplicate, duckdb.ConstraintException, duckdb.TransactionException):
            return None
        return data[2]

    with ThreadPoolExecutor(max_workers=3) as pool:
        winners = list(filter(None, pool.map(attempt, range(3))))
    assert len(winners) == 1
    saved = a.at("simultaneous")
    assert saved.verify() == len(rows)
    assert saved.get(entry.key) == winners[0]
