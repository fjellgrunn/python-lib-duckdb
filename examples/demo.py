import json
from pathlib import Path

import duckdb
from fjell_store_codec import StoreCodec
from fjell_types import loads

from fjell_lib_duckdb import DuckArchive

fixtures = Path(__file__).resolve().parents[1] / "fixtures"
codec = StoreCodec(json.loads((fixtures / "ledger.json").read_text()), "demo")
rows = loads((fixtures / "ledger-items.json").read_text())
with duckdb.connect(":memory:") as db:
    archive = DuckArchive(db, codec)
    archive.initialize()
    archive.capture("november", rows)
    saved = archive.at("november")
    total = saved.total("entry", rows[1].key, "amountMinor")
    print(json.dumps({"rows": saved.verify(), "amountMinor": total}))
