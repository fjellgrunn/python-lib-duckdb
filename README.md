[![Fjell · Python · DuckDB](docs/cover.jpg)](https://getfjell.com/)

# Fjell DuckDB for Python

**What did the November report say before a correction arrived?** DuckArchive records a complete set of Items under a new edition name. A later correction can be captured separately. The previous answer stays reproducible, with its full keys and relationships available for inspection.

[Runnable example](examples/demo.py) · [Agent instructions](AGENTS.md) · [Playbooks](docs/playbooks.md) · [Fjell field guide](https://getfjell.com/)

## Run the example

This is a v0.1.0 source project. Start in a clean checkout with Python 3.11+ in a virtual environment.
The demo runs in a private in-memory DuckDB database. The driver uses native binaries. The example and tests use synthetic data.

```sh
python -m pip install . && python examples/demo.py
```

The November edition contains five Items. Two entries in the same statement sum to −3550 USD minor units. Neither the account nor the merchant contributes to the sum.

```python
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
```

## When to use it

Choose a named, immutable edition for an audit sample, replay or point-in-time summary. Capture checks every required parent and reference before publication. A reader supports point lookups and direct-child pages. The public API exposes no replace or delete.

Live edits, continuous replication, multi-process writes and untrusted uploads are outside this adapter. Use a transactional store for operational data and capture an authorized, consistent export for reporting.

## How a capture works

1. Construct the [codec](https://github.com/fjellgrunn/python-store-codec) from a trusted domain and authorized scope. Initialize the two tables in a new, application-owned database. Use a trusted file and ordinary binary collation.
2. Pass a fresh name and the complete export to `capture`. An edition name follows the same label rules as a scope. The header in `fjell_s1_editions` reserves that name, even for an empty capture. One transaction publishes both the header and `fjell_s1_items` rows.
3. Call `at` to select an edition. A missing edition fails. A missing key inside an existing edition returns absence. Use `verify` to recheck the row count, each row’s checksum and coordinate, and the complete reference graph.
4. Use `children` for one parent in binary token order, with a limit of 1–1000 and offset of 0–1,000,000. Pass a null or absent parent for primary Items.
5. Call `total` with a required integer field. DuckDB queries the selected kind and parent using bound parameters, checks the count and selected row checksums, and returns an exact safe integer. It returns zero for an empty group. Different `currency` values in the selected group cause an error. Every captured row counts, including a row with a deletion timestamp. Define inclusion and unit policy in your export and reconcile with the source.

Two racing publications of the same name cannot both commit. A duplicate known at insertion is reported as a duplicate. A write race may also produce a native transaction or constraint error. After a failure, reopen the edition and verify the **whole** expected result before calling it an idempotent retry.

Checksums detect accidental edits. An operator with write access can change the data and recompute checksums. Enforce access outside the file, and validate the complete edition after a transfer. Reads of a completed file can use DuckDB read-only mode. The in-memory snapshot validation requires room for the export. Document this cost before expanding the domain.

Pass a DuckDBPyConnection. Each operation opens a cursor with its own transaction state and closes it on exit. Close the original connection when all readers finish.

## Verify a change

```sh
python -m pip install -e '.[dev]'
python -m pip check && ruff check src tests && ruff format --check src tests
mypy src && python -m pytest && python examples/demo.py && python -m build
```

Use the pinned revisions in this repository. See the [playbooks](docs/playbooks.md)
for failure cases and the [Apache 2.0 license](LICENSE) for terms.
