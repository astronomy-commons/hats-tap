> [!WARNING]
> **UNOFFICIAL, UNSTABLE PROTOTYPE — NOT FOR PRODUCTION USE.**
> This branch (`irsa-tap-native`) is a personal experiment by an individual developer. It is
> **not** an official release, product, or service of the hats-tap / LSDB / astronomy-commons
> projects, IPAC, IRSA, Caltech, NASA, or the SPHEREx mission, and is not endorsed or supported by
> any of them. It may change or disappear at any time, may contain bugs that return incorrect
> results, and has had no security review. Host names, paths and URLs mentioned here refer to a
> private development setup and are not public services.
> For the real project see https://github.com/astronomy-commons/hats-tap.

# What we changed in hats-tap, and why

Date: 2026-12-01. Upstream: `https://github.com/astronomy-commons/hats-tap` (base commit `571cc28`).
Our code: git worktree `src_hats_tap_native/`, branch `irsa-tap-native`, local commits `5a217e2` and
`d0da74f` (not pushed).

## 0. What this is and isn't

- **It is hats-tap, rewritten.** It is still a Python/Flask TAP server over HATS catalogs that reads
  data with LSDB. Upstream's ADQL parser library (queryparser) is still used.
- **It is not STILTS.** STILTS is a Java toolkit. We used only its `taplint` command, the IVOA
  reference validator, to test the service from outside, the same way a client would.
- **No SQL database is involved** (DuckDB was rejected: "pure lsdb"), and **no SQL transpiler**
  (sqlglot was rejected: "do it the native way").

## 1. How upstream hats-tap works, and why it gave wrong answers

```
ADQL ─► queryparser listener ─► {columns, TOP, [col op value AND ...], one cone}
                              ─► one lsdb.open_catalog(columns, search_filter=ConeSearch, filters=...)
```

Upstream does not execute ADQL. It **extracts a few pieces** from the query and makes one
`lsdb.open_catalog` call. Anything it doesn't recognise is dropped without an error:

| Query | Upstream behaviour |
|---|---|
| `CONTAINS(POINT, POLYGON(...))` | polygon ignored → whole sky returned (wrong answer) |
| `a = 1 OR a = 3` | no rows (wrong answer) |
| `SELECT *`, `COUNT(*)`, `GROUP BY`, `ORDER BY`, aliases, joins | unsupported or broken |
| `/async`, uploads, CSV/FITS/BINARY2, `/examples`, `/availability`, CORS | absent |

## 2. Two stages of work

| | Stage 1: patched upstream | Stage 2: native rewrite |
|---|---|---|
| Directory | `../hats_tap_allsky/` | `hats_tap_full/src_hats_tap_native/` |
| Port | 43213 (still running) | 43214 |
| Entry point | `hats_tap.tap_server` (upstream app, patched) | `hats_tap.irsa_tap` (new app) |
| Scope | make the existing subset safe and usable | full TAP 1.1 / ADQL service |

### Stage 1 patches to upstream `tap_server.py` (commit `5a217e2`)

- Configuration from the environment: `HATS_TAP_CATALOG_ROOT`, `SCHEMA_DB`, `BASE_URL`, `MAXREC`,
  `UI_DIR`.
- Array columns (spectra) written correctly in VOTable TABLEDATA cells.
- `/tables/<name>` added. `/tables` no longer double-qualifies names; column lookup fixed.
- `TOP` and `MAXREC` interplay fixed (TOP was capped at MAXREC); `head(None)` crash fixed.
- `filters=[]` → `None` (lsdb rejected empty filter lists as malformed).
- A search outside the catalog footprint returns an empty table instead of an error.
- **Guard against wrong answers:** queries with `OR`, `POLYGON`, etc. are refused with an
  explanation instead of returning wrong results.
- `/ui` route serving the search page.

## 3. Stage 2: the native rewrite, theme by theme

### 3.1 Parsing ADQL natively (`adql_ir.py`, 401 lines)

- queryparser's **ADQL 2.1 grammar** (ANTLR) produces a full parse tree. Upstream only listened
  for a few node types. We walk the **whole tree** and turn it into a small intermediate form
  (tuples such as `("cmp", "<", a, b)`, `("or", [...])`, `("contains", point, region)`,
  `("agg", "COUNT", ...)`).
- **Rule: never drop a clause.** Any construct we don't implement raises a clear `ADQLError`.
- Fixes for grammar gaps:
  - A pre-pass rewrites exponent literals like `2e-3`, which the grammar rejects.
  - Operators the grammar represents as rules (`&`, `|`, `^`, `||`, `~`) are mapped explicitly.
  - Join trees and `USING` lists are read correctly.

### 3.2 Executing with LSDB (`lsdb_engine.py`, 1377 lines)

**Core idea: push down to make it fast, then evaluate exactly to make it correct.**

```
lsdb.open_catalog(columns=only what the query needs,
                  search_filter=Cone/Polygon/Box from the first top-level spatial condition,
                  filters=simple AND-ed comparisons)          # speed: read few partitions/columns
   └─► per partition (dask threads): full WHERE in pyarrow   # correctness: every row re-checked
```

- Pushdown can only make a query faster. It can never change the answer, because the complete
  WHERE is re-evaluated on every row LSDB returns.
- Spatial: `CIRCLE`, `POLYGON` (gnomonic projection + point-in-polygon), `BOX`, `DISTANCE`,
  `INTERSECTS`, `COORD1/2`.
- Logic: `AND/OR/NOT`, `IN`, `BETWEEN`, `LIKE/ILIKE`, `IS NULL`, arithmetic, bitwise `&`.
  SQL three-valued (Kleene) NULL logic.
- Aggregation: `COUNT/SUM/AVG/MIN/MAX`, `GROUP BY`, `HAVING`, `DISTINCT`, `ORDER BY`
  (names or positions), `OFFSET`.
- Early stop: with no ORDER BY or aggregate, partitions are read in batches until enough rows
  exist. One extra row is read to detect overflow.
- **Joins / uploads:**
  - An uploaded table × catalog with `CONTAINS(POINT, CIRCLE(u.ra, u.dec, r))` or `DISTANCE < r`
    becomes **`lsdb.crossmatch`**, against a 30″ **margin cache** so matches across partition
    edges aren't lost. The catalog side is restricted by a MOC around the uploaded positions.
  - An ID join (`c.source_id = u.sid`) becomes an `in` filter pushed into the read.
  - `LEFT JOIN` keeps unmatched upload rows.
  - Two catalogs cannot be joined (clear error).
- `MAXREC` semantics follow TAP:
  - an explicit MAXREC wins;
  - `TOP n` is honoured up to the hard limit;
  - otherwise the default limit applies (100k rows; hard limit 5M);
  - `OVERFLOW` is flagged only when the service cut the result.

### 3.3 Metadata: TAP_SCHEMA and VOSI

- TAP_SCHEMA 1.1 is built **in memory from the HATS files** at startup (schemas, tables, columns,
  keys, key_columns). Units and descriptions come from the parquet metadata. TAP_SCHEMA describes
  itself and has its foreign keys.
- Upstream used a separate SQLite TAP_SCHEMA database. That database is no longer needed.
- Column names that aren't plain ADQL identifiers are published quoted (`"_healpix_29"`, `"size"`).
  `dec` is deliberately left unquoted because every client expects it plain.
- Units are converted to standard VOUnit spelling (`mas / yr` → `mas.yr**-1`), so declared and
  returned units agree.
- `/tables` and `/tables/<name>` (VOSI), `/capabilities` (TAPRegExt), `/availability`, and
  `/examples` (DALI) are all generated from the same registry.

### 3.4 Protocol: sync, async, uploads, formats

- **Sync** `/sync`: DALI parameters, case-insensitive (`REQUEST`, `LANG`, `QUERY`,
  `RESPONSEFORMAT`/`FORMAT`, `MAXREC`, `UPLOAD`).
- **Async** `/async` (`uws_jobs.py`): UWS 1.1.
  - Each job is a directory on disk, so any gunicorn worker can answer for any job.
  - Supported: run, abort, delete, `WAIT` (blocking poll), `parameters`, `results`, `error`,
    `quote`, `executionduration`, `destruction`, `owner`.
  - Jobs with bad parameters are still created (HTTP 303) and then fail with `ERROR`, as the
    standard requires.
- **Uploads:** inline (`name,param:field`) and by URL (`upload-http`, which TAPRegExt makes
  mandatory). Size limits apply. `xtype`, `unit` and `ucd` of uploaded columns are kept.
- **Formats** (`tap_formats.py`): VOTable TABLEDATA and BINARY2, CSV, TSV, FITS (with
  variable-length arrays), Parquet (units and UCDs in field metadata). Errors are returned as
  VOTables with `QUERY_STATUS=ERROR`.
- **CORS** on every response, so browser clients on other hosts can call the service.

### 3.5 Data preparation (scripts in `scripts/`)

- `make_hats.py`: butler `allsky_cat` → HATS. The small trial ran first, then the full set:
  3,621,352 rows, matching the butler.
- `make_margin.py`: 30″ margin cache (209,916 rows) for crossmatch.
- `build_tap_schema.py`: TAP_SCHEMA for the stage-1 server (stage 2 builds it in memory).

### 3.6 Clients and UI

- `ui/index.html`: lightweight search page with a sky plot and a spectrum viewer, served at
  `/ui/`.
- **Firefly** (IRSA's UI) runs in Docker (`firefly/run_firefly.sh`, port 43215) with our service
  preconfigured.
  - It uses `/capabilities`, `/tables`, TAP_SCHEMA queries and async jobs, and all of these work.
  - Firefly's "Search does nothing" turned out to be its own form: Spatial is ticked with no
    target, so it shows "no target provided" and sends nothing.
- pyvo and TOPCAT work as standard TAP clients.

## 4. How it was verified

| Check | Result |
|---|---|
| STILTS `taplint` (all stages) | run 1: 28 errors / 12 warnings → final: **0 / 0**, 56/56 queries |
| `tests_system/test_tap_service.py` (pytest, via pyvo/HTTP) | **43 passed** |
| Independent ground truth | astropy separations (cones), great-circle test (polygons), pandas (OR/IN/BETWEEN/GROUP BY), `search_around_sky` (crossmatch) |
| Formats | all six return identical ids/values |
| Security | no path traversal via `/tables`, `/async`, `/ui` |
| Browser | own UI and Firefly checked in headless Chromium |

## 5. Files

```
src_hats_tap_native/src/hats_tap/
  adql_ir.py      NEW  ADQL parse tree -> intermediate form
  lsdb_engine.py  NEW  registry/TAP_SCHEMA, pushdown, exact evaluation, joins, aggregates
  tap_formats.py  NEW  VOTable/CSV/TSV/FITS/Parquet writers, upload reader
  uws_jobs.py     NEW  async job store (UWS 1.1)
  irsa_tap.py     NEW  Flask app: sync/async/VOSI/examples/UI/CORS
  tap_server.py   PATCHED (stage 1 only; unused by the new app)
  adql_to_lsdb.py, tap_schema_db.py, import_tap_schema.py   upstream, unused by the new app
tests_system/test_tap_service.py   system tests
```

## 6. Known limits

- Gaps in queryparser's grammar:
  - Functions missing: `UPPER/LOWER`, `CASE`, `CAST`, `COALESCE`.
  - Syntax missing: `CROSS JOIN`, `NULLS LAST`, `POLYGON(POINT, ...)`.
  - Single-letter column names `e` and `b` fail to parse.
- Subqueries, `UNION`, `WITH`, and joins between two catalogs are refused.
- Crossmatch radius is at most the margin width (30″).
- A spatial condition inside an `OR` is correct but reads the whole catalog (a few seconds here).
- No authentication. URL uploads let the server fetch any reachable URL; turn them off with
  `HATS_TAP_URL_UPLOADS=0`.
- Not yet committed:
  - `dec` published unquoted;
  - failed queries logged with their ADQL;
  - request durations in the access log;
  - the Firefly default-sky settings.
