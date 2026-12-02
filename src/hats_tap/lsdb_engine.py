"""
Execute ADQL (parsed by ``adql_ir``) against HATS catalogs with LSDB.

Data access goes through ``lsdb.open_catalog`` (column projection, spatial search, parquet
filters) and ``Catalog.crossmatch`` (uploads). The exact ADQL semantics (WHERE, joins,
aggregates, ordering) are evaluated with pyarrow compute on the rows LSDB returns.
"""

import math
import os
from dataclasses import dataclass, field

import dask
import lsdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .adql_ir import ADQLError, parse_adql

SCAN_WORKERS = int(os.environ.get("HATS_TAP_SCAN_WORKERS", "4"))
MAX_ROWS = int(os.environ.get("HATS_TAP_MAX_SCAN_ROWS", "20000000"))  # rows held in memory
UPLOAD_MAX_ROWS = int(os.environ.get("HATS_TAP_UPLOAD_MAX_ROWS", "100000"))
XMATCH_NEIGHBORS = int(os.environ.get("HATS_TAP_XMATCH_NEIGHBORS", "100"))
EQUIJOIN_MAX_KEYS = 10000


class QueryAborted(Exception):
    """Raised when an async job is aborted."""


# =====================================================================================
# Tables
# =====================================================================================
def vot_type(t: pa.DataType):
    """VOTable datatype and arraysize for an arrow type."""
    arr = None
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        t, arr = t.value_type, "*"
    if pa.types.is_boolean(t):
        dt = "boolean"
    elif pa.types.is_uint8(t):
        dt = "unsignedByte"
    elif pa.types.is_int8(t) or pa.types.is_int16(t):
        dt = "short"
    elif pa.types.is_uint16(t) or pa.types.is_int32(t):
        dt = "int"
    elif pa.types.is_integer(t):
        dt = "long"
    elif pa.types.is_float32(t) or pa.types.is_float16(t):
        dt = "float"
    elif pa.types.is_floating(t) or pa.types.is_decimal(t):
        dt = "double"
    elif pa.types.is_string(t) or pa.types.is_large_string(t):
        dt, arr = "char", "*"
    elif pa.types.is_timestamp(t) or pa.types.is_date(t):
        dt, arr = "char", "*"
    else:
        dt, arr = "char", "*"
    return dt, arr


@dataclass
class TableInfo:
    full_name: str  # schema.table
    kind: str  # "hats" or "memory"
    schema: pa.Schema
    meta: dict = field(default_factory=dict)  # column -> {unit, ucd, description}
    description: str = ""
    path: str = None
    margin_path: str = None
    margin_arcsec: float = None
    ra_col: str = None
    dec_col: str = None
    nrows: int = None
    table: pa.Table = None  # memory tables

    @property
    def columns(self):
        return [f.name for f in self.schema]


ADQL_RESERVED = set("""
abs acos all allocate alter and any are as asc asin assertion at atan atan2 authorization avg begin between bigint
bit bit_length both box by cascade cascaded case cast catalog ceiling centroid char char_length character
character_length check circle close coalesce collate collation column commit connect connection constraint
constraints contains continue convert coord1 coord2 coordsys corresponding cos cot count create cross current
current_date current_time current_timestamp current_user cursor date day deallocate decimal declare default
deferrable deferred degrees delete desc describe descriptor diagnostics disconnect distance distinct domain double
drop else end end-exec escape except exception exec execute exists exp external extract false fetch first float
floor for foreign found from full get global go goto grant group having hour identity ilike immediate in
indicator initially inner input insensitive insert int integer intersect intersects interval into is isolation
join key language last leading left level like log log10 lower match max min minute mod module month names
national natural nchar next no not null nullif numeric octet_length of offset on only open option or order outer
output overlaps pad partial pi point polygon position power precision prepare preserve primary prior privileges
procedure public radians rand read real references region relative restrict revoke right rollback round rows
schema scroll second section select session session_user set size smallint some space sqrt sql sqlcode
sqlerror sqlstate substring sum system_user table temporary then time timestamp timezone_hour timezone_minute
to top trailing transaction translate translation trim true truncate union unique unknown update upper usage
user using value values varchar varying view when whenever where with work write year zone
""".split())


def adql_name(name):
    """Column name as it must be written in ADQL (TAP_SCHEMA.columns.column_name).

    DEC is left out of the reserved list on purpose: it is the universal declination column name and
    taplint, IRSA and other services treat it as a regular identifier."""
    import re as _re
    if _re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", name) and name.lower() not in ADQL_RESERVED:
        return name
    return '"' + name.replace('"', '""') + '"'


def vounit(unit):
    """Canonical VOUnit spelling (what the VOTable writer emits), so declared and result units agree."""
    if not unit:
        return ""
    try:
        import astropy.units as au
        return au.Unit(unit, parse_strict="raise").to_string(format="vounit")
    except Exception:  # noqa: BLE001
        return unit


UCDS = {"ra": "pos.eq.ra;meta.main", "dec": "pos.eq.dec;meta.main", "source_id": "meta.id;meta.main"}


def _read_properties(path):
    props = {}
    with open(os.path.join(path, "hats.properties"), encoding="utf-8") as fh:
        for line in fh:
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                props[k.strip()] = v.strip()
    return props


class Registry:
    """The HATS catalogs under CATALOG_ROOT/<schema>/<table>/ plus TAP_SCHEMA."""

    def __init__(self, root, margin_root=None):
        self.root = root
        self.margin_root = margin_root
        self.tables = {}
        for schema in sorted(os.listdir(root)):
            sdir = os.path.join(root, schema)
            if not os.path.isdir(sdir) or schema.lower() in ("tap_schema", "tap_upload"):
                continue
            for name in sorted(os.listdir(sdir)):
                cdir = os.path.join(sdir, name)
                if os.path.exists(os.path.join(cdir, "hats.properties")):
                    self._add_hats(schema.lower(), name.lower(), cdir)
        self._build_tap_schema()

    def _add_hats(self, schema, name, path):
        props = _read_properties(path)
        sch = pq.read_schema(os.path.join(path, "dataset", "_common_metadata"))
        meta = {}
        for f in sch:
            md = {k.decode(): v.decode() for k, v in (f.metadata or {}).items()}
            meta[f.name] = {"unit": vounit(md.get("unit", "")), "description": md.get("description", ""),
                            "ucd": UCDS.get(f.name, "")}
        margin, marcsec = None, None
        if self.margin_root:
            mp = os.path.join(self.margin_root, schema, name)
            if os.path.exists(os.path.join(mp, "hats.properties")):
                margin = mp
                marcsec = float(_read_properties(mp).get("hats_margin_threshold", "0"))
        nrows = int(props.get("hats_nrows", "0") or 0)
        self.tables[f"{schema}.{name}"] = TableInfo(
            full_name=f"{schema}.{name}", kind="hats", schema=sch, meta=meta, path=path,
            margin_path=margin, margin_arcsec=marcsec, ra_col=props.get("hats_col_ra", "ra"),
            dec_col=props.get("hats_col_dec", "dec"), nrows=nrows,
            description=f"{props.get('obs_collection', name)}: {nrows} rows (HATS, built "
                        f"{props.get('hats_creation_date', '?')})")

    # ---- TAP_SCHEMA (TAP 1.1) ---------------------------------------------------------
    def _build_tap_schema(self):
        S, I = pa.string(), pa.int32()
        defs = {
            "schemas": [("schema_name", S), ("description", S), ("utype", S), ("schema_index", I)],
            "tables": [("schema_name", S), ("table_name", S), ("table_type", S), ("description", S),
                       ("utype", S), ("table_index", I)],
            "columns": [("table_name", S), ("column_name", S), ("description", S), ("unit", S), ("ucd", S),
                        ("utype", S), ("datatype", S), ("arraysize", S), ("xtype", S), ("size", I),
                        ("principal", I), ("indexed", I), ("std", I), ("column_index", I)],
            "keys": [("key_id", S), ("from_table", S), ("target_table", S), ("description", S), ("utype", S)],
            "key_columns": [("key_id", S), ("from_column", S), ("target_column", S)],
        }
        desc = {"schemas": "schemas in this service", "tables": "tables in this service",
                "columns": "columns in this service", "keys": "foreign keys between tables",
                "key_columns": "columns of the foreign keys"}
        schemas = sorted({t.split(".")[0] for t in self.tables}) + ["tap_schema"]
        rows = {k: [] for k in defs}
        for i, s in enumerate(schemas):
            rows["schemas"].append([s, "TAP metadata" if s == "tap_schema" else f"HATS catalogs ({s})", None, i])
        all_tables = [(n, t.description, t.schema, t.meta) for n, t in sorted(self.tables.items())]
        for tname, cols in defs.items():
            sch = pa.schema(cols)
            all_tables.append((f"tap_schema.{tname}", desc[tname], sch, {}))
        for ti, (full, d, sch, meta) in enumerate(all_tables):
            rows["tables"].append([full.split(".")[0], full, "table", d, None, ti])
            for ci, f in enumerate(sch):
                dt, arr = vot_type(f.type)
                m = meta.get(f.name, {})
                rows["columns"].append([
                    full, adql_name(f.name), m.get("description") or None, m.get("unit") or None, m.get("ucd") or None,
                    None, dt, arr, None, None,
                    int(f.name in ("source_id", "ra", "dec") or full.startswith("tap_schema.")),
                    int(f.name in ("ra", "dec", "_healpix_29")), int(full.startswith("tap_schema.")), ci])
        fks = [("tables_schema", "tables", "schema_name", "schemas", "schema_name"),
               ("columns_table", "columns", "table_name", "tables", "table_name"),
               ("keys_from", "keys", "from_table", "tables", "table_name"),
               ("keys_target", "keys", "target_table", "tables", "table_name"),
               ("key_columns_key", "key_columns", "key_id", "keys", "key_id")]
        for kid, ft, fc, tt, tc in fks:
            rows["keys"].append([kid, f"tap_schema.{ft}", f"tap_schema.{tt}", f"{ft}.{fc} -> {tt}.{tc}", None])
            rows["key_columns"].append([kid, fc, tc])
        for tname, cols in defs.items():
            sch = pa.schema(cols)
            data = list(zip(*rows[tname])) if rows[tname] else [[] for _ in cols]
            tbl = pa.Table.from_arrays([pa.array(list(c), type=f.type) for c, f in zip(data, sch)], schema=sch)
            self.tables[f"tap_schema.{tname}"] = TableInfo(
                full_name=f"tap_schema.{tname}", kind="memory", schema=sch, table=tbl, description=desc[tname],
                meta={c: {"unit": "", "description": "", "ucd": ""} for c, _ in cols})

    def lookup(self, schema, name, uploads):
        if schema == "tap_upload":
            if name not in uploads:
                raise ADQLError(f"Unknown upload table TAP_UPLOAD.{name}")
            return uploads[name]
        if schema:
            key = f"{schema}.{name}"
            if key not in self.tables:
                raise ADQLError(f"Unknown table {schema}.{name}")
            return self.tables[key]
        hits = [t for k, t in self.tables.items() if k.split(".")[1] == name]
        if len(hits) != 1:
            raise ADQLError(f"Unknown table {name}" if not hits else f"Ambiguous table {name}; qualify it")
        return hits[0]


def upload_table(name, table: pa.Table) -> TableInfo:
    """Wrap an uploaded table (already parsed to arrow) as TAP_UPLOAD.<name>."""
    if table.num_rows > UPLOAD_MAX_ROWS:
        raise ADQLError(f"Upload {name} has {table.num_rows} rows; the limit is {UPLOAD_MAX_ROWS}")
    meta = {}
    for f in table.schema:
        md = {k.decode(): v.decode() for k, v in (f.metadata or {}).items()}
        meta[f.name.lower()] = {"unit": md.get("unit", ""), "description": "", "ucd": md.get("ucd", ""),
                                **({"xtype": md["xtype"]} if md.get("xtype") else {})}
    table = table.rename_columns([c.lower() for c in table.column_names])
    return TableInfo(full_name=f"tap_upload.{name}", kind="memory", schema=table.schema, table=table, meta=meta)


# =====================================================================================
# Spherical geometry (numpy, degrees)
# =====================================================================================
def _unit(ra, dec):
    ra, dec = np.radians(ra), np.radians(dec)
    cd = np.cos(dec)
    return np.stack([cd * np.cos(ra), cd * np.sin(ra), np.sin(dec)], axis=-1)


def angdist(ra1, dec1, ra2, dec2):
    ra1, dec1, ra2, dec2 = (np.radians(np.asarray(x, dtype=float)) for x in (ra1, dec1, ra2, dec2))
    h = np.sin((dec2 - dec1) / 2) ** 2 + np.cos(dec1) * np.cos(dec2) * np.sin((ra2 - ra1) / 2) ** 2
    return np.degrees(2 * np.arcsin(np.sqrt(np.clip(h, 0, 1))))


def in_polygon(ra, dec, verts):
    """Points inside a spherical polygon whose edges are great circles (< hemisphere)."""
    V = _unit(np.array([v[0] for v in verts]), np.array([v[1] for v in verts]))
    c = V.sum(axis=0)
    c /= np.linalg.norm(c)
    if np.any(V @ c <= 1e-9):
        raise ADQLError("POLYGON must fit inside a hemisphere")
    e1 = np.cross([0.0, 0.0, 1.0], c)
    if np.linalg.norm(e1) < 1e-9:
        e1 = np.cross([1.0, 0.0, 0.0], c)
    e1 /= np.linalg.norm(e1)
    e2 = np.cross(c, e1)
    # gnomonic projection: great circles become straight lines
    vx, vy = (V @ e1) / (V @ c), (V @ e2) / (V @ c)
    P = _unit(np.asarray(ra, dtype=float), np.asarray(dec, dtype=float))
    pc_ = P @ c
    front = pc_ > 1e-12
    with np.errstate(divide="ignore", invalid="ignore"):
        px, py = (P @ e1) / pc_, (P @ e2) / pc_
    inside = np.zeros(len(px), dtype=bool)
    n = len(vx)
    for i in range(n):
        x1, y1, x2, y2 = vx[i], vy[i], vx[(i + 1) % n], vy[(i + 1) % n]
        crosses = (y1 > py) != (y2 > py)
        with np.errstate(divide="ignore", invalid="ignore"):
            xint = x1 + (py - y1) * (x2 - x1) / (y2 - y1)
        inside ^= crosses & (px < xint)
    return inside & front & np.isfinite(px)


def in_box(ra, dec, ra0, dec0, w, h):
    """BOX as a coordinate range: |dec-dec0| <= h/2 and RA within w/2 of ra0 (wrapping)."""
    dra = (np.asarray(ra, dtype=float) - ra0 + 180.0) % 360.0 - 180.0
    return (np.abs(dra) <= w / 2) & (np.abs(np.asarray(dec, dtype=float) - dec0) <= h / 2)


# =====================================================================================
# Expression evaluation (pyarrow compute)
# =====================================================================================
GEOM = ("point", "circle", "polygon", "box")
AGG_FUNCS = {"COUNT": "count", "SUM": "sum", "AVG": "mean", "MIN": "min", "MAX": "max"}


def walk(node):
    """Yield all IR nodes under node (depth first)."""
    if isinstance(node, tuple):
        yield node
        for x in node[1:]:
            if isinstance(x, tuple):
                yield from walk(x)
            elif isinstance(x, list):
                for y in x:
                    if isinstance(y, tuple):
                        yield from walk(y)


def has_agg(node):
    return node is not None and any(n[0] == "agg" for n in walk(node))


def conjuncts(node):
    if node is None:
        return []
    return list(node[1]) if node[0] == "and" else [node]


class Scope:
    """Maps column references to internal frame column names ('alias.column')."""

    def __init__(self):
        self.tables = []  # (alias, TableInfo, names it can be qualified with)

    def add(self, alias, info):
        quals = {alias, info.full_name, info.full_name.split(".")[1]}
        if any(alias == a for a, _, _ in self.tables):
            raise ADQLError(f"Duplicate table alias {alias}")
        self.tables.append((alias, info, quals))

    def resolve(self, node, required=True):
        _, qual, name = node
        cands = []
        for alias, info, quals in self.tables:
            if qual is not None and qual not in quals:
                continue
            if name in info.columns:
                cands.append(f"{alias}.{name}")
        if len(cands) == 1:
            return cands[0]
        if not required:
            return None
        if not cands:
            raise ADQLError(f"Unknown column {qual + '.' if qual else ''}{name}")
        raise ADQLError(f"Ambiguous column {name}; qualify it with a table name")

    def table_of(self, internal):
        alias = internal.split(".", 1)[0]
        for a, info, _ in self.tables:
            if a == alias:
                return info
        return None


def canon(node, scope, aliases=None):
    """Canonical key of an expression (columns resolved) for GROUP BY / aggregate matching."""
    if not isinstance(node, tuple):
        return repr(node)
    if node[0] == "col":
        internal = scope.resolve(node, required=False)
        if internal is None and aliases and node[1] is None and node[2] in aliases:
            return f"alias:{node[2]}"
        return f"col:{internal or node[2]}"
    parts = []
    for x in node:
        if isinstance(x, tuple):
            parts.append(canon(x, scope, aliases))
        elif isinstance(x, list):
            parts.append("[" + ",".join(canon(y, scope, aliases) for y in x) + "]")
        else:
            parts.append(repr(x))
    return "(" + ",".join(parts) + ")"


class Evaluator:
    def __init__(self, scope, table: pa.Table, subst=None, aliases=None):
        self.scope = scope
        self.t = table
        self.n = table.num_rows
        self.subst = subst or {}
        self.aliases = aliases or {}

    # -- helpers --
    def num(self, v):
        """numpy float array (NaN for null) or python float for scalars."""
        if isinstance(v, pa.Scalar):
            x = v.as_py()
            return np.nan if x is None else float(x)
        if isinstance(v, (int, float)):
            return float(v)
        if isinstance(v, (pa.ChunkedArray, pa.Array)):
            if pa.types.is_list(v.type) or pa.types.is_large_list(v.type):
                raise ADQLError("Array columns cannot be used in expressions or conditions")
            if not (pa.types.is_integer(v.type) or pa.types.is_floating(v.type) or pa.types.is_decimal(v.type)):
                raise ADQLError(f"Expected a number, got {v.type}")
            return pc.cast(v, pa.float64()).to_numpy(zero_copy_only=False)
        raise ADQLError("Expected a numeric value")

    def arr(self, v):
        if isinstance(v, np.ndarray):
            return pa.array(v)
        return v

    def scalar_check(self, v):
        if isinstance(v, (pa.ChunkedArray, pa.Array)) and (pa.types.is_list(v.type) or pa.types.is_large_list(v.type)):
            raise ADQLError("Array columns cannot be used in expressions or conditions")
        return v

    # -- main --
    def ev(self, node):  # noqa: C901
        key = None
        if self.subst:
            key = canon(node, self.scope, self.aliases)
            if key in self.subst:
                return self.subst[key]
        k = node[0]
        if k == "col":
            if node[1] is None and node[2] in self.aliases and self.scope.resolve(node, required=False) is None:
                return self.ev(self.aliases[node[2]])
            name = self.scope.resolve(node)
            if self.subst:
                raise ADQLError(f"Column {node[2]} must appear in GROUP BY or inside an aggregate")
            if name not in self.t.column_names:
                raise ADQLError(f"Column {node[2]} is not available here")
            return self.t.column(name)
        if k == "lit":
            return pa.scalar(node[1])
        if k == "null":
            return pa.scalar(None)
        if k == "neg":
            return pc.negate(self.scalar_check(self.ev(node[1])))
        if k == "bin":
            op = node[1]
            a, b = self.scalar_check(self.ev(node[2])), self.scalar_check(self.ev(node[3]))
            if op == "||":
                return pc.binary_join_element_wise(pc.cast(a, pa.string()), pc.cast(b, pa.string()), "")
            fn = {"+": pc.add, "-": pc.subtract, "*": pc.multiply, "/": pc.divide,
                  "&": pc.bit_wise_and, "|": pc.bit_wise_or, "^": pc.bit_wise_xor}[op]
            try:
                return fn(a, b)
            except (pa.ArrowNotImplementedError, pa.ArrowInvalid) as e:
                raise ADQLError(f"Cannot apply {op}: {e}") from None
        if k == "cmp":
            a, b = node[2], node[3]
            fa, fb = self.scalar_check(self.ev(a)), self.scalar_check(self.ev(b))
            fn = {"=": pc.equal, "!=": pc.not_equal, "<": pc.less, "<=": pc.less_equal,
                  ">": pc.greater, ">=": pc.greater_equal}[node[1]]
            try:
                return fn(fa, fb)
            except (pa.ArrowNotImplementedError, pa.ArrowInvalid) as e:
                raise ADQLError(f"Cannot compare: {e}") from None
        if k == "and":
            out = self.ev(node[1][0])
            for x in node[1][1:]:
                out = pc.and_kleene(out, self.ev(x))
            return out
        if k == "or":
            out = self.ev(node[1][0])
            for x in node[1][1:]:
                out = pc.or_kleene(out, self.ev(x))
            return out
        if k == "not":
            return pc.invert(self.ev(node[1]))
        if k == "between":
            x = self.scalar_check(self.ev(node[1]))
            r = pc.and_kleene(pc.greater_equal(x, self.ev(node[2])), pc.less_equal(x, self.ev(node[3])))
            return pc.invert(r) if node[4] else r
        if k == "in":
            x = self.scalar_check(self.ev(node[1]))
            vals = []
            for v in node[2]:
                cv = self.ev(v)
                if not isinstance(cv, pa.Scalar):
                    raise ADQLError("IN list values must be constants")
                vals.append(cv.as_py())
            vs = pa.array(vals)
            if isinstance(x, pa.Scalar):
                r = pa.scalar(x.as_py() in vals) if x.is_valid else pa.scalar(None, pa.bool_())
            else:
                try:
                    vs = vs.cast(x.type)
                except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
                    x = pc.cast(x, pa.float64())
                    vs = vs.cast(pa.float64())
                r = pc.if_else(pc.is_null(x), pa.scalar(None, pa.bool_()), pc.is_in(x, value_set=vs))
            return pc.invert(r) if node[3] else r
        if k == "like":
            x = self.scalar_check(self.ev(node[1]))
            pat = self.ev(node[2])
            if not isinstance(pat, pa.Scalar):
                raise ADQLError("LIKE pattern must be a constant string")
            r = pc.match_like(pc.cast(x, pa.string()), pat.as_py(), ignore_case=node[4])
            return pc.invert(r) if node[3] else r
        if k == "isnull":
            x = self.ev(node[1])
            if isinstance(x, pa.Scalar):
                return pa.scalar(x.is_valid if node[2] else not x.is_valid)
            return pc.is_valid(x) if node[2] else pc.is_null(x)
        if k == "func":
            return self.func(node[1], node[2])
        if k in ("contains", "intersects"):
            return self.contains(node[1], node[2])
        if k == "distance":
            ra1, dec1, ra2, dec2 = (self.num(self.ev(x)) for x in node[1:5])
            d = angdist(ra1, dec1, ra2, dec2)
            return pa.scalar(float(d)) if np.ndim(d) == 0 else pa.array(d)
        if k == "agg":
            raise ADQLError("Aggregate functions are only allowed in SELECT, HAVING and ORDER BY")
        if k in GEOM:
            raise ADQLError(f"{k.upper()} can only be used inside CONTAINS, INTERSECTS, DISTANCE, COORD1/COORD2")
        raise ADQLError(f"Unsupported expression {k}")

    def func(self, name, args):  # noqa: C901
        if name in ("COORD1", "COORD2"):
            if len(args) != 1 or args[0][0] != "point":
                raise ADQLError(f"{name} expects a POINT")
            return self.ev(args[0][1] if name == "COORD1" else args[0][2])
        if name == "PI":
            return pa.scalar(math.pi)
        if name == "RAND":
            rng = np.random.default_rng(int(self.num(self.ev(args[0]))) if args else None)
            return pa.array(rng.random(self.n))
        vals = [self.scalar_check(self.ev(a)) for a in args]
        unary = {"ABS": pc.abs, "CEILING": pc.ceil, "FLOOR": pc.floor, "EXP": pc.exp, "LOG": pc.ln,
                 "LOG10": pc.log10, "SQRT": pc.sqrt, "SIN": pc.sin, "COS": pc.cos, "TAN": pc.tan,
                 "ASIN": pc.asin, "ACOS": pc.acos, "ATAN": pc.atan, "BITNOT": pc.bit_wise_not}
        try:
            if name in unary and len(vals) == 1:
                v = vals[0]
                if name not in ("ABS", "BITNOT", "CEILING", "FLOOR"):
                    v = pc.cast(v, pa.float64())
                return unary[name](v)
            if name == "COT" and len(vals) == 1:
                return pc.divide(1.0, pc.tan(pc.cast(vals[0], pa.float64())))
            if name == "DEGREES":
                return pc.multiply(pc.cast(vals[0], pa.float64()), 180.0 / math.pi)
            if name == "RADIANS":
                return pc.multiply(pc.cast(vals[0], pa.float64()), math.pi / 180.0)
            if name == "POWER" and len(vals) == 2:
                return pc.power(pc.cast(vals[0], pa.float64()), pc.cast(vals[1], pa.float64()))
            if name == "ATAN2" and len(vals) == 2:
                return pc.atan2(pc.cast(vals[0], pa.float64()), pc.cast(vals[1], pa.float64()))
            if name == "MOD" and len(vals) == 2:
                a, b = vals
                return pc.subtract(a, pc.multiply(pc.trunc(pc.divide(pc.cast(a, pa.float64()), pc.cast(b, pa.float64()))), b))
            if name in ("ROUND", "TRUNCATE"):
                nd = int(vals[1].as_py()) if len(vals) > 1 else 0
                v = pc.cast(vals[0], pa.float64())
                if name == "ROUND":
                    return pc.round(v, ndigits=nd, round_mode="half_towards_infinity")
                f = 10.0 ** nd
                return pc.divide(pc.trunc(pc.multiply(v, f)), f)
        except (pa.ArrowNotImplementedError, pa.ArrowInvalid) as e:
            raise ADQLError(f"{name}: {e}") from None
        raise ADQLError(f"Unsupported function {name}")

    def contains(self, a, b):
        if a[0] != "point":
            raise ADQLError("Only CONTAINS/INTERSECTS of a POINT in a region is supported")
        ra, dec = self.num(self.ev(a[1])), self.num(self.ev(a[2]))
        kind = b[0]
        if kind == "circle":
            cra, cdec, r = (self.num(self.ev(x)) for x in b[1:4])
            res = angdist(ra, dec, cra, cdec) <= r
        elif kind == "polygon":
            coords = [self.ev(x) for x in b[1]]
            if any(not isinstance(c, pa.Scalar) for c in coords):
                raise ADQLError("POLYGON vertices must be constants")
            v = [float(c.as_py()) for c in coords]
            if len(v) % 2:
                raise ADQLError("POLYGON needs an even number of coordinates")
            res = in_polygon(np.atleast_1d(ra), np.atleast_1d(dec), list(zip(v[0::2], v[1::2])))
            if np.ndim(ra) == 0:
                res = res[0]
        elif kind == "box":
            bra, bdec, w, h = (self.num(self.ev(x)) for x in b[1:5])
            res = in_box(ra, dec, bra, bdec, w, h)
        elif kind == "point":
            pra, pdec = self.num(self.ev(b[1])), self.num(self.ev(b[2]))
            res = angdist(ra, dec, pra, pdec) == 0
        else:
            raise ADQLError("CONTAINS/INTERSECTS needs a CIRCLE, POLYGON or BOX region")
        if np.ndim(res) == 0:
            return pa.scalar(int(bool(res)), pa.int32())
        return pa.array(np.asarray(res, dtype=np.int32))


def materialize(v, n):
    """Turn a scalar result into an array of length n."""
    if isinstance(v, pa.Scalar):
        if not v.is_valid:
            return pa.nulls(n, type=v.type if v.type != pa.null() else pa.float64())
        return pa.array([v.as_py()] * n, type=v.type)
    if isinstance(v, np.ndarray):
        return pa.array(v)
    return v


def mask_of(v, n):
    """Boolean filter (NULL -> False) from a predicate result."""
    if isinstance(v, pa.Scalar):
        return pa.array(np.full(n, bool(v.as_py()) if v.is_valid else False))
    if not pa.types.is_boolean(v.type):
        raise ADQLError("WHERE/ON/HAVING conditions must be boolean")
    return pc.fill_null(v, False)


# =====================================================================================
# Planning helpers
# =====================================================================================
def const(node, scope):
    """Evaluate a column-free expression to a python value, or None if it uses columns."""
    if any(n[0] in ("col", "agg") for n in walk(node)):
        return None
    v = Evaluator(scope, pa.table({"_": pa.array([0])})).ev(node)
    return v.as_py() if isinstance(v, pa.Scalar) else None


def point_cols(node, scope):
    """('col','col') of a POINT -> internal names, or None."""
    if node[0] != "point" or node[1][0] != "col" or node[2][0] != "col":
        return None
    return scope.resolve(node[1], required=False), scope.resolve(node[2], required=False)


def contains_parts(c):
    """For cmp(=,1,CONTAINS(a,b)) in either order, return (a, b)."""
    if c[0] != "cmp" or c[1] != "=":
        return None
    a, b = c[2], c[3]
    if a[0] == "lit" and a[1] == 1 and b[0] in ("contains", "intersects"):
        return b[1], b[2]
    if b[0] == "lit" and b[1] == 1 and a[0] in ("contains", "intersects"):
        return a[1], a[2]
    return None


def distance_parts(c):
    """For DISTANCE(...) < r forms return (p1coords, p2coords, r_node)."""
    if c[0] != "cmp":
        return None
    op, a, b = c[1], c[2], c[3]
    if a[0] == "distance" and op in ("<", "<="):
        return a, b
    if b[0] == "distance" and op in (">", ">="):
        return b, a
    return None


def spatial_pushdown(conjs, alias, info, scope):
    """An lsdb search for the first CONTAINS/DISTANCE condition on this table's ra/dec."""
    ra_int, dec_int = f"{alias}.{info.ra_col}", f"{alias}.{info.dec_col}"
    for c in conjs:
        cp = contains_parts(c)
        if cp:
            pt, region = cp
            if point_cols(pt, scope) != (ra_int, dec_int):
                continue
            if region[0] == "circle":
                v = [const(x, scope) for x in region[1:4]]
                if None not in v:
                    return lsdb.ConeSearch(ra=v[0], dec=v[1], radius_arcsec=v[2] * 3600)
            elif region[0] == "polygon":
                v = [const(x, scope) for x in region[1]]
                if None not in v:
                    return lsdb.PolygonSearch(vertices=list(zip(v[0::2], v[1::2])))
            elif region[0] == "box":
                v = [const(x, scope) for x in region[1:5]]
                if None not in v:
                    ra0, dec0, w, h = v
                    lo, hi = (ra0 - w / 2) % 360, (ra0 + w / 2) % 360
                    if w >= 360:
                        lo, hi = 0.0, 360.0
                    return lsdb.BoxSearch(ra=(lo, hi), dec=(max(dec0 - h / 2, -90), min(dec0 + h / 2, 90)))
        dp = distance_parts(c)
        if dp:
            d, rnode = dp
            r = const(rnode, scope)
            if r is None:
                continue
            p1 = (scope.resolve(d[1], False) if d[1][0] == "col" else None,
                  scope.resolve(d[2], False) if d[2][0] == "col" else None)
            p2 = (scope.resolve(d[3], False) if d[3][0] == "col" else None,
                  scope.resolve(d[4], False) if d[4][0] == "col" else None)
            other = None
            if p1 == (ra_int, dec_int):
                other = (const(d[3], scope), const(d[4], scope))
            elif p2 == (ra_int, dec_int):
                other = (const(d[1], scope), const(d[2], scope))
            if other and None not in other:
                return lsdb.ConeSearch(ra=other[0], dec=other[1], radius_arcsec=r * 3600)
    return None


def filter_pushdown(conjs, alias, info, scope):
    """Simple 'column op constant' conditions as pyarrow DNF filters (one AND group)."""
    out = []
    opmap = {"=": "==", "!=": "!=", "<": "<", "<=": "<=", ">": ">", ">=": ">="}
    flip = {"<": ">", "<=": ">=", ">": "<", ">=": "<=", "=": "=", "!=": "!="}

    def col_of(n):
        if n[0] != "col":
            return None
        r = scope.resolve(n, required=False)
        if r is None or not r.startswith(alias + "."):
            return None
        name = r.split(".", 1)[1]
        t = info.schema.field(name).type
        if not (pa.types.is_integer(t) or pa.types.is_floating(t) or pa.types.is_boolean(t)):
            return None
        return name, t

    def ok(t, v):
        if isinstance(v, bool):
            return pa.types.is_boolean(t)
        if isinstance(v, int):
            return pa.types.is_integer(t) or pa.types.is_floating(t)
        if isinstance(v, float):
            return pa.types.is_floating(t)
        return False

    for c in conjs:
        if c[0] == "cmp":
            a, b = c[2], c[3]
            ca, cb = col_of(a), col_of(b)
            if ca and not cb:
                v = const(b, scope)
                if v is not None and ok(ca[1], v):
                    out.append((ca[0], opmap[c[1]], v))
            elif cb and not ca:
                v = const(a, scope)
                if v is not None and ok(cb[1], v):
                    out.append((cb[0], opmap[flip[c[1]]], v))
        elif c[0] == "between" and not c[4]:
            ca = col_of(c[1])
            lo, hi = const(c[2], scope), const(c[3], scope)
            if ca and lo is not None and hi is not None and ok(ca[1], lo) and ok(ca[1], hi):
                out += [(ca[0], ">=", lo), (ca[0], "<=", hi)]
        elif c[0] == "in" and not c[3]:
            ca = col_of(c[1])
            vals = [const(v, scope) for v in c[2]]
            if ca and all(v is not None and ok(ca[1], v) for v in vals):
                out.append((ca[0], "in", vals))
    return out or None


# =====================================================================================
# Query execution
# =====================================================================================
def _part_table(part, read_cols, names):
    """One LSDB partition (pandas, _healpix_29 as index) as an arrow table with internal names."""
    if "_healpix_29" in read_cols and "_healpix_29" not in part.columns:
        part = part.reset_index()
    return pa.Table.from_pandas(part, preserve_index=False).select(read_cols).rename_columns(names)


@dataclass
class QueryResult:
    table: pa.Table
    fields: list  # [{name, datatype, arraysize, unit, ucd, description}]
    overflow: bool = False
    infos: list = field(default_factory=list)


class Executor:
    def __init__(self, registry, uploads=None, abort_check=None):
        self.registry = registry
        self.uploads = uploads or {}
        self.abort_check = abort_check or (lambda: False)
        self.infos = []

    def check_abort(self):
        if self.abort_check():
            raise QueryAborted()

    # ---------------------------------------------------------------- entry point
    def run(self, adql, maxrec=None, default_maxrec=None, hard_maxrec=None):
        """Run a query. maxrec: client MAXREC; without it a TOP n is honoured up to hard_maxrec and a
        query without TOP is capped at default_maxrec. OVERFLOW is flagged when the service cap cut it."""
        q = parse_adql(adql)
        scope = Scope()
        refs = self._flatten_from(q["from"], scope)
        aliases = {it[2]: it[1] for it in q["select"] if it[0] == "item" and it[2]}

        top = q["top"]
        if maxrec is not None:
            cap = min(maxrec, hard_maxrec) if hard_maxrec is not None else maxrec
        elif top is not None:
            cap = hard_maxrec
        else:
            cap = default_maxrec
        limit = top
        overflow_possible = False
        if cap is not None and (limit is None or cap < limit):
            limit = cap
            overflow_possible = True

        is_agg = bool(q["group_by"]) or any(has_agg(it[1]) for it in q["select"] if it[0] == "item") \
            or has_agg(q["having"]) or any(has_agg(o[0]) for o in q["order_by"])
        if has_agg(q["where"]):
            raise ADQLError("Aggregate functions are not allowed in WHERE")

        need = self._needed_columns(q, scope, aliases)
        stop_after = None
        order_exprs = self._order_exprs(q, aliases)
        if limit is not None and not is_agg and not q["distinct"]:
            stop_after = q["offset"] + limit + 1
        frame = self._acquire(q, scope, refs, need, stop_after,
                              order_exprs if (stop_after and q["order_by"]) else None, aliases)
        self.check_abort()

        # ---- aggregation / projection
        if is_agg:
            out, fields, order_keys = self._aggregate(q, scope, frame, aliases)
        else:
            out, fields = self._project(q, scope, frame, aliases)
            order_keys = [(Evaluator(scope, frame, aliases=aliases).ev(e), desc)
                          for e, desc in order_exprs] if q["order_by"] and not q["distinct"] else None

        if q["distinct"]:
            for f in out.schema:
                if pa.types.is_list(f.type) or pa.types.is_large_list(f.type):
                    raise ADQLError("DISTINCT is not supported with array columns")
            out = out.group_by(out.column_names, use_threads=False).aggregate([])
            if q["order_by"]:
                order_keys = []
                for e, desc in q["order_by"]:
                    name = self._output_ref(e, out.column_names, q)
                    order_keys.append((out.column(name), desc))

        if order_keys:
            keys = pa.table({f"k{i}": materialize(v, out.num_rows) for i, (v, _) in enumerate(order_keys)})
            idx = pc.sort_indices(keys, sort_keys=[(f"k{i}", "descending" if d else "ascending", "at_end")
                                                   for i, (_, d) in enumerate(order_keys)])
            out = out.take(idx)

        total = out.num_rows
        start = min(q["offset"], total)
        out = out.slice(start, total - start)
        overflow = False
        if limit is not None:
            if overflow_possible and out.num_rows > limit:
                overflow = True
            out = out.slice(0, limit)
        return QueryResult(out, fields, overflow, self.infos)

    # ---------------------------------------------------------------- FROM
    def _flatten_from(self, node, scope):
        if node is None:
            raise ADQLError("A FROM clause is required")
        if node[0] == "table":
            info = self.registry.lookup(node[1], node[2], self.uploads)
            alias = node[3] or node[2]
            scope.add(alias, info)
            return [(alias, info)]
        _, jtype, left, right, on, using, natural = node
        refs = self._flatten_from(left, scope) + self._flatten_from(right, scope)
        if len(refs) > 2:
            raise ADQLError("Joins of more than two tables are not supported")
        return refs

    def _join_spec(self, node):
        return (node[1], node[4], node[5], node[6]) if node[0] == "join" else None

    # ---------------------------------------------------------------- columns
    def _needed_columns(self, q, scope, aliases):
        need = {alias: set() for alias, _, _ in scope.tables}
        nodes = [q["where"], q["having"]] + [g for g in q["group_by"]] + [o[0] for o in q["order_by"]]
        if q["from"][0] == "join":
            nodes.append(q["from"][4])
        for it in q["select"]:
            if it[0] == "star":
                for alias, info, quals in scope.tables:
                    if it[1] is None or it[1] in quals:
                        need[alias].update(info.columns)
                if it[1] is not None and not any(it[1] in quals for _, _, quals in scope.tables):
                    raise ADQLError(f"Unknown table {it[1]} in {it[1]}.*")
            else:
                nodes.append(it[1])
        for n in nodes:
            if n is None:
                continue
            for x in walk(n):
                if x[0] == "col":
                    r = scope.resolve(x, required=not (x[1] is None and x[2] in aliases))
                    if r:
                        a, c = r.split(".", 1)
                        need[a].add(c)
        if q["from"][0] == "join" and q["from"][5]:
            for c in q["from"][5]:
                for alias in need:
                    need[alias].add(c)
        return need

    def _order_exprs(self, q, aliases):
        out = []
        items = [it for it in q["select"] if it[0] == "item"]
        for e, desc in q["order_by"]:
            if e[0] == "lit" and isinstance(e[1], int):
                if any(it[0] == "star" for it in q["select"]) or not (1 <= e[1] <= len(items)):
                    if not (1 <= e[1] <= len(q["select"])) or q["select"][e[1] - 1][0] != "item":
                        raise ADQLError(f"ORDER BY {e[1]} is not a valid column position")
                    e = q["select"][e[1] - 1][1]
                else:
                    e = items[e[1] - 1][1]
            elif e[0] == "col" and e[1] is None and e[2] in aliases:
                e = aliases[e[2]]
            out.append((e, desc))
        return out

    def _output_ref(self, e, names, q):
        if e[0] == "lit" and isinstance(e[1], int) and 1 <= e[1] <= len(names):
            return names[e[1] - 1]
        if e[0] == "col" and e[2] in names:
            return e[2]
        raise ADQLError("With DISTINCT, ORDER BY must refer to selected columns")

    # ---------------------------------------------------------------- data acquisition
    def _acquire(self, q, scope, refs, need, stop_after, order_exprs, aliases):
        where = q["where"]
        if len(refs) == 1:
            alias, info = refs[0]
            cols = [c for c in info.columns if c in need[alias]]
            if info.kind == "memory":
                t = self._memory_frame(alias, info, cols)
                return self._filter(t, where, scope, aliases)
            return self._scan_hats(alias, info, cols, conjuncts(where), where, scope, stop_after, order_exprs, aliases)
        return self._join(q, scope, refs, need, aliases)

    def _memory_frame(self, alias, info, cols):
        t = info.table.select(cols) if cols else pa.table({f"{alias}.__row": pa.array(np.zeros(info.table.num_rows, np.int8))})
        if cols:
            t = t.rename_columns([f"{alias}.{c}" for c in cols])
        return t

    def _filter(self, t, cond, scope, aliases=None):
        if cond is None:
            return t
        return t.filter(mask_of(Evaluator(scope, t, aliases=None).ev(cond), t.num_rows))

    def _empty_frame(self, alias, info, cols):
        return pa.table({f"{alias}.{c}": pa.array([], type=info.schema.field(c).type) for c in cols}) \
            if cols else pa.table({f"{alias}.__row": pa.array([], pa.int8())})

    def _open(self, info, cols, search, filters, margin=False):
        kwargs = {"columns": cols, "search_filter": search}
        if margin:
            kwargs["margin_cache"] = info.margin_path
        try:
            return lsdb.open_catalog(info.path, filters=filters, **kwargs)
        except ValueError as e:
            if "no coverage" in str(e).lower() or "empty" in str(e).lower():
                return None
            if filters:  # pushdown problem: fall back to exact evaluation only
                return self._open(info, cols, search, None, margin)
            raise

    def _scan_hats(self, alias, info, cols, conjs, where, scope, stop_after, order_exprs, aliases):
        search = spatial_pushdown(conjs, alias, info, scope)
        filters = filter_pushdown(conjs, alias, info, scope)
        read_cols = list(cols) or [info.ra_col]
        cat = self._open(info, read_cols, search, filters)
        if cat is None:
            return self._empty_frame(alias, info, cols)
        names = [f"{alias}.{c}" for c in read_cols]

        def process(part):
            t = _part_table(part, read_cols, names)
            if where is not None:
                t = t.filter(mask_of(Evaluator(scope, t).ev(where), t.num_rows))
            if order_exprs and stop_after and t.num_rows > stop_after:
                t = self._topk(t, order_exprs, scope, stop_after, aliases)
            return t

        parts = cat.to_delayed()
        acc, total = [], 0
        for i in range(0, len(parts), SCAN_WORKERS):
            self.check_abort()
            batch = [dask.delayed(process)(p) for p in parts[i:i + SCAN_WORKERS]]
            res = dask.compute(*batch, scheduler="threads", num_workers=SCAN_WORKERS)
            acc.extend(r for r in res if r.num_rows)
            total = sum(r.num_rows for r in acc)
            if total > MAX_ROWS:
                raise ADQLError(f"Query selects more than {MAX_ROWS} rows before aggregation; narrow it down")
            if stop_after and total >= stop_after:
                if order_exprs:  # keep the best stop_after rows so far, continue scanning
                    merged = pa.concat_tables(acc)
                    acc = [self._topk(merged, order_exprs, scope, stop_after, aliases)]
                else:
                    break
        if not acc:
            return self._empty_frame(alias, info, cols)
        out = pa.concat_tables(acc)
        if not cols:  # e.g. COUNT(*): only the row count matters
            return pa.table({f"{alias}.__row": pa.array(np.zeros(out.num_rows, np.int8))})
        return out

    def _topk(self, t, order_exprs, scope, k, aliases):
        ev = Evaluator(scope, t, aliases=aliases)
        keys = pa.table({f"k{i}": materialize(ev.ev(e), t.num_rows) for i, (e, _) in enumerate(order_exprs)})
        idx = pc.sort_indices(keys, sort_keys=[(f"k{i}", "descending" if d else "ascending", "at_end")
                                               for i, (_, d) in enumerate(order_exprs)])
        return t.take(idx.slice(0, k))

    # ---------------------------------------------------------------- joins
    def _join(self, q, scope, refs, need, aliases):
        _, jtype, _, _, on, using, natural = q["from"]
        (la, li), (ra_, ri) = refs
        where_conjs = conjuncts(q["where"])
        on_conjs = conjuncts(on)
        if natural or using:
            common = using or [c for c in li.columns if c in ri.columns]
            if not common:
                raise ADQLError("NATURAL JOIN tables share no columns")
            on_conjs += [("cmp", "=", ("col", la, c), ("col", ra_, c)) for c in common]
        cond_pool = on_conjs + (where_conjs if jtype == "inner" else [])
        n_join_conds = len(using or []) if (natural or using) else 1
        if jtype == "left" and len(on_conjs) > max(n_join_conds, 1):
            raise ADQLError("LEFT JOIN supports a single join condition; put other conditions in WHERE")
        kinds = (li.kind, ri.kind)
        if kinds == ("hats", "hats"):
            raise ADQLError("Joining two catalogs is not supported; upload a table (TAP_UPLOAD) instead")

        if "hats" in kinds:
            h_alias, h_info = (la, li) if li.kind == "hats" else (ra_, ri)
            m_alias, m_info = (ra_, ri) if li.kind == "hats" else (la, li)
            if jtype == "left" and li.kind == "hats":
                raise ADQLError("LEFT JOIN with the catalog on the left is not supported; put the upload first")
            hcols = [c for c in h_info.columns if c in need[h_alias]]
            mcols = [c for c in m_info.columns if c in need[m_alias]]
            mframe = self._memory_frame(m_alias, m_info, mcols)
            xm = self._find_xmatch(cond_pool, h_alias, h_info, m_alias, scope)
            h_only = [c for c in where_conjs if self._only_table(c, h_alias, scope)] if jtype == "inner" else []
            if xm:
                frame = self._crossmatch(h_alias, h_info, hcols, m_alias, m_info, mframe, xm, h_only, scope, jtype)
            else:
                eq = self._find_equi(cond_pool, h_alias, m_alias, scope)
                if not eq:
                    raise ADQLError("A join between a catalog and an upload needs a CONTAINS(POINT, CIRCLE), "
                                    "DISTANCE(...) < r, or column = column condition")
                frame = self._equijoin(h_alias, h_info, hcols, mframe, eq, h_only, scope, jtype)
            if jtype == "inner":
                frame = self._filter(frame, ("and", on_conjs) if on_conjs else None, scope)
            return self._filter(frame, q["where"], scope)

        # memory x memory
        lt = self._memory_frame(la, li, [c for c in li.columns if c in need[la]])
        rt = self._memory_frame(ra_, ri, [c for c in ri.columns if c in need[ra_]])
        eq = self._find_equi(cond_pool, la, ra_, scope)
        if eq:
            lk, rk = zip(*eq)
            frame = lt.join(rt, keys=list(lk), right_keys=list(rk),
                            join_type="left outer" if jtype == "left" else "inner", coalesce_keys=False,
                            use_threads=False)
        else:
            if lt.num_rows * rt.num_rows > 5_000_000:
                raise ADQLError("Join without an equality condition would be too large")
            li_idx = np.repeat(np.arange(lt.num_rows), rt.num_rows)
            ri_idx = np.tile(np.arange(rt.num_rows), lt.num_rows)
            cols = {n: lt.column(n).take(pa.array(li_idx)) for n in lt.column_names}
            cols.update({n: rt.column(n).take(pa.array(ri_idx)) for n in rt.column_names})
            frame = pa.table(cols)
        if jtype == "inner":
            frame = self._filter(frame, ("and", on_conjs) if on_conjs else None, scope)
        return self._filter(frame, q["where"], scope)

    def _only_table(self, c, alias, scope):
        cols = [x for x in walk(c) if x[0] == "col"]
        return bool(cols) and all((scope.resolve(x, False) or "").startswith(alias + ".") for x in cols)

    def _find_equi(self, conds, a1, a2, scope):
        out = []
        for c in conds:
            if c[0] == "cmp" and c[1] == "=" and c[2][0] == "col" and c[3][0] == "col":
                x, y = scope.resolve(c[2], False), scope.resolve(c[3], False)
                if x and y:
                    if x.startswith(a1 + ".") and y.startswith(a2 + "."):
                        out.append((x, y))
                    elif y.startswith(a1 + ".") and x.startswith(a2 + "."):
                        out.append((y, x))
        return out

    def _find_xmatch(self, conds, h_alias, h_info, m_alias, scope):
        """(m_ra_internal, m_dec_internal, radius_deg) for a spatial join condition."""
        hpair = (f"{h_alias}.{h_info.ra_col}", f"{h_alias}.{h_info.dec_col}")

        def mpair(ra_node, dec_node):
            if ra_node[0] != "col" or dec_node[0] != "col":
                return None
            p = (scope.resolve(ra_node, False), scope.resolve(dec_node, False))
            return p if all(x and x.startswith(m_alias + ".") for x in p) else None

        for c in conds:
            cp = contains_parts(c)
            if cp and cp[1][0] == "circle":
                pt, circ = cp
                r = const(circ[3], scope)
                if r is None:
                    continue
                if point_cols(pt, scope) == hpair:
                    m = mpair(circ[1], circ[2])
                elif pt[0] == "point" and circ[1][0] == "col" and circ[2][0] == "col" and \
                        (scope.resolve(circ[1], False), scope.resolve(circ[2], False)) == hpair:
                    m = mpair(pt[1], pt[2])
                else:
                    m = None
                if m:
                    return m[0], m[1], r
            dp = distance_parts(c)
            if dp:
                d, rnode = dp
                r = const(rnode, scope)
                if r is None or not all(x[0] == "col" for x in d[1:5]):
                    continue
                p1 = (scope.resolve(d[1], False), scope.resolve(d[2], False))
                p2 = (scope.resolve(d[3], False), scope.resolve(d[4], False))
                if p1 == hpair and mpair(d[3], d[4]):
                    return p2[0], p2[1], r
                if p2 == hpair and mpair(d[1], d[2]):
                    return p1[0], p1[1], r
        return None

    def _crossmatch(self, h_alias, h_info, hcols, m_alias, m_info, mframe, xm, h_only, scope, jtype):
        from mocpy import MOC
        import astropy.units as u

        m_ra, m_dec, r_deg = xm
        r_arcsec = r_deg * 3600.0
        if not h_info.margin_path:
            raise ADQLError(f"{h_info.full_name} has no margin cache, so crossmatches are not available")
        if r_arcsec > h_info.margin_arcsec:
            raise ADQLError(f"Crossmatch radius {r_arcsec:g} arcsec exceeds the catalog margin "
                            f"({h_info.margin_arcsec:g} arcsec)")
        if r_arcsec <= 0:
            raise ADQLError("Crossmatch radius must be positive")
        mdf = mframe.to_pandas()
        mdf["__xm_row"] = np.arange(len(mdf))
        mdf["__xm_ra"] = mframe.column(m_ra).to_numpy(zero_copy_only=False).astype(float)
        mdf["__xm_dec"] = mframe.column(m_dec).to_numpy(zero_copy_only=False).astype(float)
        good = np.isfinite(mdf["__xm_ra"]) & np.isfinite(mdf["__xm_dec"])
        read_cols = sorted(set(hcols) | {h_info.ra_col, h_info.dec_col})
        hnames = {c: f"{h_alias}.{c}" for c in read_cols}
        empty = self._empty_frame(h_alias, h_info, read_cols)

        def left_only():
            base = mframe if jtype == "left" else mframe.slice(0, 0)
            cols = {n: base.column(n) for n in base.column_names}
            cols.update({n: pa.nulls(base.num_rows, type=empty.column(n).type) for n in empty.column_names})
            return pa.table(cols)

        if not good.any():
            return left_only()
        depth = int(np.clip(np.floor(np.log2(np.degrees(1.0) * 60 / max(r_arcsec / 60, 1e-3))) + 1, 6, 18))
        moc = MOC.from_cones(lon=mdf.loc[good, "__xm_ra"].to_numpy() * u.deg,
                             lat=mdf.loc[good, "__xm_dec"].to_numpy() * u.deg,
                             radius=r_deg * u.deg, max_depth=depth, union_strategy="small_cones")
        filters = filter_pushdown(h_only, h_alias, h_info, scope)
        hcat = self._open(h_info, read_cols, lsdb.MOCSearch(moc), filters, margin=True)
        if hcat is None:
            return left_only()
        mcat = lsdb.from_dataframe(mdf[good].reset_index(drop=True), ra_column="__xm_ra", dec_column="__xm_dec",
                                   margin_threshold=None)
        res = mcat.crossmatch(hcat, n_neighbors=XMATCH_NEIGHBORS, radius_arcsec=r_arcsec, suffixes=("", "__h"),
                              suffix_method="overlapping_columns", require_right_margin=True,
                              how="left" if jtype == "left" else "inner").compute(progress_bar=False)
        res = res.reset_index(drop=True)
        ren = {}
        for c in read_cols:
            ren[c + "__h" if c in mdf.columns else c] = hnames[c]
        res = res.rename(columns=ren)
        tbl = pa.Table.from_pandas(res[[*mframe.column_names, *hnames.values()]], preserve_index=False)
        if jtype == "left" and (~good).any():  # rows without coordinates stay, unmatched
            bad = mframe.filter(pa.array(~good.to_numpy()))
            cols = {n: bad.column(n) for n in bad.column_names}
            cols.update({n: pa.nulls(bad.num_rows, type=tbl.schema.field(n).type) for n in hnames.values()})
            tbl = pa.concat_tables([tbl, pa.table(cols).cast(tbl.schema)])
        counts = res["__xm_row"].value_counts() if len(res) else []
        if len(counts) and int(counts.max()) >= XMATCH_NEIGHBORS:
            self.infos.append(("WARNING", f"Some upload rows reached the {XMATCH_NEIGHBORS}-match limit; "
                                          "results may be truncated for them"))
        return tbl

    def _equijoin(self, h_alias, h_info, hcols, mframe, eq, h_only, scope, jtype):
        (hkey, mkey) = eq[0]
        hcol = hkey.split(".", 1)[1]
        vals = pc.unique(pc.drop_null(mframe.column(mkey))).to_pylist()
        if len(vals) > EQUIJOIN_MAX_KEYS:
            raise ADQLError(f"Equality join with more than {EQUIJOIN_MAX_KEYS} distinct keys is not supported")
        read_cols = sorted(set(hcols) | {hcol})
        filters = (filter_pushdown(h_only, h_alias, h_info, scope) or []) + [(hcol, "in", vals)] if vals else None
        if not vals:
            hframe = self._empty_frame(h_alias, h_info, read_cols)
        else:
            cat = self._open(h_info, read_cols, None, filters)
            names = [f"{h_alias}.{c}" for c in read_cols]
            parts = []
            if cat is not None:
                for p in cat.to_delayed():
                    self.check_abort()
                    df = dask.compute(p, scheduler="threads")[0]
                    if len(df):
                        parts.append(_part_table(df, read_cols, names))
            hframe = pa.concat_tables(parts) if parts else self._empty_frame(h_alias, h_info, read_cols)
        lk, rk = zip(*[(m, h) for h, m in eq])
        return mframe.join(hframe, keys=list(lk), right_keys=list(rk),
                           join_type="left outer" if jtype == "left" else "inner", coalesce_keys=False,
                           use_threads=False)

    # ---------------------------------------------------------------- projection
    def _out_name(self, it, i, used):
        if it[2]:
            name = it[2]
        elif it[1][0] == "col":
            name = it[1][2]
        elif it[1][0] == "agg":
            name = it[1][1].lower()
        elif it[1][0] == "func":
            name = it[1][1].lower()
        elif it[1][0] == "distance":
            name = "distance"
        else:
            name = f"col{i + 1}"
        base, k = name, 2
        while name in used:
            name, k = f"{base}_{k}", k + 1
        used.add(name)
        return name

    def _meta_for(self, node, scope):
        if node[0] == "col":
            internal = scope.resolve(node, required=False)
            info = scope.table_of(internal) if internal else None
            if info:
                return dict(info.meta.get(node[2], {}))
        if node[0] == "agg" and node[1] in ("MIN", "MAX", "AVG", "SUM") and node[3] is not None:
            return self._meta_for(node[3], scope)
        if node[0] == "distance":
            return {"unit": "deg", "description": "angular distance"}
        return {}

    def _project(self, q, scope, frame, aliases):
        ev = Evaluator(scope, frame, aliases=aliases)
        cols, fields, used = {}, [], set()
        for i, it in enumerate(q["select"]):
            if it[0] == "star":
                for alias, info, quals in scope.tables:
                    if it[1] is not None and it[1] not in quals:
                        continue
                    for c in info.columns:
                        name = c
                        k = 2
                        while name in used:
                            name, k = f"{c}_{k}", k + 1
                        used.add(name)
                        cols[name] = frame.column(f"{alias}.{c}")
                        fields.append({"name": name, **info.meta.get(c, {})})
                continue
            name = self._out_name(it, i, used)
            cols[name] = materialize(ev.ev(it[1]), frame.num_rows)
            fields.append({"name": name, **self._meta_for(it[1], scope)})
        out = pa.table(cols) if cols else pa.table({})
        return out, self._finish_fields(fields, out)

    def _finish_fields(self, fields, out):
        for f in fields:
            dt, arr = vot_type(out.schema.field(f["name"]).type)
            f["datatype"], f["arraysize"] = dt, arr
        return fields

    def _aggregate(self, q, scope, frame, aliases):
        for it in q["select"]:
            if it[0] == "star":
                raise ADQLError("SELECT * cannot be combined with GROUP BY or aggregates")
        ev = Evaluator(scope, frame, aliases=aliases)
        n = frame.num_rows
        gkeys = []
        gb = []
        for g in q["group_by"]:
            if g[0] == "col" and g[1] is None and g[2] in aliases and scope.resolve(g, False) is None:
                g = aliases[g[2]]
            gb.append(g)
        temp = {}
        for i, g in enumerate(gb):
            temp[f"g{i}"] = materialize(ev.ev(g), n)
            gkeys.append(canon(g, scope))
        aggs = {}
        exprs = [it[1] for it in q["select"] if it[0] == "item"] + [o[0] for o in q["order_by"]]
        if q["having"] is not None:
            exprs.append(q["having"])
        for e in exprs:
            for x in walk(e):
                if x[0] == "agg":
                    key = canon(x, scope)
                    if key not in aggs:
                        if x[3] is not None and has_agg(x[3]):
                            raise ADQLError("Nested aggregates are not supported")
                        aggs[key] = x
        specs = []
        for j, (key, x) in enumerate(aggs.items()):
            name, distinct, arg = x[1], x[2], x[3]
            if name not in AGG_FUNCS:
                raise ADQLError(f"Unsupported aggregate {name}")
            if arg is None:
                temp[f"a{j}"] = pa.array(np.ones(n, np.int8))
            else:
                v = materialize(ev.ev(arg), n)
                if pa.types.is_list(v.type) or pa.types.is_large_list(v.type):
                    raise ADQLError("Aggregates of array columns are not supported")
                temp[f"a{j}"] = v
            if distinct and name != "COUNT":
                raise ADQLError(f"{name}(DISTINCT ...) is not supported")
            fn = "count_distinct" if (distinct and name == "COUNT") else AGG_FUNCS[name]
            specs.append((f"a{j}", fn, key))
        t = pa.table(temp) if temp else pa.table({"_": pa.array(np.zeros(n, np.int8))})
        if gb:
            g = t.group_by([f"g{i}" for i in range(len(gb))], use_threads=False).aggregate(
                [(c, fn) for c, fn, _ in specs])
            subst = {gkeys[i]: g.column(f"g{i}") for i in range(len(gb))}
            for c, fn, key in specs:
                subst[key] = g.column(f"{c}_{fn}")
            m = g.num_rows
        else:
            subst = {}
            for c, fn, key in specs:
                col = t.column(c)
                if fn == "count":
                    v = pc.count(col)
                elif fn == "count_distinct":
                    v = pc.count_distinct(col)
                else:
                    v = getattr(pc, fn)(col)
                subst[key] = pa.array([v.as_py()], type=v.type)
            m = 1
        base = pa.table({"_": pa.array(np.zeros(m, np.int8))})
        gev = Evaluator(scope, base, subst=subst, aliases=aliases)
        if q["having"] is not None:
            keep = mask_of(gev.ev(q["having"]), m)
            subst = {k: (materialize(v, m).filter(keep)) for k, v in subst.items()}
            m = int(pc.sum(keep).as_py() or 0)
            base = pa.table({"_": pa.array(np.zeros(m, np.int8))})
            gev = Evaluator(scope, base, subst=subst, aliases=aliases)
        cols, fields, used = {}, [], set()
        for i, it in enumerate(q["select"]):
            name = self._out_name(it, i, used)
            cols[name] = materialize(gev.ev(it[1]), m)
            fields.append({"name": name, **self._meta_for(it[1], scope)})
        out = pa.table(cols)
        order_keys = None
        if q["order_by"] and not q["distinct"]:
            order_keys = []
            for e, desc in q["order_by"]:
                if e[0] == "lit" and isinstance(e[1], int):
                    if not 1 <= e[1] <= len(out.column_names):
                        raise ADQLError(f"ORDER BY {e[1]} is not a valid column position")
                    order_keys.append((out.column(e[1] - 1), desc))
                elif e[0] == "col" and e[1] is None and e[2] in out.column_names and scope.resolve(e, False) is None:
                    order_keys.append((out.column(e[2]), desc))
                else:
                    order_keys.append((gev.ev(e), desc))
        return out, self._finish_fields(fields, out), order_keys
