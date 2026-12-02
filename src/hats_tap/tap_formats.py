"""Result serialisation (VOTable TABLEDATA/BINARY2, CSV, TSV, FITS, Parquet) and upload parsing."""

import datetime
import io

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from astropy.io.votable.tree import Field, Info, Resource, TableElement, VOTableFile

from .adql_ir import ADQLError

VOTABLE_MIME = "application/x-votable+xml"

# RESPONSEFORMAT value (lower-case) -> (writer key, MIME type, file extension)
FORMATS = {
    "votable": ("votable", VOTABLE_MIME, "vot"),
    "votable/td": ("votable", VOTABLE_MIME, "vot"),
    "application/x-votable+xml": ("votable", VOTABLE_MIME, "vot"),
    "text/xml": ("votable", "text/xml", "vot"),
    "application/x-votable+xml;serialization=tabledata": ("votable", VOTABLE_MIME, "vot"),
    "votable/b2": ("binary2", VOTABLE_MIME + ";serialization=BINARY2", "vot"),
    "votable/binary2": ("binary2", VOTABLE_MIME + ";serialization=BINARY2", "vot"),
    "application/x-votable+xml;serialization=binary2": ("binary2", VOTABLE_MIME + ";serialization=BINARY2", "vot"),
    "csv": ("csv", "text/csv", "csv"),
    "text/csv": ("csv", "text/csv", "csv"),
    "text/csv;header=present": ("csv", "text/csv", "csv"),
    "tsv": ("tsv", "text/tab-separated-values", "tsv"),
    "text/tab-separated-values": ("tsv", "text/tab-separated-values", "tsv"),
    "fits": ("fits", "application/fits", "fits"),
    "application/fits": ("fits", "application/fits", "fits"),
    "parquet": ("parquet", "application/vnd.apache.parquet", "parquet"),
    "application/vnd.apache.parquet": ("parquet", "application/vnd.apache.parquet", "parquet"),
}


def resolve_format(value):
    key = (value or "votable").strip().lower().replace(" ", "")
    if key not in FORMATS:
        raise ADQLError(f"Unsupported RESPONSEFORMAT {value}; supported: votable, votable/b2, csv, tsv, fits, parquet")
    return FORMATS[key]


def _is_list(t):
    return pa.types.is_list(t) or pa.types.is_large_list(t)


def _numpy_column(col: pa.ChunkedArray, binary2: bool):
    """Column data for astropy: masked numpy array, or object array of masked arrays for lists."""
    col = col.combine_chunks() if isinstance(col, pa.ChunkedArray) else col
    n = len(col)
    if _is_list(col.type):
        offs = col.offsets.to_numpy()
        vals = col.values
        vmask = vals.is_null().to_numpy(zero_copy_only=False) if vals.null_count else np.zeros(len(vals), bool)
        v = vals.fill_null(0) if vals.null_count else vals
        vnp = v.to_numpy(zero_copy_only=False)
        out = np.empty(n, dtype=object)
        valid = col.is_valid().to_numpy(zero_copy_only=False)
        for i in range(n):
            if valid[i]:
                a, b = offs[i], offs[i + 1]
                out[i] = np.ma.MaskedArray(vnp[a:b], mask=vmask[a:b])
            else:
                out[i] = np.ma.MaskedArray(vnp[0:0], mask=np.zeros(0, bool))
        return out, np.zeros(n, bool)
    mask = col.is_null().to_numpy(zero_copy_only=False) if col.null_count else np.zeros(n, bool)
    if pa.types.is_string(col.type) or pa.types.is_large_string(col.type):
        data = np.array([x if x is not None else "" for x in col.to_pylist()], dtype=object)
        return data, mask
    if pa.types.is_timestamp(col.type) or pa.types.is_date(col.type):
        return np.array([str(x) if x is not None else "" for x in col.to_pylist()], dtype=object), mask
    if col.null_count:
        if pa.types.is_boolean(col.type):
            filled = col.fill_null(False)
        else:
            filled = col.fill_null(0)
        return filled.to_numpy(zero_copy_only=False), mask
    return col.to_numpy(zero_copy_only=False), mask


def votable_bytes(table: pa.Table, fields, infos, binary2=False, overflow=False, query=None):
    vf = VOTableFile(version="1.4")
    res = Resource(type="results")
    vf.resources.append(res)
    res.infos.append(Info(name="QUERY_STATUS", value="OK"))
    if query:
        res.infos.append(Info(name="QUERY", value=query))
    res.infos.append(Info(name="TIMESTAMP", value=datetime.datetime.now(datetime.UTC).isoformat()))
    for name, value in infos or []:
        res.infos.append(Info(name=name, value=value))
    t = TableElement(vf, name="result")
    res.tables.append(t)
    for f in fields:
        typ = table.schema.field(f["name"]).type
        kwargs = {"name": f["name"], "datatype": f["datatype"], "ID": None}
        if f.get("arraysize"):
            kwargs["arraysize"] = f["arraysize"]
        if f.get("unit"):
            kwargs["unit"] = f["unit"]
        if f.get("ucd"):
            kwargs["ucd"] = f["ucd"]
        if f.get("xtype"):
            kwargs["xtype"] = f["xtype"]
        fld = Field(vf, **kwargs)
        if f.get("description"):
            fld.description = f["description"]
        if f["datatype"] in ("short", "int", "long", "unsignedByte") and not _is_list(typ) and \
                table.column(f["name"]).null_count:
            fld.values.null = {"unsignedByte": 255, "short": -32768, "int": -2147483648}.get(
                f["datatype"], -9223372036854775808)
        t.fields.append(fld)
    t.create_arrays(table.num_rows)
    for f in fields:
        data, mask = _numpy_column(table.column(f["name"]), binary2)
        t.array[f["name"]] = data
        if mask.any():
            t.array.mask[f["name"]] = mask
    buf = io.BytesIO()
    vf.to_xml(buf, tabledata_format="binary2" if binary2 else "tabledata")
    out = buf.getvalue()
    if overflow:  # TAP: OVERFLOW status goes after the table
        i = out.rfind(b"</RESOURCE>")
        out = out[:i] + b'<INFO name="QUERY_STATUS" value="OVERFLOW"/>\n' + out[i:]
    return out


def error_votable(message, query=None):
    vf = VOTableFile(version="1.4")
    res = Resource(type="results")
    vf.resources.append(res)
    info = Info(name="QUERY_STATUS", value="ERROR")
    info.content = message
    res.infos.append(info)
    if query:
        res.infos.append(Info(name="QUERY", value=query))
    buf = io.BytesIO()
    vf.to_xml(buf)
    return buf.getvalue()


def _text_column(col):
    col = col.combine_chunks() if isinstance(col, pa.ChunkedArray) else col
    if _is_list(col.type):
        out = []
        for v in col.to_pylist():
            out.append("" if v is None else " ".join("" if x is None else repr(x) if isinstance(x, float) else str(x)
                                                    for x in v))
        return out
    if pa.types.is_floating(col.type):
        return ["" if x is None else repr(x) for x in col.to_pylist()]
    return ["" if x is None else str(x) for x in col.to_pylist()]


def delimited_bytes(table: pa.Table, sep: str):
    cols = [_text_column(table.column(n)) for n in table.column_names]

    def q(s):
        if sep == "\t":
            return s.replace("\t", " ").replace("\n", " ")
        if any(ch in s for ch in (",", '"', "\n")):
            return '"' + s.replace('"', '""') + '"'
        return s

    lines = [sep.join(q(n) for n in table.column_names)]
    for row in zip(*cols, strict=True) if cols else []:
        lines.append(sep.join(q(v) for v in row))
    return ("\n".join(lines) + "\n").encode()


def fits_bytes(table: pa.Table, fields):
    from astropy.io import fits

    cols = []
    for f in fields:
        col = table.column(f["name"]).combine_chunks()
        unit = f.get("unit") or None
        if _is_list(col.type):
            code = {"float": "E", "double": "D", "long": "K", "int": "J", "short": "I",
                    "unsignedByte": "B", "boolean": "L"}[f["datatype"]]
            arr = np.empty(len(col), dtype=object)
            for i, v in enumerate(col.to_pylist()):
                arr[i] = np.array([x for x in (v or []) if x is not None])
            cols.append(fits.Column(name=f["name"], format=f"P{code}()", array=arr, unit=unit))
        elif pa.types.is_string(col.type):
            vals = [x or "" for x in col.to_pylist()]
            width = max([len(v) for v in vals] + [1])
            cols.append(fits.Column(name=f["name"], format=f"{width}A", array=np.array(vals), unit=unit))
        else:
            data, mask = _numpy_column(col, False)
            if data.dtype == np.uint64:
                data = data.astype(np.int64)
            if mask.any() and data.dtype.kind == "f":
                data = np.where(mask, np.nan, data)
            cols.append(fits.Column(name=f["name"], array=data, unit=unit,
                                    format={"f8": "D", "f4": "E", "i8": "K", "i4": "J", "i2": "I", "u1": "B",
                                            "b1": "L", "i1": "I", "u2": "J", "u4": "K"}[data.dtype.str[1:]]))
    hdu = fits.BinTableHDU.from_columns(cols, name="RESULT")
    buf = io.BytesIO()
    fits.HDUList([fits.PrimaryHDU(), hdu]).writeto(buf)
    return buf.getvalue()


def parquet_bytes(table: pa.Table, fields):
    md = {}
    new = []
    for f in fields:
        meta = {k: str(f[k]) for k in ("unit", "ucd", "description") if f.get(k)}
        new.append(table.schema.field(f["name"]).with_metadata(meta or None))
    t = pa.Table.from_arrays(table.columns, schema=pa.schema(new, metadata=md))
    buf = io.BytesIO()
    pq.write_table(t, buf)
    return buf.getvalue()


def serialize(result, fmt_key, query=None):
    if fmt_key in ("votable", "binary2"):
        return votable_bytes(result.table, result.fields, result.infos, binary2=fmt_key == "binary2",
                             overflow=result.overflow, query=query)
    if fmt_key == "csv":
        return delimited_bytes(result.table, ",")
    if fmt_key == "tsv":
        return delimited_bytes(result.table, "\t")
    if fmt_key == "fits":
        return fits_bytes(result.table, result.fields)
    if fmt_key == "parquet":
        return parquet_bytes(result.table, result.fields)
    raise ADQLError(f"Unknown format {fmt_key}")


# ---------------------------------------------------------------------------------------
# Uploads
# ---------------------------------------------------------------------------------------
def parse_upload(data: bytes) -> pa.Table:
    """Parse an uploaded VOTable (or CSV) into an arrow table."""
    from astropy.io.votable import parse_single_table
    from astropy.table import Table

    head = data[:512].lstrip()
    fmeta = {}
    try:
        if head.startswith(b"<"):
            vt = parse_single_table(io.BytesIO(data), verify="ignore")
            for f in vt.fields:
                fmeta[f.name.lower()] = {k: v for k, v in (("xtype", f.xtype), ("unit", str(f.unit) if f.unit else None),
                                                           ("ucd", f.ucd)) if v}
            at = vt.to_table()
        else:
            at = Table.read(io.BytesIO(data), format="ascii.csv")
    except Exception as e:  # noqa: BLE001
        raise ADQLError(f"Could not read the uploaded table: {e}") from None
    cols = {}
    for name in at.colnames:
        c = at[name]
        mask = np.ma.getmaskarray(c) if hasattr(c, "mask") else np.zeros(len(c), bool)
        if c.ndim > 1:  # fixed-size arrays
            vals = [None if mask[i].all() else np.asarray(c[i]).ravel().tolist() for i in range(len(c))]
            cols[name.lower()] = pa.array(vals)
            continue
        if c.dtype.kind == "O":  # variable-length strings or arrays
            vals = []
            for i, v in enumerate(c):
                if (mask.ndim == 1 and mask[i]) or v is None or v is np.ma.masked:
                    vals.append(None)
                elif isinstance(v, (str, bytes)):
                    vals.append(v.decode() if isinstance(v, bytes) else v)
                else:
                    vals.append(np.ma.filled(np.ma.asarray(v), 0).tolist())
            try:
                cols[name.lower()] = pa.array(vals)
            except (pa.ArrowInvalid, pa.ArrowTypeError):
                raise ADQLError(f"Upload column {name}: mixed value types are not supported") from None
            continue
        data_ = np.asarray(c)
        if data_.dtype.kind in "SU":
            arr = pa.array(data_.astype(str), mask=mask)
        else:
            arr = pa.array(data_, mask=mask if mask.any() else None)
        cols[name.lower()] = arr
    tbl = pa.table(cols)
    return pa.table(tbl.columns, schema=pa.schema(
        [f.with_metadata(fmeta.get(f.name) or None) for f in tbl.schema]))

