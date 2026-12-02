"""
A TAP 1.1 service over HATS catalogs, executed natively with LSDB.

Run with:  gunicorn "hats_tap.irsa_tap:application" -k gthread --workers 4 --threads 8

Environment:
    HATS_TAP_CATALOG_ROOT   directory with <schema>/<table>/ HATS catalogs (required)
    HATS_TAP_MARGIN_ROOT    directory with <schema>/<table>/ margin caches (crossmatch)
    HATS_TAP_JOBS_DIR       where async jobs are kept (default ./jobs)
    HATS_TAP_BASE_URL       public URL of the service, ending in /
    HATS_TAP_MAXREC         default row limit (100000);  HATS_TAP_MAXREC_HARD  hard limit (5000000)
    HATS_TAP_UI_DIR         optional directory served at /ui/
"""

import logging
import os
import time
from xml.sax.saxutils import escape

from flask import Flask, Response, redirect, request, send_file, send_from_directory

from .adql_ir import ADQLError
from .lsdb_engine import Executor, QueryAborted, Registry, upload_table
from .tap_formats import VOTABLE_MIME, error_votable, parse_upload, resolve_format, serialize
from .uws_jobs import FINAL, PHASES, JobStore

log = logging.getLogger("hats_tap")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

CATALOG_ROOT = os.environ.get("HATS_TAP_CATALOG_ROOT", "catalogs")
MARGIN_ROOT = os.environ.get("HATS_TAP_MARGIN_ROOT")
JOBS_DIR = os.environ.get("HATS_TAP_JOBS_DIR", "jobs")
UI_DIR = os.environ.get("HATS_TAP_UI_DIR", "")
DEFAULT_MAXREC = int(os.environ.get("HATS_TAP_MAXREC", "100000"))
HARD_MAXREC = int(os.environ.get("HATS_TAP_MAXREC_HARD", "5000000"))
EXEC_DURATION = int(os.environ.get("HATS_TAP_EXECUTION_DURATION", "3600"))
URL_UPLOADS = os.environ.get("HATS_TAP_URL_UPLOADS", "1") not in ("0", "false", "no")
UPLOAD_MAX_BYTES = int(os.environ.get("HATS_TAP_UPLOAD_MAX_BYTES", str(50 * 1024 * 1024)))

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = UPLOAD_MAX_BYTES + 1024 * 1024
registry = Registry(CATALOG_ROOT, MARGIN_ROOT)

EXAMPLES = [
    ("cone", "Cone search: sources within 1 arcmin",
     "SELECT TOP 100 source_id, ra, dec, external_survey, nyquist_comp FROM spherex.allsky_cat "
     "WHERE 1 = CONTAINS(POINT('ICRS', ra, dec), CIRCLE('ICRS', 314.0, 44.5, 0.0166667))"),
    ("spectra", "Spectral points (array columns) near a position",
     "SELECT TOP 10 source_id, ra, dec, lambda, flux, flux_err FROM spherex.allsky_cat "
     "WHERE 1 = CONTAINS(POINT('ICRS', ra, dec), CIRCLE('ICRS', 314.0, 44.5, 0.01))"),
    ("count", "Count sources per external survey in a region",
     "SELECT external_survey, COUNT(*) AS n FROM spherex.allsky_cat "
     "WHERE 1 = CONTAINS(POINT('ICRS', ra, dec), CIRCLE('ICRS', 314.0, 44.5, 0.5)) GROUP BY external_survey ORDER BY n DESC"),
    ("polygon", "Polygon search",
     "SELECT TOP 100 source_id, ra, dec FROM spherex.allsky_cat WHERE 1 = CONTAINS(POINT('ICRS', ra, dec), "
     "POLYGON('ICRS', 313.9, 44.4, 314.1, 44.4, 314.1, 44.6, 313.9, 44.6))"),
    ("nearest", "Nearest sources to a position, with separations",
     "SELECT TOP 5 source_id, DISTANCE(POINT('ICRS', ra, dec), POINT('ICRS', 314.0, 44.5)) * 3600 AS sep_arcsec "
     "FROM spherex.allsky_cat WHERE DISTANCE(POINT('ICRS', ra, dec), POINT('ICRS', 314.0, 44.5)) < 0.01 "
     "ORDER BY sep_arcsec"),
    ("or", "OR and BETWEEN conditions",
     "SELECT TOP 20 source_id, external_survey, ra, dec FROM spherex.allsky_cat WHERE "
     "(external_survey = 1 OR external_survey = 2) AND dec BETWEEN 44.4 AND 44.6 "
     "AND 1 = CONTAINS(POINT('ICRS', ra, dec), CIRCLE('ICRS', 314.0, 44.5, 0.2))"),
]


def base_url():
    return os.environ.get("HATS_TAP_BASE_URL") or request.host_url


# ----------------------------------------------------------------------------------- params
def params():
    """DALI parameters: names case-insensitive; first value wins."""
    out = {}
    for src in (request.args, request.form):
        for k in src:
            out.setdefault(k.upper(), src.get(k))
    return out


def parse_uploads(p, files):
    """UPLOAD=name,param:field[;name2,param:field2] -> {name: bytes}."""
    spec = p.get("UPLOAD")
    out = {}
    if not spec:
        return out
    for item in spec.split(";"):
        if not item.strip():
            continue
        if "," not in item:
            raise ADQLError(f"Bad UPLOAD value '{item}'; expected name,param:field")
        name, uri = (x.strip() for x in item.split(",", 1))
        if not name.replace("_", "").isalnum():
            raise ADQLError(f"Bad upload table name '{name}'")
        if uri.startswith(("http://", "https://")):
            data = fetch_upload(uri)
        elif uri.startswith("param:"):
            fld = uri[len("param:"):]
            f = files.get(fld)
            if f is None:
                raise ADQLError(f"UPLOAD refers to missing form field '{fld}'")
            data = f.read()
        else:
            raise ADQLError("UPLOAD location must be param:<field> or an http(s) URL")
        if len(data) > UPLOAD_MAX_BYTES:
            raise ADQLError(f"Upload {name} is larger than {UPLOAD_MAX_BYTES} bytes")
        out[name.lower()] = data
    return out


def fetch_upload(url):
    """TAPRegExt upload-http: fetch the table from a URL, bounded in size and time."""
    import urllib.request

    if not URL_UPLOADS:
        raise ADQLError("URL uploads are disabled on this service; upload inline (name,param:field)")
    try:
        with urllib.request.urlopen(url, timeout=30) as resp:  # noqa: S310 (scheme checked by caller)
            data = resp.read(UPLOAD_MAX_BYTES + 1)
    except Exception as e:  # noqa: BLE001
        raise ADQLError(f"Could not fetch upload {url}: {e}") from None
    if len(data) > UPLOAD_MAX_BYTES:
        raise ADQLError(f"Upload {url} is larger than {UPLOAD_MAX_BYTES} bytes")
    return data


def validate(p):
    req = p.get("REQUEST")
    if req is not None and req != "doQuery":
        raise ADQLError(f"REQUEST must be doQuery, got {req}")
    lang = (p.get("LANG") or "ADQL").upper()
    if lang not in ("ADQL", "ADQL-2.0", "ADQL-2.1"):
        raise ADQLError(f"Unsupported LANG {p.get('LANG')}")
    if not (p.get("QUERY") or "").strip():
        raise ADQLError("Missing QUERY parameter")
    fmt = resolve_format(p.get("RESPONSEFORMAT") or p.get("FORMAT"))
    maxrec = p.get("MAXREC")
    if maxrec not in (None, ""):
        try:
            maxrec = int(maxrec)
        except ValueError:
            raise ADQLError(f"MAXREC must be an integer, got {maxrec}") from None
        if maxrec < 0:
            raise ADQLError("MAXREC must be >= 0")
    else:
        maxrec = None
    return fmt, maxrec


def execute(p, upload_bytes, abort_check=None):
    """Run one TAP query; returns (bytes, mime, ext)."""
    (fmt_key, mime, ext), maxrec = validate(p)
    uploads = {name: upload_table(name, parse_upload(data)) for name, data in upload_bytes.items()}
    t0 = time.time()
    result = Executor(registry, uploads, abort_check).run(p["QUERY"], maxrec=maxrec, default_maxrec=DEFAULT_MAXREC,
                                                          hard_maxrec=HARD_MAXREC)
    data = serialize(result, fmt_key, query=p["QUERY"])
    log.info("query ok: %d rows in %.2fs (%s) %s", result.table.num_rows, time.time() - t0, fmt_key,
             " ".join(p["QUERY"].split())[:200])
    return data, mime, ext


jobs = JobStore(JOBS_DIR, execute, execution_duration=EXEC_DURATION)


def err(message, status=400, query=None):
    return Response(error_votable(message, query), status=status, mimetype=VOTABLE_MIME)


# ----------------------------------------------------------------------------------- CORS
@app.after_request
def cors(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Methods"] = "GET, POST, DELETE, OPTIONS"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization, X-Requested-With"
    resp.headers["Access-Control-Expose-Headers"] = "Location, Content-Disposition"
    return resp


@app.route("/", methods=["OPTIONS"])
@app.route("/<path:_any>", methods=["OPTIONS"])
def options(_any=None):
    return Response(status=204)


# ----------------------------------------------------------------------------------- sync
@app.route("/sync", methods=["GET", "POST"])
def sync():
    p = params()
    try:
        ups = parse_uploads(p, request.files)
        data, mime, _ = execute(p, ups)
        return Response(data, mimetype=mime)
    except ADQLError as e:
        log.info("query error: %s | %s", e, " ".join((p.get("QUERY") or "").split())[:400])
        return err(str(e), 400, p.get("QUERY"))
    except Exception as e:  # noqa: BLE001
        log.exception("query failed")
        return err(f"Internal error: {type(e).__name__}: {e}", 500, p.get("QUERY"))


# ----------------------------------------------------------------------------------- async
def job_or_404(jid):
    try:
        return jobs.get(jid)
    except KeyError:
        return None


def xml(text, status=200):
    return Response(text, status=status, mimetype="text/xml")


@app.route("/async", methods=["GET", "POST"])
def async_list():
    if request.method == "GET":
        phases = [x.upper() for x in request.args.getlist("PHASE") + request.args.getlist("phase")] or None
        return xml(jobs.jobs_xml(jobs.list(), base_url(), phases))
    p = params()
    # Bad parameters do not reject the job: they make it fail with ERROR when it runs (UWS/TAP).
    upload_error = None
    try:
        ups = parse_uploads(p, request.files)
    except ADQLError as e:
        ups, upload_error = {}, str(e)
    phase = (p.pop("PHASE", "") or "").upper()
    p.pop("UPLOAD", None)
    job = jobs.create({k: v for k, v in p.items()}, ups)
    if upload_error:
        jobs.set_value(job["jobId"], "errorSummary", {"type": "fatal", "message": upload_error})
        jobs.set_value(job["jobId"], "phase", "ERROR")
    if phase == "RUN":
        jobs.run(job["jobId"])
    return redirect(f"{base_url()}async/{job['jobId']}", code=303)


@app.route("/async/<jid>", methods=["GET", "POST", "DELETE"])
def async_job(jid):
    job = job_or_404(jid)
    if job is None:
        return Response("No such job", status=404, mimetype="text/plain")
    if request.method == "DELETE" or (request.method == "POST" and (params().get("ACTION") or "").upper() == "DELETE"):
        jobs.delete(jid)
        return redirect(f"{base_url()}async", code=303)
    if request.method == "POST":
        p = params()
        phase = (p.pop("PHASE", "") or "").upper()
        if p:
            try:
                jobs.update_params(jid, p)
            except ValueError as e:
                return Response(str(e), status=400, mimetype="text/plain")
        if phase == "RUN":
            jobs.run(jid)
        elif phase == "ABORT":
            jobs.abort(jid)
        return redirect(f"{base_url()}async/{jid}", code=303)
    # UWS 1.1 blocking GET
    wait = request.args.get("WAIT") or request.args.get("wait")
    if wait is not None:
        try:
            wait = int(wait)
        except ValueError:
            wait = 0
        wait = 60 if wait < 0 else min(wait, 60)
        start_phase = (request.args.get("PHASE") or request.args.get("phase") or job["phase"]).upper()
        t_end = time.time() + wait
        while job["phase"] == start_phase and job["phase"] not in FINAL and time.time() < t_end:
            time.sleep(0.25)
            job = jobs.get(jid)
    return xml(jobs.job_xml(job, base_url()))


@app.route("/async/<jid>/phase", methods=["GET", "POST"])
def async_phase(jid):
    job = job_or_404(jid)
    if job is None:
        return Response("No such job", status=404, mimetype="text/plain")
    if request.method == "GET":
        return Response(job["phase"], mimetype="text/plain")
    phase = (params().get("PHASE") or "").upper()
    if phase == "RUN":
        jobs.run(jid)
    elif phase == "ABORT":
        jobs.abort(jid)
    else:
        return Response(f"PHASE must be RUN or ABORT, got {phase}", status=400, mimetype="text/plain")
    return redirect(f"{base_url()}async/{jid}", code=303)


@app.route("/async/<jid>/parameters", methods=["GET", "POST"])
def async_parameters(jid):
    job = job_or_404(jid)
    if job is None:
        return Response("No such job", status=404, mimetype="text/plain")
    if request.method == "POST":
        try:
            jobs.update_params(jid, params())
        except ValueError as e:
            return Response(str(e), status=400, mimetype="text/plain")
        return redirect(f"{base_url()}async/{jid}", code=303)
    return xml(jobs.parameters_xml(job))


@app.route("/async/<jid>/results")
def async_results(jid):
    job = job_or_404(jid)
    if job is None:
        return Response("No such job", status=404, mimetype="text/plain")
    return xml(jobs.results_xml(job, base_url()))


@app.route("/async/<jid>/results/result")
def async_result(jid):
    job = job_or_404(jid)
    if job is None or not job["results"]:
        return Response("No result", status=404, mimetype="text/plain")
    path, mime = jobs.result_path(jid)
    return send_file(path, mimetype=mime)


@app.route("/async/<jid>/error")
def async_error(jid):
    job = job_or_404(jid)
    if job is None:
        return Response("No such job", status=404, mimetype="text/plain")
    if not job.get("errorSummary"):
        return Response("No error", status=404, mimetype="text/plain")
    return Response(error_votable(job["errorSummary"]["message"], job["parameters"].get("QUERY")),
                    mimetype=VOTABLE_MIME)


@app.route("/async/<jid>/<item>", methods=["GET", "POST"])
def async_item(jid, item):
    job = job_or_404(jid)
    if job is None or item not in ("quote", "executionduration", "destruction", "owner", "runid"):
        return Response("Not found", status=404, mimetype="text/plain")
    key = {"quote": "quote", "executionduration": "executionDuration", "destruction": "destruction",
           "owner": "ownerId", "runid": "runId"}[item]
    if request.method == "POST" and item in ("executionduration", "destruction"):
        value = params().get(item.upper())
        if item == "executionduration":
            try:
                value = min(int(value), EXEC_DURATION)
            except (TypeError, ValueError):
                return Response("EXECUTIONDURATION must be an integer", status=400, mimetype="text/plain")
        jobs.set_value(jid, key, value)
        return redirect(f"{base_url()}async/{jid}", code=303)
    v = job.get(key)
    return Response("" if v is None else str(v), mimetype="text/plain")


# ----------------------------------------------------------------------------------- VOSI
def tableset_xml(only=None):
    cols_tbl = registry.tables["tap_schema.columns"].table.to_pylist()
    tbl_rows = registry.tables["tap_schema.tables"].table.to_pylist()
    sch_rows = registry.tables["tap_schema.schemas"].table.to_pylist()
    key_rows = registry.tables["tap_schema.keys"].table.to_pylist()
    keycol_rows = registry.tables["tap_schema.key_columns"].table.to_pylist()

    def table_xml(t, indent="    "):
        out = [f"{indent}<table>\n{indent}  <name>{escape(t['table_name'])}</name>\n"]
        if t.get("description"):
            out.append(f"{indent}  <description>{escape(t['description'])}</description>\n")
        for c in sorted((c for c in cols_tbl if c["table_name"] == t["table_name"]), key=lambda c: c["column_index"]):
            out.append(f"{indent}  <column>\n{indent}    <name>{escape(c['column_name'])}</name>\n")
            for k in ("description", "unit", "ucd"):
                if c.get(k):
                    out.append(f"{indent}    <{k}>{escape(c[k])}</{k}>\n")
            arr = f' arraysize="{c["arraysize"]}"' if c.get("arraysize") else ""
            out.append(f'{indent}    <dataType xsi:type="vs:VOTableType"{arr}>{c["datatype"]}</dataType>\n')
            if c.get("indexed"):
                out.append(f"{indent}    <flag>indexed</flag>\n")
            if c.get("principal"):
                out.append(f"{indent}    <flag>primary</flag>\n")
            out.append(f"{indent}  </column>\n")
        for k in (k for k in key_rows if k["from_table"] == t["table_name"]):
            out.append(f"{indent}  <foreignKey>\n{indent}    <targetTable>{escape(k['target_table'])}</targetTable>\n")
            for kc in (kc for kc in keycol_rows if kc["key_id"] == k["key_id"]):
                out.append(f"{indent}    <fkColumn><fromColumn>{escape(kc['from_column'])}</fromColumn>"
                           f"<targetColumn>{escape(kc['target_column'])}</targetColumn></fkColumn>\n")
            if k.get("description"):
                out.append(f"{indent}    <description>{escape(k['description'])}</description>\n")
            out.append(f"{indent}  </foreignKey>\n")
        out.append(f"{indent}</table>\n")
        return "".join(out)

    head = ('<?xml version="1.0" encoding="UTF-8"?>\n')
    ns = ('xmlns:vosi="http://www.ivoa.net/xml/VOSITables/v1.0" xmlns:vs="http://www.ivoa.net/xml/VODataService/v1.1" '
          'xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"')
    if only:
        t = next((t for t in tbl_rows if t["table_name"] == only), None)
        if t is None:
            return None
        return head + table_xml(t, "").replace("<table>", f"<vs:table {ns}>", 1).replace("</table>\n", "</vs:table>\n")
    out = [head, f"<vosi:tableset {ns}>\n"]
    for s in sch_rows:
        out.append(f"  <schema>\n    <name>{escape(s['schema_name'])}</name>\n")
        if s.get("description"):
            out.append(f"    <description>{escape(s['description'])}</description>\n")
        for t in tbl_rows:
            if t["schema_name"] == s["schema_name"]:
                out.append(table_xml(t))
        out.append("  </schema>\n")
    out.append("</vosi:tableset>\n")
    return "".join(out)


@app.route("/tables")
def tables():
    return xml(tableset_xml())


@app.route("/tables/<path:name>")
def table_detail(name):
    x = tableset_xml(only=name.lower())
    if x is None:
        return Response(f"Unknown table {name}", status=404, mimetype="text/plain")
    return xml(x)


@app.route("/availability")
def availability():
    return xml('<?xml version="1.0" encoding="UTF-8"?>\n'
               '<vosi:availability xmlns:vosi="http://www.ivoa.net/xml/VOSIAvailability/v1.0">\n'
               "  <vosi:available>true</vosi:available>\n  <vosi:note>service is accepting queries</vosi:note>\n"
               "</vosi:availability>\n")


@app.route("/capabilities")
def capabilities():
    b = escape(base_url())
    fmts = [("application/x-votable+xml", "votable", "ivo://ivoa.net/std/TAPRegExt#output-votable-td"),
            ("application/x-votable+xml;serialization=BINARY2", "votable/b2",
             "ivo://ivoa.net/std/TAPRegExt#output-votable-binary2"),
            ("text/csv", "csv", None), ("text/tab-separated-values", "tsv", None), ("application/fits", "fits", None),
            ("application/vnd.apache.parquet", "parquet", None)]
    fmt_xml = "".join(
        f'    <outputFormat{f" ivo-id={chr(34)}{i}{chr(34)}" if i else ""}>\n      <mime>{escape(m)}</mime>\n'
        f"      <alias>{a}</alias>\n    </outputFormat>\n" for m, a, i in fmts)
    geo = "".join(f"        <feature><form>{f}</form></feature>\n"
                  for f in ("POINT", "CIRCLE", "POLYGON", "BOX", "CONTAINS", "INTERSECTS", "DISTANCE", "COORD1", "COORD2"))
    return xml(f'''<?xml version="1.0" encoding="UTF-8"?>
<vosi:capabilities xmlns:vosi="http://www.ivoa.net/xml/VOSICapabilities/v1.0"
    xmlns:vs="http://www.ivoa.net/xml/VODataService/v1.1" xmlns:tr="http://www.ivoa.net/xml/TAPRegExt/v1.0"
    xmlns:vr="http://www.ivoa.net/xml/VOResource/v1.0" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">
  <capability standardID="ivo://ivoa.net/std/TAP" xsi:type="tr:TableAccess">
    <interface role="std" xsi:type="vs:ParamHTTP" version="1.1">
      <accessURL use="base">{b.rstrip("/")}</accessURL>
    </interface>
    <dataModel ivo-id="ivo://ivoa.net/std/TAPRegExt">TAPRegExt</dataModel>
    <language>
      <name>ADQL</name>
      <version ivo-id="ivo://ivoa.net/std/ADQL#v2.0">2.0</version>
      <version ivo-id="ivo://ivoa.net/std/ADQL#v2.1">2.1</version>
      <description>ADQL executed natively with LSDB over HATS catalogs</description>
      <languageFeatures type="ivo://ivoa.net/std/TAPRegExt#features-adqlgeo">
{geo}      </languageFeatures>
      <languageFeatures type="ivo://ivoa.net/std/TAPRegExt#features-adql-string">
        <feature><form>ILIKE</form></feature>
      </languageFeatures>
      <languageFeatures type="ivo://ivoa.net/std/TAPRegExt#features-adql-offset">
        <feature><form>OFFSET</form></feature>
      </languageFeatures>
    </language>
{fmt_xml}    <uploadMethod ivo-id="ivo://ivoa.net/std/TAPRegExt#upload-inline"/>
{'    <uploadMethod ivo-id="ivo://ivoa.net/std/TAPRegExt#upload-http"/>' + chr(10) if URL_UPLOADS else ""}
    <retentionPeriod><default>604800</default><hard>604800</hard></retentionPeriod>
    <executionDuration><default>{EXEC_DURATION}</default><hard>{EXEC_DURATION}</hard></executionDuration>
    <outputLimit><default unit="row">{DEFAULT_MAXREC}</default><hard unit="row">{HARD_MAXREC}</hard></outputLimit>
    <uploadLimit><hard unit="byte">{UPLOAD_MAX_BYTES}</hard></uploadLimit>
  </capability>
  <capability standardID="ivo://ivoa.net/std/VOSI#capabilities">
    <interface xsi:type="vs:ParamHTTP"><accessURL use="full">{b}capabilities</accessURL></interface>
  </capability>
  <capability standardID="ivo://ivoa.net/std/VOSI#availability">
    <interface xsi:type="vs:ParamHTTP"><accessURL use="full">{b}availability</accessURL></interface>
  </capability>
  <capability standardID="ivo://ivoa.net/std/VOSI#tables-1.1">
    <interface xsi:type="vs:ParamHTTP" version="1.1"><accessURL use="base">{b}tables</accessURL></interface>
  </capability>
  <capability standardID="ivo://ivoa.net/std/DALI#examples">
    <interface xsi:type="vr:WebBrowser"><accessURL use="full">{b}examples</accessURL></interface>
  </capability>
</vosi:capabilities>
''')


@app.route("/examples")
def examples():
    items = "".join(
        f'  <div id="{i}" resource="#{i}" typeof="example">\n    <h2 property="name">{escape(t)}</h2>\n'
        f'    <pre property="query" class="dachs-ex-tapquery">{escape(q)}</pre>\n  </div>\n' for i, t, q in EXAMPLES)
    html = ('<?xml version="1.0" encoding="UTF-8"?>\n<!DOCTYPE html>\n'
            '<html xmlns="http://www.w3.org/1999/xhtml" vocab="http://www.ivoa.net/rdf/examples#">\n'
            "<head><title>Example queries</title></head>\n<body>\n<h1>Example ADQL queries</h1>\n"
            f"{items}</body>\n</html>\n")
    return Response(html, mimetype="application/xhtml+xml")


@app.route("/")
def index():
    rows = "".join(f"<li><b>{escape(t)}</b><pre>{escape(q)}</pre></li>" for _, t, q in EXAMPLES)
    tables_ = "".join(f"<li>{escape(n)} — {escape(t.description)}</li>"
                      for n, t in sorted(registry.tables.items()) if t.kind == "hats")
    return Response(f"""<!DOCTYPE html><html><head><title>HATS TAP (LSDB)</title></head><body>
<h1>HATS TAP service (ADQL executed natively with LSDB)</h1>
<p>TAP base URL: <code>{escape(base_url())}</code> &middot; <a href="ui/">search page</a> &middot;
<a href="tables">tables</a> &middot; <a href="capabilities">capabilities</a> &middot; <a href="examples">examples</a></p>
<h2>Tables</h2><ul>{tables_}</ul><h2>Examples</h2><ul>{rows}</ul></body></html>""", mimetype="text/html")


@app.route("/ui")
@app.route("/ui/")
@app.route("/ui/<path:name>")
def ui(name="index.html"):
    if not UI_DIR:
        return Response("UI not configured (set HATS_TAP_UI_DIR)", status=404, mimetype="text/plain")
    if request.path == "/ui":
        return redirect("ui/", code=308)
    return send_from_directory(UI_DIR, name)


application = app
__all__ = ["app", "application", "QueryAborted", "PHASES"]
