"""
System tests for the native-LSDB TAP service.

Every expected answer is computed independently from the HATS parquet files with numpy/astropy
(never through lsdb or the service code), then compared with what the running service returns.

    TAP_URL=http://localhost:43214/ pytest -v tests/
"""

import io
import os
import time

import numpy as np
import pyarrow.parquet as pq
import pytest
import pyvo
import requests
from astropy.coordinates import SkyCoord
from astropy.io import fits
from astropy.io.votable import parse_single_table
from astropy.table import Table

HERE = os.path.dirname(os.path.abspath(__file__))
TAP_URL = os.environ.get("TAP_URL", "http://localhost:43214/")
DATASET = os.path.join(HERE, "..", "catalogs", "spherex", "allsky_cat", "dataset")
CAT = "spherex.allsky_cat"
RA0, DEC0 = 314.0, 44.5


# ----------------------------------------------------------------------------- fixtures
@pytest.fixture(scope="session")
def truth():
    t = pq.read_table(DATASET, columns=["source_id", "ra", "dec", "external_survey", "nyquist_comp"])
    return t.to_pandas()


@pytest.fixture(scope="session")
def svc():
    return pyvo.dal.TAPService(TAP_URL)


def sync(query, **params):
    """Raw sync request; returns (status, astropy Table or None, raw bytes)."""
    r = requests.post(TAP_URL + "sync", data={"REQUEST": "doQuery", "LANG": "ADQL", "QUERY": query, **params},
                      timeout=600)
    return r


def votable(r):
    return parse_single_table(io.BytesIO(r.content)).to_table()


def query_status(content):
    vt = __import__("astropy.io.votable", fromlist=["parse"]).parse(io.BytesIO(content))
    infos = [i for i in vt.resources[0].infos if i.name == "QUERY_STATUS"]
    return [i.value for i in infos]


def sep_deg(ra, dec, ra0, dec0):
    return SkyCoord(ra, dec, unit="deg").separation(SkyCoord(ra0, dec0, unit="deg")).deg


def cone_mask(df, ra0, dec0, r):
    return sep_deg(df.ra.to_numpy(), df.dec.to_numpy(), ra0, dec0) <= r


def inside_convex_polygon(ra, dec, verts):
    """Great-circle edge test, independent of the server's gnomonic method."""
    def vec(a, d):
        a, d = np.radians(a), np.radians(d)
        return np.stack([np.cos(d) * np.cos(a), np.cos(d) * np.sin(a), np.sin(d)], axis=-1)
    p = vec(np.asarray(ra), np.asarray(dec))
    v = vec(np.array([x for x, _ in verts]), np.array([y for _, y in verts]))
    signs = []
    for i in range(len(v)):
        n = np.cross(v[i], v[(i + 1) % len(v)])
        signs.append(p @ n)
    s = np.stack(signs)
    return np.all(s >= 0, axis=0) | np.all(s <= 0, axis=0)


# ----------------------------------------------------------------------------- VOSI / service
def test_endpoints_ok():
    for path in ("", "availability", "capabilities", "tables", "tables/spherex.allsky_cat", "examples", "ui/"):
        r = requests.get(TAP_URL + path, timeout=30)
        assert r.status_code == 200, path


def test_cors():
    r = requests.get(TAP_URL + "availability", headers={"Origin": "https://irsa.ipac.caltech.edu"}, timeout=30)
    assert r.headers["Access-Control-Allow-Origin"] == "*"
    r = requests.options(TAP_URL + "sync", headers={"Origin": "https://x", "Access-Control-Request-Method": "POST"},
                         timeout=30)
    assert r.status_code in (200, 204) and "POST" in r.headers["Access-Control-Allow-Methods"]


def test_tables_metadata(svc):
    names = [t.name for t in svc.tables]
    assert CAT in names and "tap_schema.columns" in names
    cols = {c.name: c for c in svc.tables[CAT].columns}
    assert cols["ra"].unit == "deg" and cols["flux"].datatype.arraysize == "*"


def test_unknown_table_404_and_no_traversal():
    assert requests.get(TAP_URL + "tables/nope.nope", timeout=30).status_code == 404
    assert requests.get(TAP_URL + "tables/..%2F..%2Fetc%2Fpasswd", timeout=30).status_code == 404
    # werkzeug decodes %2F; whatever route matches must not serve anything
    assert requests.get(TAP_URL + "async/..%2F..%2Fetc", timeout=30).status_code in (404, 405)
    for path in ("async/.x", "async/x/results/result", "ui/..%2F..%2Fenv.sh", "ui/..%2Fserve.sh"):
        assert requests.get(TAP_URL + path, timeout=30).status_code == 404, path


# ----------------------------------------------------------------------------- spatial correctness
@pytest.mark.parametrize("r", [0.01, 0.1, 0.5, 1.5])
def test_cone_count(truth, svc, r):
    n = svc.run_sync(f"SELECT COUNT(*) AS n FROM {CAT} WHERE 1 = CONTAINS(POINT('ICRS', ra, dec), "
                     f"CIRCLE('ICRS', {RA0}, {DEC0}, {r}))").to_table()["n"][0]
    assert n == int(cone_mask(truth, RA0, DEC0, r).sum())


def test_cone_rows_exact(truth, svc):
    t = svc.run_sync(f"SELECT source_id FROM {CAT} WHERE 1 = CONTAINS(POINT('ICRS', ra, dec), "
                     f"CIRCLE('ICRS', 313.2, 45.1, 0.05))").to_table()
    assert set(t["source_id"].tolist()) == set(truth.source_id[cone_mask(truth, 313.2, 45.1, 0.05)].tolist())


def test_polygon_not_ignored(truth, svc):
    verts = [(313.9, 44.4), (314.1, 44.4), (314.15, 44.6), (313.95, 44.65)]
    flat = ", ".join(f"{a}, {d}" for a, d in verts)
    t = svc.run_sync(f"SELECT source_id FROM {CAT} WHERE 1 = CONTAINS(POINT('ICRS', ra, dec), "
                     f"POLYGON('ICRS', {flat}))", maxrec=1_000_000).to_table()
    expected = set(truth.source_id[inside_convex_polygon(truth.ra, truth.dec, verts)].tolist())
    assert 0 < len(expected) < len(truth)
    assert set(t["source_id"].tolist()) == expected


def test_box_coordinate_range(truth, svc):
    t = svc.run_sync(f"SELECT source_id FROM {CAT} WHERE 1 = CONTAINS(POINT('ICRS', ra, dec), "
                     f"BOX('ICRS', {RA0}, {DEC0}, 0.2, 0.1))").to_table()
    m = (np.abs(truth.ra - RA0) <= 0.1) & (np.abs(truth.dec - DEC0) <= 0.05)
    assert set(t["source_id"].tolist()) == set(truth.source_id[m].tolist())


def test_distance_and_order(truth, svc):
    t = svc.run_sync(f"SELECT TOP 20 source_id, DISTANCE(POINT('ICRS', ra, dec), POINT('ICRS', {RA0}, {DEC0})) AS d "
                     f"FROM {CAT} WHERE DISTANCE(POINT('ICRS', ra, dec), POINT('ICRS', {RA0}, {DEC0})) < 0.02 "
                     "ORDER BY d").to_table()
    d = sep_deg(truth.ra.to_numpy(), truth.dec.to_numpy(), RA0, DEC0)
    order = np.argsort(d)[:20]
    assert t["source_id"].tolist() == truth.source_id.to_numpy()[order].tolist()
    np.testing.assert_allclose(np.asarray(t["d"]), d[order], atol=1e-9)


# ----------------------------------------------------------------------------- WHERE / SELECT
def test_or_returns_rows(truth, svc):
    t = svc.run_sync(f"SELECT source_id FROM {CAT} WHERE (external_survey = 1 OR external_survey = 3) AND "
                     f"1 = CONTAINS(POINT('ICRS', ra, dec), CIRCLE('ICRS', {RA0}, {DEC0}, 0.3))").to_table()
    m = cone_mask(truth, RA0, DEC0, 0.3) & truth.external_survey.isin([1, 3])
    assert len(t) == int(m.sum()) > 0
    assert set(t["source_id"].tolist()) == set(truth.source_id[m].tolist())


def test_or_of_two_cones(truth, svc):
    q = (f"SELECT COUNT(*) AS n FROM {CAT} WHERE 1 = CONTAINS(POINT('ICRS', ra, dec), CIRCLE('ICRS', 314.0, 44.5, 0.1)) "
         "OR 1 = CONTAINS(POINT('ICRS', ra, dec), CIRCLE('ICRS', 312.5, 46.0, 0.1))")
    n = svc.run_sync(q).to_table()["n"][0]
    assert n == int((cone_mask(truth, 314.0, 44.5, 0.1) | cone_mask(truth, 312.5, 46.0, 0.1)).sum())


def test_in_between_not(truth, svc):
    t = svc.run_sync(f"SELECT source_id FROM {CAT} WHERE external_survey IN (2, 4) AND dec BETWEEN 44.4 AND 44.6 "
                     f"AND NOT ra < 313.95 AND 1 = CONTAINS(POINT('ICRS', ra, dec), "
                     f"CIRCLE('ICRS', {RA0}, {DEC0}, 0.3))").to_table()
    m = (cone_mask(truth, RA0, DEC0, 0.3) & truth.external_survey.isin([2, 4]) & truth.dec.between(44.4, 44.6)
         & ~(truth.ra < 313.95))
    assert set(t["source_id"].tolist()) == set(truth.source_id[m].tolist())


def test_select_star_columns(svc):
    t = svc.run_sync(f"SELECT TOP 2 * FROM {CAT} WHERE 1 = CONTAINS(POINT('ICRS', ra, dec), "
                     f"CIRCLE('ICRS', {RA0}, {DEC0}, 0.01))").to_table()
    expected = [c.name.strip('"') for c in svc.tables[CAT].columns]
    assert t.colnames == expected and len(t) == 2


def test_aliases_and_arithmetic(truth, svc):
    t = svc.run_sync(f"SELECT s.source_id AS sid, s.dec - {DEC0} AS ddec FROM {CAT} AS s WHERE "
                     f"1 = CONTAINS(POINT('ICRS', s.ra, s.dec), CIRCLE('ICRS', {RA0}, {DEC0}, 0.02)) "
                     "ORDER BY sid").to_table()
    m = cone_mask(truth, RA0, DEC0, 0.02)
    sub = truth[m].sort_values("source_id")
    assert t["sid"].tolist() == sub.source_id.tolist()
    np.testing.assert_allclose(np.asarray(t["ddec"]), sub.dec.to_numpy() - DEC0)


# ----------------------------------------------------------------------------- aggregates
def test_count_all(truth, svc):
    assert svc.run_sync(f"SELECT COUNT(*) AS n FROM {CAT}").to_table()["n"][0] == len(truth)


def test_group_by(truth, svc):
    t = svc.run_sync(f"SELECT external_survey AS es, COUNT(*) AS n, AVG(nyquist_comp) AS a, MAX(dec) AS mx "
                     f"FROM {CAT} WHERE 1 = CONTAINS(POINT('ICRS', ra, dec), CIRCLE('ICRS', {RA0}, {DEC0}, 0.5)) "
                     "GROUP BY external_survey HAVING COUNT(*) > 10 ORDER BY es").to_table()
    sub = truth[cone_mask(truth, RA0, DEC0, 0.5)].astype({"nyquist_comp": "float64"})
    g = sub.groupby("external_survey").agg(n=("source_id", "size"), a=("nyquist_comp", "mean"), mx=("dec", "max"))
    g = g[g.n > 10]
    assert t["es"].tolist() == g.index.tolist()
    assert t["n"].tolist() == g.n.tolist()
    np.testing.assert_allclose(np.asarray(t["a"]), g.a.to_numpy(), rtol=1e-9)
    np.testing.assert_allclose(np.asarray(t["mx"]), g.mx.to_numpy())


def test_min_max_distinct(truth, svc):
    t = svc.run_sync(f"SELECT MIN(dec) AS lo, MAX(dec) AS hi FROM {CAT}").to_table()
    assert t["lo"][0] == truth.dec.min() and t["hi"][0] == truth.dec.max()
    t = svc.run_sync(f"SELECT DISTINCT external_survey FROM {CAT} ORDER BY 1").to_table()
    assert t["external_survey"].tolist() == sorted(truth.external_survey.unique().tolist())


# ----------------------------------------------------------------------------- MAXREC / overflow
def test_maxrec_overflow():
    q = f"SELECT source_id FROM {CAT} WHERE 1 = CONTAINS(POINT('ICRS', ra, dec), CIRCLE('ICRS', {RA0}, {DEC0}, 0.1))"
    r = sync(q, MAXREC=10)
    assert len(votable(r)) == 10 and query_status(r.content)[-1] == "OVERFLOW"
    r = sync(q.replace("SELECT", "SELECT TOP 10"))
    assert len(votable(r)) == 10 and "OVERFLOW" not in query_status(r.content)
    r = sync(q, MAXREC=0)
    assert len(votable(r)) == 0 and votable(r).colnames == ["source_id"]


def test_default_maxrec_applies():
    r = sync(f"SELECT source_id FROM {CAT}")
    assert len(votable(r)) == 100000 and query_status(r.content)[-1] == "OVERFLOW"


# ----------------------------------------------------------------------------- formats
FMT_Q = (f"SELECT source_id, ra, dec, external_survey, flux FROM {CAT} WHERE 1 = CONTAINS(POINT('ICRS', ra, dec), "
         f"CIRCLE('ICRS', {RA0}, {DEC0}, 0.01)) ORDER BY source_id")


@pytest.fixture(scope="module")
def reference_rows():
    return votable(sync(FMT_Q))


@pytest.mark.parametrize("fmt", ["votable/b2", "application/x-votable+xml;serialization=BINARY2", "csv", "tsv",
                                 "fits", "parquet"])
def test_formats_agree(reference_rows, fmt):
    r = sync(FMT_Q, RESPONSEFORMAT=fmt)
    assert r.status_code == 200, r.text[:300]
    if "votable" in fmt:
        t = votable(r)
    elif fmt in ("csv", "tsv"):
        t = Table.read(r.text, format="ascii.csv" if fmt == "csv" else "ascii.tab")
    elif fmt == "fits":
        t = Table(fits.open(io.BytesIO(r.content))[1].data)
    else:
        t = Table(pq.read_table(io.BytesIO(r.content)).to_pandas().to_dict("list"))
    ref = reference_rows
    assert len(t) == len(ref) > 0
    assert list(t["source_id"]) == list(ref["source_id"])
    np.testing.assert_allclose(np.asarray(t["ra"], float), np.asarray(ref["ra"], float))
    first = t["flux"][0]
    if isinstance(first, str):
        first = np.array(first.split(), float)
    np.testing.assert_allclose(np.asarray(first, float), np.ma.filled(ref["flux"][0], np.nan).astype(float),
                               equal_nan=True)


def test_bad_format_error():
    r = sync(FMT_Q, RESPONSEFORMAT="image/png")
    assert r.status_code == 400 and query_status(r.content) == ["ERROR"]


# ----------------------------------------------------------------------------- errors
@pytest.mark.parametrize("q,needle", [
    ("SELECT * FROM nosuch.tbl", "Unknown table"),
    ("SELECT nosuch FROM spherex.allsky_cat", "nosuch"),
    ("SELEC x", "syntax"),
    ("SELECT * FROM spherex.allsky_cat WHERE source_id IN (SELECT source_id FROM spherex.allsky_cat)", ""),
    ('SELECT * FROM "../../etc/passwd"', ""),
])
def test_errors_are_votable(q, needle):
    r = sync(q)
    assert r.status_code == 400
    assert query_status(r.content) == ["ERROR"]
    assert needle.lower() in r.text.lower()


# ----------------------------------------------------------------------------- uploads / crossmatch
@pytest.fixture(scope="module")
def upload(truth):
    rng = np.random.default_rng(11)
    pick = truth.sample(150, random_state=5)
    return Table({"id": np.arange(150), "ra": pick.ra.to_numpy() + rng.normal(0, 2 / 3600, 150),
                  "dec": pick.dec.to_numpy() + rng.normal(0, 2 / 3600, 150)})


@pytest.mark.parametrize("radius", [2.0, 5.0, 20.0])
def test_upload_crossmatch(truth, svc, upload, radius):
    q = (f"SELECT u.id, c.source_id FROM TAP_UPLOAD.mine AS u JOIN {CAT} AS c "
         f"ON 1 = CONTAINS(POINT('ICRS', c.ra, c.dec), CIRCLE('ICRS', u.ra, u.dec, {radius}/3600.0))")
    t = svc.run_sync(q, uploads={"mine": upload}).to_table()
    a = SkyCoord(upload["ra"], upload["dec"], unit="deg")
    b = SkyCoord(truth.ra.to_numpy(), truth.dec.to_numpy(), unit="deg")
    i1, i2, _, _ = b.search_around_sky(a, radius / 3600 * __import__("astropy.units").units.deg)
    expected = set(zip(np.asarray(upload["id"])[i1].tolist(), truth.source_id.to_numpy()[i2].tolist(), strict=True))
    got = set(zip(t["id"].tolist(), t["source_id"].tolist(), strict=True))
    assert got == expected


def test_upload_left_join_keeps_unmatched(svc, upload):
    q = (f"SELECT u.id, c.source_id FROM TAP_UPLOAD.mine AS u LEFT JOIN {CAT} AS c "
         "ON DISTANCE(POINT('ICRS', c.ra, c.dec), POINT('ICRS', u.ra, u.dec)) < 0.5/3600.0")
    t = svc.run_sync(q, uploads={"mine": upload}).to_table()
    assert set(t["id"].tolist()) == set(range(150))


def test_upload_id_join(truth, svc):
    ids = Table({"sid": truth.source_id.to_numpy()[::50000]})
    t = svc.run_sync(f"SELECT i.sid, c.dec FROM TAP_UPLOAD.ids AS i JOIN {CAT} AS c ON c.source_id = i.sid",
                     uploads={"ids": ids}).to_table()
    assert sorted(t["sid"].tolist()) == sorted(ids["sid"].tolist())


def test_upload_radius_beyond_margin_rejected(upload):
    buf = io.BytesIO()
    upload.write(buf, format="votable")
    r = requests.post(TAP_URL + "sync", timeout=600, data={
        "REQUEST": "doQuery", "LANG": "ADQL", "UPLOAD": "mine,param:t",
        "QUERY": f"SELECT u.id FROM TAP_UPLOAD.mine AS u JOIN {CAT} AS c "
                 "ON 1 = CONTAINS(POINT('ICRS', c.ra, c.dec), CIRCLE('ICRS', u.ra, u.dec, 0.1))"},
        files={"t": ("t.vot", buf.getvalue())})
    assert r.status_code == 400 and "margin" in r.text.lower()


# ----------------------------------------------------------------------------- async (UWS)
def test_async_roundtrip(truth, svc):
    q = f"SELECT COUNT(*) AS n FROM {CAT} WHERE 1 = CONTAINS(POINT('ICRS', ra, dec), CIRCLE('ICRS', {RA0}, {DEC0}, 1.0))"
    job = svc.submit_job(q)
    job.run()
    job.wait(phases=["COMPLETED", "ERROR", "ABORTED"], timeout=600)
    assert job.phase == "COMPLETED"
    assert job.fetch_result().to_table()["n"][0] == int(cone_mask(truth, RA0, DEC0, 1.0).sum())
    url = job.url
    job.delete()
    assert requests.get(url, timeout=30).status_code == 404


def test_async_error_phase(svc):
    job = svc.submit_job("SELECT * FROM nosuch.tbl")
    job.run()
    job.wait(phases=["COMPLETED", "ERROR", "ABORTED"], timeout=60)
    assert job.phase == "ERROR" and "Unknown table" in job._job.errorsummary.message.content
    job.delete()


def test_async_abort_and_wait():
    r = requests.post(TAP_URL + "async", allow_redirects=False, timeout=30, data={
        "REQUEST": "doQuery", "LANG": "ADQL", "QUERY": f"SELECT source_id FROM {CAT}", "MAXREC": "5000000"})
    assert r.status_code == 303
    url = r.headers["Location"]
    assert requests.get(url + "/phase", timeout=30).text == "PENDING"
    requests.post(url + "/phase", data={"PHASE": "RUN"}, timeout=30)
    requests.post(url + "/phase", data={"PHASE": "ABORT"}, timeout=30)
    t0 = time.time()
    x = requests.get(url, params={"WAIT": 5}, timeout=30).text
    assert "<uws:phase>ABORTED</uws:phase>" in x and time.time() - t0 < 10
    for item in ("parameters", "quote", "executionduration", "destruction", "owner", "results"):
        assert requests.get(f"{url}/{item}", timeout=30).status_code == 200, item
    assert requests.delete(url, timeout=30, allow_redirects=False).status_code == 303
