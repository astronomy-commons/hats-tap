"""UWS 1.1 job store for TAP /async: jobs live on disk so every server worker can see them."""

import datetime
import json
import os
import shutil
import socket
import threading
import time
import uuid
from xml.sax.saxutils import escape

PHASES = ("PENDING", "QUEUED", "EXECUTING", "COMPLETED", "ERROR", "ABORTED", "UNKNOWN", "HELD",
          "SUSPENDED", "ARCHIVED")
FINAL = ("COMPLETED", "ERROR", "ABORTED", "ARCHIVED")
UWS_NS = "http://www.ivoa.net/xml/UWS/v1.0"
XLINK_NS = "http://www.w3.org/1999/xlink"


def now():
    return datetime.datetime.now(datetime.UTC)


def iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z" if t else None


class JobStore:
    def __init__(self, root, runner, execution_duration=3600, retention_days=7):
        self.root = root
        self.runner = runner  # callable(job, store) -> (result_bytes, mime, ext) ; raises on error
        self.execution_duration = execution_duration
        self.retention = datetime.timedelta(days=retention_days)
        self.host = socket.gethostname()
        os.makedirs(root, exist_ok=True)

    # ---- storage --------------------------------------------------------------------
    def _dir(self, jid):
        if not jid or "/" in jid or jid.startswith("."):
            raise KeyError(jid)
        return os.path.join(self.root, jid)

    def _write(self, job):
        d = self._dir(job["jobId"])
        tmp = os.path.join(d, f".job.{os.getpid()}.{threading.get_ident()}.tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(job, fh)
        os.replace(tmp, os.path.join(d, "job.json"))

    def get(self, jid):
        path = os.path.join(self._dir(jid), "job.json")
        try:
            with open(path, encoding="utf-8") as fh:
                job = json.load(fh)
        except FileNotFoundError:
            raise KeyError(jid) from None
        if job["phase"] in ("QUEUED", "EXECUTING") and job.get("host") == self.host and job.get("pid"):
            try:
                os.kill(job["pid"], 0)
            except ProcessLookupError:
                job.update(phase="ERROR", endTime=iso(now()),
                           errorSummary={"type": "fatal", "message": "The server restarted while the job ran"})
                self._write(job)
        return job

    def list(self):
        out = []
        for jid in sorted(os.listdir(self.root)):
            try:
                job = self.get(jid)
            except (KeyError, json.JSONDecodeError, NotADirectoryError):
                continue
            if job.get("destruction") and job["destruction"] < iso(now()):
                self.delete(jid)
                continue
            out.append(job)
        return out

    def create(self, params, uploads):
        jid = uuid.uuid4().hex[:16]
        d = os.path.join(self.root, jid)
        os.makedirs(d)
        files = {}
        for name, data in uploads.items():
            fn = f"upload_{len(files)}.bin"
            with open(os.path.join(d, fn), "wb") as fh:
                fh.write(data)
            files[name] = fn
        t = now()
        job = {"jobId": jid, "runId": params.pop("RUNID", None), "ownerId": None, "phase": "PENDING",
               "quote": None, "creationTime": iso(t), "startTime": None, "endTime": None,
               "executionDuration": self.execution_duration, "destruction": iso(t + self.retention),
               "parameters": params, "uploads": files, "results": [], "errorSummary": None}
        self._write(job)
        return job

    def delete(self, jid):
        self.abort(jid)
        shutil.rmtree(self._dir(jid), ignore_errors=True)

    def update_params(self, jid, params):
        job = self.get(jid)
        if job["phase"] != "PENDING":
            raise ValueError("Parameters can only be changed while the job is PENDING")
        job["parameters"].update(params)
        self._write(job)

    def set_value(self, jid, key, value):
        job = self.get(jid)
        job[key] = value
        self._write(job)

    def abort(self, jid):
        try:
            job = self.get(jid)
        except KeyError:
            return
        if job["phase"] in FINAL:
            return
        open(os.path.join(self._dir(jid), "abort"), "w").close()
        job.update(phase="ABORTED", endTime=iso(now()))
        self._write(job)

    def aborted(self, jid):
        return os.path.exists(os.path.join(self._dir(jid), "abort"))

    # ---- execution --------------------------------------------------------------------
    def run(self, jid):
        job = self.get(jid)
        if job["phase"] not in ("PENDING", "HELD"):
            return job
        job.update(phase="QUEUED", host=self.host, pid=os.getpid())
        self._write(job)
        threading.Thread(target=self._execute, args=(jid,), daemon=True).start()
        return job

    def _execute(self, jid):
        job = self.get(jid)
        if job["phase"] != "QUEUED":
            return
        start = time.time()
        job.update(phase="EXECUTING", startTime=iso(now()))
        self._write(job)
        d = self._dir(jid)
        uploads = {}
        for name, fn in job.get("uploads", {}).items():
            with open(os.path.join(d, fn), "rb") as fh:
                uploads[name] = fh.read()
        limit = job.get("executionDuration") or 0

        def abort_check():
            return self.aborted(jid) or (limit > 0 and time.time() - start > limit)

        try:
            data, mime, ext = self.runner(job["parameters"], uploads, abort_check)
            fn = f"result.{ext}"
            with open(os.path.join(d, fn), "wb") as fh:
                fh.write(data)
            job = self.get(jid)
            if job["phase"] == "ABORTED":
                return
            job.update(phase="COMPLETED", endTime=iso(now()),
                       results=[{"id": "result", "file": fn, "mime": mime, "size": len(data)}])
        except Exception as e:  # noqa: BLE001
            job = self.get(jid)
            if job["phase"] == "ABORTED":
                return
            if self.aborted(jid) or (limit > 0 and time.time() - start > limit):
                msg = "Execution time limit exceeded" if not self.aborted(jid) else "Aborted"
                job.update(phase="ABORTED" if self.aborted(jid) else "ERROR", endTime=iso(now()),
                           errorSummary={"type": "fatal", "message": msg})
            else:
                job.update(phase="ERROR", endTime=iso(now()),
                           errorSummary={"type": "fatal" if not getattr(e, "transient", False) else "transient",
                                         "message": str(e) or type(e).__name__})
        self._write(job)

    def result_path(self, jid):
        job = self.get(jid)
        if not job["results"]:
            raise KeyError(jid)
        r = job["results"][0]
        return os.path.join(self._dir(jid), r["file"]), r["mime"]

    # ---- XML ------------------------------------------------------------------------------
    def job_xml(self, job, base):
        def el(tag, value, nil_ok=True):
            if value is None:
                return f'  <uws:{tag} xsi:nil="true"/>\n' if nil_ok else ""
            return f"  <uws:{tag}>{escape(str(value))}</uws:{tag}>\n"

        out = ['<?xml version="1.0" encoding="UTF-8"?>\n',
               f'<uws:job xmlns:uws="{UWS_NS}" xmlns:xlink="{XLINK_NS}" '
               'xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" version="1.1">\n',
               el("jobId", job["jobId"]), el("runId", job.get("runId"), False), el("ownerId", job.get("ownerId")),
               el("phase", job["phase"]), el("quote", job.get("quote")), el("creationTime", job.get("creationTime"), False),
               el("startTime", job.get("startTime")), el("endTime", job.get("endTime")),
               el("executionDuration", job.get("executionDuration")), el("destruction", job.get("destruction"))]
        out.append("  <uws:parameters>\n")
        for k, v in job["parameters"].items():
            out.append(f'    <uws:parameter id="{escape(k.lower())}">{escape(str(v))}</uws:parameter>\n')
        out.append("  </uws:parameters>\n  <uws:results>\n")
        for r in job["results"]:
            href = f"{base}async/{job['jobId']}/results/{r['id']}"
            out.append(f'    <uws:result id="{r["id"]}" xlink:href="{escape(href)}" mime-type="{escape(r["mime"])}" '
                       f'size="{r["size"]}"/>\n')
        out.append("  </uws:results>\n")
        if job.get("errorSummary"):
            es = job["errorSummary"]
            out.append(f'  <uws:errorSummary type="{es["type"]}" hasDetail="true">\n'
                       f'    <uws:message>{escape(es["message"])}</uws:message>\n  </uws:errorSummary>\n')
        out.append("</uws:job>\n")
        return "".join(out)

    def jobs_xml(self, jobs, base, phase_filter=None):
        out = ['<?xml version="1.0" encoding="UTF-8"?>\n',
               f'<uws:jobs xmlns:uws="{UWS_NS}" xmlns:xlink="{XLINK_NS}" version="1.1">\n']
        for j in jobs:
            if phase_filter and j["phase"] not in phase_filter:
                continue
            out.append(f'  <uws:jobref id="{j["jobId"]}" xlink:href="{escape(base)}async/{j["jobId"]}">\n'
                       f'    <uws:phase>{j["phase"]}</uws:phase>\n'
                       + (f'    <uws:runId>{escape(j["runId"])}</uws:runId>\n' if j.get("runId") else "")
                       + f'    <uws:creationTime>{j["creationTime"]}</uws:creationTime>\n  </uws:jobref>\n')
        out.append("</uws:jobs>\n")
        return "".join(out)

    def results_xml(self, job, base):
        out = ['<?xml version="1.0" encoding="UTF-8"?>\n',
               f'<uws:results xmlns:uws="{UWS_NS}" xmlns:xlink="{XLINK_NS}">\n']
        for r in job["results"]:
            href = f"{base}async/{job['jobId']}/results/{r['id']}"
            out.append(f'  <uws:result id="{r["id"]}" xlink:href="{escape(href)}" mime-type="{escape(r["mime"])}"/>\n')
        out.append("</uws:results>\n")
        return "".join(out)

    def parameters_xml(self, job):
        out = ['<?xml version="1.0" encoding="UTF-8"?>\n', f'<uws:parameters xmlns:uws="{UWS_NS}">\n']
        for k, v in job["parameters"].items():
            out.append(f'  <uws:parameter id="{escape(k.lower())}">{escape(str(v))}</uws:parameter>\n')
        out.append("</uws:parameters>\n")
        return "".join(out)
