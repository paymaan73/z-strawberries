"""z-strawberries client for Python 3.8+. Standard library only (urllib, json)."""
import json
import os
import urllib.error
import urllib.parse
import urllib.request


class Error(Exception):
    """Any non-2xx answer. `status` is the HTTP status, the message is the server's reason."""

    def __init__(self, status, message, job_id=None):
        super().__init__(f"HTTP {status}: {message}")
        self.status = status
        self.job_id = job_id  # a 409 for a unique key: the job that holds it


class Unauthorized(Error):
    """401: missing or wrong API key."""


class NotFound(Error):
    """404: no such job, queue or topic."""


class Conflict(Error):
    """409: for example deleting a running job, or a unique key another job holds
    (`job_id` names it)."""


class Rejected(Error):
    """429: a full Dropping queue rejected the job."""


_ERRORS = {401: Unauthorized, 404: NotFound, 409: Conflict, 429: Rejected}


class Client:
    def __init__(self, base_url=None, api_key=None, timeout=30, project=None):
        """`api_key` (or $ZSTRAWBERRIES_API_KEY) is needed when the server has API keys set.
        `project` (or $ZSTRAWBERRIES_PROJECT) picks the project; without it, "default"."""
        self.base = (base_url or os.environ.get("ZSTRAWBERRIES_URL", "http://localhost:8080")).rstrip("/")
        self.api_key = api_key or os.environ.get("ZSTRAWBERRIES_API_KEY")
        self.timeout = timeout
        self.project = project or os.environ.get("ZSTRAWBERRIES_PROJECT")

    def for_project(self, project):
        """A client for another project of the same server."""
        return Client(self.base, self.api_key, self.timeout, project)

    def enqueue(self, queue, handler, payload=None, key=None, delay_seconds=None,
                run_at=None, every_seconds=None, cron=None, run_at_local=None, time_zone=None,
                idempotency_key=None, retry=None, priority=None, unique_key=None,
                unique=None, max_runtime_seconds=None, stuck_after_seconds=None):
        """Enqueue or schedule a job. `run_at` is a datetime or epoch seconds;
        `run_at_local` a wall-clock time like "2026-12-31 09:30" in `time_zone`
        (like "Asia/Tehran", also used for `cron`; default UTC). The same
        `idempotency_key` again returns the same job. `retry` is a list of rules by
        error code, like [{"error": "card_declined", "action": "Fail"}]. `priority` is 0
        to 9 (higher starts first, default 5). `unique_key` (or `unique={"fields": [...]}`,
        with "scope" Queued/Active/Window, "windowSeconds" and "onConflict"
        Reject/ReturnExisting) allows no second job with that key while this one holds it;
        a taken key raises Conflict with the holder in `job_id`."""
        body = _request(queue, handler, payload, key, delay_seconds,
                        run_at, every_seconds, cron, run_at_local, time_zone)
        if idempotency_key is not None:
            body["idempotencyKey"] = str(idempotency_key)
        if retry:
            body["retry"] = list(retry)
        for name, value in (("priority", priority), ("uniqueKey", unique_key), ("unique", unique),
                            ("maxRuntimeSeconds", max_runtime_seconds),
                            ("stuckAfterSeconds", stuck_after_seconds)):
            if value is not None:
                body[name] = value
        return self._post("/jobs", body)

    def reschedule(self, job_id, delay_seconds=None, run_at=None, run_at_local=None,
                   every_seconds=None, cron=None, time_zone=None):
        """Give a scheduled job a new time (one of the timing arguments of enqueue)."""
        return self._post(f"/jobs/{job_id}/reschedule",
                          _timing(delay_seconds, run_at, run_at_local, every_seconds, cron, time_zone))

    def run_now(self, job_id):
        """Run a scheduled job now; a recurring one gets one extra run and keeps its schedule."""
        return self._post(f"/jobs/{job_id}/run-now")

    def job(self, job_id):
        return self._call("GET", f"/jobs/{job_id}")

    def jobs(self, queue=None, status=None, limit=100):
        query = {k: v for k, v in {"queue": queue, "status": status, "limit": limit}.items() if v}
        return self._call("GET", "/jobs?" + urllib.parse.urlencode(query))

    def stop(self, job_id):
        """Interrupt a running job and revert its side effects."""
        return self._post(f"/jobs/{job_id}/stop")

    def kill(self, job_id):
        """Force kill a running job that does not respond: Failed (code killed) at once,
        not run again. A side effect it had started may still finish."""
        return self._post(f"/jobs/{job_id}/kill")

    def interrupt(self, job_id):
        """Interrupt a running job and keep its side effects."""
        return self._post(f"/jobs/{job_id}/interrupt")

    def delete(self, job_id):
        return self._call("DELETE", f"/jobs/{job_id}")

    def publish(self, topic, payload):
        return self._post(f"/topics/{topic}/publish", {"payload": _strings(payload)})

    def race(self, a, b):
        """`a` and `b` are dicts like {"queue": ..., "handler": ..., "payload": {...}}."""
        return self._post("/races", {"a": _request(**a), "b": _request(**b)})

    def flow(self, parent, children):
        return self._post("/flows", {"parent": _request(**parent),
                                     "children": [_request(**c) for c in children]})

    def queues(self):
        return self._call("GET", "/queues")

    def backup(self, queue=None):
        """The whole state (or one queue's) as a dict; keep it with json.dump."""
        return self._call("GET", "/backup" + ("?" + urllib.parse.urlencode({"queue": queue}) if queue else ""))

    def restore(self, backup, queue=None):
        """Makes the server (or one queue) exactly as in `backup` (a dict from backup())."""
        return self._post("/restore" + ("?" + urllib.parse.urlencode({"queue": queue}) if queue else ""), backup)

    def _post(self, path, body=None):
        return self._call("POST", path, body)

    def _call(self, method, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if self.api_key:
            headers["Authorization"] = "Bearer " + self.api_key
        if self.project:
            headers["X-Project"] = self.project
        req = urllib.request.Request(self.base + path, data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as res:
                text = res.read().decode()
                return json.loads(text) if text else None
        except urllib.error.HTTPError as e:
            text = e.read().decode()
            try:
                answer = json.loads(text)
                message, job_id = answer.get("message", text), answer.get("jobId")
            except (ValueError, AttributeError):
                message, job_id = text, None
            raise _ERRORS.get(e.code, Error)(e.code, message, job_id) from None


def _request(queue, handler, payload=None, key=None, delay_seconds=None, run_at=None,
             every_seconds=None, cron=None, run_at_local=None, time_zone=None):
    body = {"queue": queue, "handler": handler, "payload": _strings(payload or {})}
    if key is not None:
        body["key"] = str(key)
    body.update(_timing(delay_seconds, run_at, run_at_local, every_seconds, cron, time_zone))
    return body


def _timing(delay_seconds=None, run_at=None, run_at_local=None, every_seconds=None,
            cron=None, time_zone=None):
    body = {}
    if delay_seconds is not None:
        body["delaySeconds"] = int(delay_seconds)
    if run_at is not None:
        seconds = run_at.timestamp() if hasattr(run_at, "timestamp") else run_at
        body["runAt"] = int(seconds * 1000)
    if every_seconds is not None:
        body["everySeconds"] = int(every_seconds)
    if cron is not None:
        body["cron"] = cron
    if run_at_local is not None:
        body["runAtLocal"] = str(run_at_local)
    if time_zone is not None:
        body["timeZone"] = str(time_zone)
    return body


def _strings(d):
    """The payload is a map of strings to strings."""
    return {str(k): str(v) for k, v in d.items()}
