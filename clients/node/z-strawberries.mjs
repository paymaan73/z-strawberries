// z-strawberries client for Node.js 18+ (and Deno, Bun, browsers): one file, no
// dependencies, uses the built-in fetch.
//
//   import { Client } from "./z-strawberries.mjs";
//   const zs = new Client(); // ZSTRAWBERRIES_URL, ZSTRAWBERRIES_API_KEY
//   const job = await zs.enqueue("emails", "send_email", { to: "sara@example.com" });
//
// Every method returns the server's JSON answer. Errors are thrown as ZsError (or one of
// its subclasses Unauthorized, NotFound, Conflict, Rejected) with `status` and `message`.

const env = typeof process !== "undefined" ? process.env : {};

export class ZsError extends Error {
  constructor(status, message, jobId) {
    super(`HTTP ${status}: ${message}`);
    this.name = "ZsError";
    this.status = status;
    this.serverMessage = message;
    this.jobId = jobId; // a 409 for a unique key: the job that holds it
  }
}
export class Unauthorized extends ZsError {}
export class NotFound extends ZsError {}
export class Conflict extends ZsError {}
export class Rejected extends ZsError {}

const errors = { 401: Unauthorized, 404: NotFound, 409: Conflict, 429: Rejected };

export class Client {
  /**
   * @param {object} [options]
   * @param {string} [options.baseUrl]   default ZSTRAWBERRIES_URL or http://localhost:8080
   * @param {string} [options.apiKey]    default ZSTRAWBERRIES_API_KEY
   * @param {number} [options.timeoutMs] default 30000
   * @param {string} [options.project] the project to use (default $ZSTRAWBERRIES_PROJECT, else the server's "default")
   */
  constructor({ baseUrl, apiKey, timeoutMs = 30000, project } = {}) {
    this.baseUrl = (baseUrl ?? env.ZSTRAWBERRIES_URL ?? "http://localhost:8080").replace(/\/$/, "");
    this.apiKey = apiKey ?? env.ZSTRAWBERRIES_API_KEY;
    this.timeoutMs = timeoutMs;
    this.project = project ?? env.ZSTRAWBERRIES_PROJECT;
  }

  /** A client for another project of the same server. */
  forProject(project) {
    return new Client({ baseUrl: this.baseUrl, apiKey: this.apiKey, timeoutMs: this.timeoutMs, project });
  }

  /**
   * Enqueue or schedule a job.
   * options: key, delaySeconds, runAt (a Date or epoch ms), runAtLocal ("2026-12-31 09:30"),
   * everySeconds, cron, timeZone ("Asia/Tehran"), idempotencyKey (the same key returns the
   * same job), retry (rules by error code, like
   * [{ error: "card_declined", action: "Fail" }]), priority (0 to 9, higher starts first),
   * uniqueKey or unique ({ fields, scope: "Queued"|"Active"|"Window", windowSeconds,
   * onConflict: "Reject"|"ReturnExisting" }): a taken key throws Conflict with `jobId`;
   * maxRuntimeSeconds, stuckAfterSeconds.
   */
  enqueue(queue, handler, payload = {}, options = {}) {
    return this.#call("POST", "/jobs", request(queue, handler, payload, options));
  }

  /** A scheduled job gets a new time: one of delaySeconds, runAt, runAtLocal, everySeconds, cron (+ timeZone). */
  reschedule(id, timing) {
    return this.#call("POST", `/jobs/${id}/reschedule`, timingOf(timing));
  }

  /** Runs a scheduled job now; a recurring one gets one extra run and keeps its schedule. */
  runNow(id) { return this.#call("POST", `/jobs/${id}/run-now`); }

  /** One job with its timeline, side effects and children. */
  job(id) { return this.#call("GET", `/jobs/${id}`); }

  /** Newest jobs first; filters: queue, status ("Failed"), limit. */
  jobs({ queue, status, limit = 100 } = {}) {
    return this.#call("GET", "/jobs" + query({ queue, status, limit }));
  }

  /** Interrupts a running job and reverts its side effects. */
  stop(id) { return this.#call("POST", `/jobs/${id}/stop`); }

  /** Interrupts a running job and keeps its side effects. */
  interrupt(id) { return this.#call("POST", `/jobs/${id}/interrupt`); }

  /** Force kills a running job that does not respond: Failed (code killed), not run again. */
  kill(id) { return this.#call("POST", `/jobs/${id}/kill`); }

  /** Deletes a job that is not running (a running one is a Conflict). */
  delete(id) { return this.#call("DELETE", `/jobs/${id}`); }

  queues() { return this.#call("GET", "/queues"); }
  system() { return this.#call("GET", "/system"); }
  topics() { return this.#call("GET", "/topics"); }

  /** One event to a hub topic: every subscriber enqueues its own job. */
  publish(topic, payload = {}) {
    return this.#call("POST", `/topics/${encodeURIComponent(topic)}/publish`, { payload: strings(payload) });
  }

  /** Two jobs, the first to succeed wins: a and b are { queue, handler, payload, ...options }. */
  race(a, b) { return this.#call("POST", "/races", { a: requestOf(a), b: requestOf(b) }); }

  /** A parent job that runs after all its children succeeded. */
  flow(parent, children) {
    return this.#call("POST", "/flows", { parent: requestOf(parent), children: children.map(requestOf) });
  }

  /** The whole state (or one queue's) as one object; keep it with JSON.stringify. */
  backup({ queue } = {}) { return this.#call("GET", "/backup" + query({ queue })); }

  /** Makes the server (or one queue) exactly as in `backup` (an object or its JSON text). */
  restore(backup, { queue } = {}) {
    return this.#call("POST", "/restore" + query({ queue }), backup);
  }

  /** Runs one command of the command line tool on the server: { output, exitCode }. */
  console(line) { return this.#call("POST", "/console", { line }); }

  /**
   * Live timeline events, as an async iterator: for await (const e of zs.events({ job })).
   * Stop it with an AbortSignal: zs.events({ signal }).
   */
  async *events({ job, signal } = {}) {
    const res = await fetch(this.baseUrl + "/events" + query({ job }), { headers: this.#headers(), signal });
    if (!res.ok) throw await failure(res);
    const decoder = new TextDecoder();
    let buffer = "";
    for await (const chunk of res.body) {
      buffer += decoder.decode(chunk, { stream: true });
      let end;
      while ((end = buffer.indexOf("\n")) >= 0) {
        const line = buffer.slice(0, end).trim();
        buffer = buffer.slice(end + 1);
        if (line.startsWith("data:")) yield JSON.parse(line.slice(5));
      }
    }
  }

  #headers() {
    const h = { "Content-Type": "application/json", Accept: "application/json" };
    if (this.apiKey) h.Authorization = `Bearer ${this.apiKey}`;
    if (this.project) h["X-Project"] = this.project;
    return h;
  }

  async #call(method, path, body) {
    const res = await fetch(this.baseUrl + path, {
      method,
      headers: this.#headers(),
      body: body === undefined ? undefined : typeof body === "string" ? body : JSON.stringify(body),
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    if (!res.ok) throw await failure(res);
    const text = await res.text();
    return text ? JSON.parse(text) : null;
  }
}

async function failure(res) {
  const text = await res.text();
  let message = text;
  let jobId;
  try { const answer = JSON.parse(text); message = answer.message ?? text; jobId = answer.jobId; }
  catch { /* not JSON */ }
  const Kind = errors[res.status] ?? ZsError;
  return new Kind(res.status, message, jobId ?? undefined);
}

function query(params) {
  const q = Object.entries(params).filter(([, v]) => v !== undefined && v !== null && v !== "");
  return q.length ? "?" + new URLSearchParams(q.map(([k, v]) => [k, String(v)])).toString() : "";
}

// The payload is a map of strings to strings.
function strings(o) {
  return Object.fromEntries(Object.entries(o).map(([k, v]) => [k, String(v)]));
}

function requestOf({ queue, handler, payload = {}, ...options }) {
  return request(queue, handler, payload, options);
}

function request(queue, handler, payload, options) {
  const body = { queue, handler, payload: strings(payload) };
  if (options.key != null) body.key = String(options.key);
  if (options.idempotencyKey != null) body.idempotencyKey = String(options.idempotencyKey);
  if (options.retry) body.retry = options.retry;
  const extra = ["priority", "uniqueKey", "unique", "maxRuntimeSeconds", "stuckAfterSeconds"];
  for (const name of extra) {
    if (options[name] != null) body[name] = options[name];
  }
  return { ...body, ...timingOf(options) };
}

function timingOf(o = {}) {
  const t = {};
  if (o.delaySeconds != null) t.delaySeconds = o.delaySeconds;
  if (o.runAt != null) t.runAt = o.runAt instanceof Date ? o.runAt.getTime() : o.runAt;
  if (o.runAtLocal != null) t.runAtLocal = String(o.runAtLocal);
  if (o.everySeconds != null) t.everySeconds = o.everySeconds;
  if (o.cron != null) t.cron = o.cron;
  if (o.timeZone != null) t.timeZone = String(o.timeZone);
  return t;
}
