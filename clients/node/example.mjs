// Exercises the Node.js client against a running server: node clients/node/example.mjs
import { Client, Conflict, NotFound } from "./z-strawberries.mjs";

const zs = new Client();
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const job = await zs.enqueue("imports", "import_users", { count: 6, delay_ms: 400 });
console.log("enqueued:", job.id.slice(0, 8), job.status);
await sleep(1200);

try {
  await zs.delete(job.id);
} catch (e) {
  if (e instanceof Conflict) console.log("delete while running:", e.serverMessage);
  else throw e;
}

const stopped = await zs.stop(job.id);
console.log("stopped:", stopped.status);
const details = await zs.job(job.id);
console.log("side effects:", details.sideEffects.map((s) => `${s.seq} ${s.undo}`).join(", "));
await zs.delete(job.id);
console.log("deleted after stop");

// Charge once: the same idempotency key returns the same job; the rules say what each error means.
const order = { customer: "sara", amount: "42.00", to: "sara@example.com" };
const options = {
  idempotencyKey: `order-${Date.now()}`,
  retry: [{ error: "card_declined", action: "Fail" }],
};
const a = await zs.enqueue("billing", "bill_customer", order, options);
const b = await zs.enqueue("billing", "bill_customer", order, options);
console.log("same job for the same key:", a.id === b.id);

const scheduled = await zs.enqueue("reports", "slow_report", {}, { cron: "0 9 * * 1", timeZone: "Asia/Tehran" });
const moved = await zs.reschedule(scheduled.id, { runAtLocal: "2030-01-01 08:00", timeZone: "Europe/Berlin" });
console.log("rescheduled to:", new Date(moved.runAt).toISOString());
await zs.delete(scheduled.id);

console.log("published to:", (await zs.publish("user_signed_up", { email: "a@b.c", app_id: 7 })).subscribers.join(", "));

const backup = await zs.backup({ queue: "billing" });
console.log("backup of billing:", backup.jobs.length, "jobs");

const { output } = await zs.console("queues");
console.log(output.split("\n")[0]);

try {
  await zs.enqueue("nope", "noop");
} catch (e) {
  if (e instanceof NotFound) console.log("unknown queue:", e.serverMessage);
  else throw e;
}

// Live events for a few seconds.
const controller = new AbortController();
setTimeout(() => controller.abort(), 1500);
const live = await zs.enqueue("emails", "send_email", { to: "live@example.com" });
try {
  for await (const e of zs.events({ job: live.id, signal: controller.signal })) console.log("event:", e.kind, e.message);
} catch (e) {
  if (e.name !== "AbortError") throw e;
}
