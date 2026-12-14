"""Exercises the Python client against a running server: python3 clients/python/example.py"""
import time

from z_strawberries import Client, Conflict, NotFound

zs = Client()

job = zs.enqueue("imports", "import_users", {"count": 6, "delay_ms": 400})
print("enqueued:", job["id"][:8], job["status"])
time.sleep(1.2)

try:
    zs.delete(job["id"])
except Conflict as e:
    print("delete while running:", e)

stopped = zs.stop(job["id"])
print("stopped:", stopped["status"])
details = zs.job(job["id"])
print("side effects:", [(s["seq"], s["undo"]) for s in details["sideEffects"]])

zs.delete(job["id"])
print("deleted after stop")

print("published to:", ", ".join(zs.publish("user_signed_up", {"email": "a@b.c", "app_id": 7})["subscribers"]))

try:
    zs.enqueue("nope", "noop")
except NotFound as e:
    print("unknown queue:", e)
