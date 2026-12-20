"""Retrying client for POST /charge (stdlib only).

One purchase = one Idempotency-Key (uuid4 unless given), sent unchanged on
every retry. Retry policy:

  connection error, timeout, 5xx -> FAILURE: counts against max_failures (30);
                                    sleep = full jitter
                                    uniform(0, min(cap, base * 2**(failures-1)))
  409 in flight                  -> CONFLICT: counted SEPARATELY against
                                    max_conflicts (50), never burns the failure
                                    budget; sleep = Retry-After + full jitter on
                                    the conflict count (never less than
                                    Retry-After)
  anything else (2xx, 400, 422)  -> final answer, no retry
  overall deadline (60 s)        -> no sleep may end past it; each attempt's
                                    timeout is clipped to the time left

Jitter comes from random.Random(seed), so the same seed and the same outcome
sequence give the same sleeps.
"""

import http.client
import json
import random
import socket
import time
import uuid

BASE = 0.05
CAP = 1.0
MAX_FAILURES = 30
MAX_CONFLICTS = 50
DEADLINE = 60.0
TIMEOUT = 2.0


class Attempt(object):
    __slots__ = ("n", "outcome", "status", "retry_after", "sleep", "replayed")

    def __init__(self, n, outcome, status=None, retry_after=None, replayed=False):
        self.n = n
        self.outcome = outcome      # ok | final_4xx | 409 | 5xx | timeout | conn_error
        self.status = status
        self.retry_after = retry_after
        self.replayed = replayed
        self.sleep = None           # set if we retried after this attempt

    def line(self):
        s = "attempt %2d  %-10s" % (self.n, self.outcome)
        if self.status is not None:
            s += " status=%d" % self.status
        if self.replayed:
            s += " replayed"
        if self.retry_after is not None:
            s += " retry_after=%s" % self.retry_after
        if self.sleep is not None:
            s += "  sleep=%.4f" % self.sleep
        return s


class Result(object):
    def __init__(self, key):
        self.key = key
        self.attempts = []
        self.failures = 0
        self.conflicts = 0
        self.status = None
        self.body = None
        self.replayed = False
        self.gave_up = None         # None | max_failures | max_conflicts | deadline

    @property
    def ok(self):
        return self.gave_up is None and self.status is not None and 200 <= self.status < 300

    @property
    def json(self):
        return json.loads(self.body.decode("utf-8")) if self.body else None

    def accounting(self):
        return ("attempts=%d failures=%d conflicts=%d final=%s replayed=%s gave_up=%s"
                % (len(self.attempts), self.failures, self.conflicts, self.status,
                   self.replayed, self.gave_up))


def http_transport(host, port):
    """Returns send(key, payload, headers, timeout) -> (status, headers, body)."""
    def send(key, payload, headers, timeout):
        conn = http.client.HTTPConnection(host, port, timeout=timeout)
        try:
            h = {"Content-Type": "application/json", "Idempotency-Key": key}
            h.update(headers)
            conn.request("POST", "/charge", body=payload, headers=h)
            r = conn.getresponse()
            return r.status, dict(r.getheaders()), r.read()
        finally:
            conn.close()
    return send


def _retry_after(headers):
    try:
        return max(0, int(headers.get("Retry-After", "1")))
    except ValueError:
        return 1


def charge(host, port, amount, customer, key=None, seed=0, base=BASE, cap=CAP,
           max_failures=MAX_FAILURES, max_conflicts=MAX_CONFLICTS,
           deadline=DEADLINE, timeout=TIMEOUT, extra_headers=None,
           transport=None, sleep=time.sleep, clock=time.monotonic):
    key = key or str(uuid.uuid4())
    send = transport or http_transport(host, port)
    payload = json.dumps({"amount": amount, "customer": customer}).encode("utf-8")
    rng = random.Random(seed)
    res = Result(key)
    end = clock() + deadline
    while True:
        left = end - clock()
        if left <= 0:
            res.gave_up = "deadline"
            return res
        att = Attempt(len(res.attempts) + 1, "ok")
        res.attempts.append(att)
        try:
            status, headers, body = send(key, payload, dict(extra_headers or {}),
                                         min(timeout, left))
        except socket.timeout:
            att.outcome = "timeout"
        except (OSError, http.client.HTTPException):
            att.outcome = "conn_error"   # refused, reset, closed w/o reply
        else:
            att.status = status
            att.replayed = headers.get("Idempotent-Replayed") == "true"
            if status == 409:
                att.outcome = "409"
                att.retry_after = _retry_after(headers)
            elif status >= 500:
                att.outcome = "5xx"
            else:
                att.outcome = "ok" if status < 300 else "final_4xx"
                res.status, res.body, res.replayed = status, body, att.replayed
                return res

        if att.outcome == "409":
            res.conflicts += 1
            if res.conflicts >= max_conflicts:
                res.gave_up = "max_conflicts"
                return res
            wait = att.retry_after + rng.uniform(
                0, min(cap, base * 2 ** (res.conflicts - 1)))
        else:
            res.failures += 1
            if res.failures >= max_failures:
                res.gave_up = "max_failures"
                return res
            wait = rng.uniform(0, min(cap, base * 2 ** (res.failures - 1)))
        if clock() + wait >= end:
            res.gave_up = "deadline"
            return res
        att.sleep = wait
        sleep(wait)


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser(description="one fake purchase with retries")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--amount", type=int, default=1000)
    ap.add_argument("--customer", default="cus_demo")
    ap.add_argument("--key")
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--plan", help="X-Chaos-Plan (server needs CHAOS_HEADER=1)")
    a = ap.parse_args()
    r = charge("127.0.0.1", a.port, a.amount, a.customer, key=a.key, seed=a.seed,
               extra_headers={"X-Chaos-Plan": a.plan} if a.plan else None)
    for at in r.attempts:
        print(at.line())
    print(r.accounting())
    print(r.body.decode("utf-8") if r.body else "")
