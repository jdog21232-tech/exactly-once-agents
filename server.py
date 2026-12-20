"""Fake charge API: POST /charge with an Idempotency-Key (stdlib only).

Loopback only (127.0.0.1). Fake charges, no keys, no real payments.

Request flow (see README.md):
  0. Validate header + body -> 400. Never stored, so a corrected retry with
     the same key still works.
  1. Phase 1 store.begin(): new / takeover -> continue; complete -> replay
     (Idempotent-Replayed: true, byte-identical); hash differs -> 422;
     live lease -> 409 + Retry-After.
  2. Work (chaos "midway" hook point; nothing durable written here).
  3. Phase 2 store.finish(): charge + key complete in one fenced tx.
  4. Send response (chaos "after_commit" hook point).

Run:  python3 server.py [--port 8000] [--db charges.db]
Env:  LEASE_SECONDS (default 5), EOC_SQLITE_SYNC (FULL default | NORMAL),
      CHAOS_SEED=<int> (seeded chaos), CHAOS_HEADER=1 (accept X-Chaos-Plan;
      demo affordance only)
"""

import argparse
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from store import DEFAULT_LEASE_SECONDS, Store, canonical_json, request_hash

HOST = "127.0.0.1"
MAX_BODY = 4096
MAX_KEY_LEN = 255
MAX_CUSTOMER_LEN = 100
CHARGE_PATH = "/charge"
DROP = "drop"  # a chaos hook returns this to close the socket with no reply


class SimulatedCrash(Exception):
    """Raised by chaos to model the process dying after Phase 1. The server
    answers 500 but deliberately does NOT release the lease: a dead process
    cannot clean up, so lease expiry + takeover is the recovery path."""


class NoChaos(object):
    """Chaos hook points. Phase 2: all no-ops. Phase 3 (chaos.py) fills them.

    before_processing -> failure mode (a): return DROP to close before work.
    midway            -> failure mode (b): raise to fail after Phase 1.
    after_commit      -> failure mode (c): return DROP to lose the reply.
    """

    def before_processing(self, key, headers):
        return None

    def midway(self, key, headers):
        return None

    def after_commit(self, key, headers):
        return None


class ValidationError(Exception):
    def __init__(self, error, message):
        Exception.__init__(self, message)
        self.error = error
        self.message = message


def validate_key(raw):
    if raw is None or raw == "":
        raise ValidationError("missing_idempotency_key",
                              "Idempotency-Key header is required")
    if len(raw) > MAX_KEY_LEN or not all(0x21 <= ord(c) <= 0x7E for c in raw):
        raise ValidationError("invalid_idempotency_key",
                              "Idempotency-Key must be 1-255 visible ASCII chars")
    return raw


def validate_body(raw_bytes):
    """Return the canonical validated body dict or raise ValidationError.

    amount: positive int in cents (bool and float rejected, so 100 and 100.0
    can never hash differently for 'the same' charge). customer: non-empty
    string. No other fields.
    """
    try:
        body = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise ValidationError("invalid_json", "body must be a JSON object")
    if not isinstance(body, dict):
        raise ValidationError("invalid_json", "body must be a JSON object")
    extra = set(body) - {"amount", "customer"}
    if extra:
        raise ValidationError("unknown_field",
                              "unknown field(s): %s" % ", ".join(sorted(extra)))
    amount = body.get("amount")
    if isinstance(amount, bool) or not isinstance(amount, int) or amount <= 0:
        raise ValidationError("invalid_amount",
                              "amount must be a positive integer number of cents")
    customer = body.get("customer")
    if not isinstance(customer, str) or not customer.strip() \
            or len(customer) > MAX_CUSTOMER_LEN:
        raise ValidationError("invalid_customer",
                              "customer must be a non-empty string (max 100)")
    return {"amount": amount, "customer": customer}


class ChargeHandler(BaseHTTPRequestHandler):
    server_version = "exactly-once-checkout/0.2"

    # Deterministic headers: we never send Server/Date, so a replay can be
    # byte-identical to the original apart from Idempotent-Replayed.
    def _send(self, code, body_json, extra_headers=()):
        payload = body_json.encode("utf-8")
        self.send_response_only(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        for name, value in extra_headers:
            self.send_header(name, value)
        try:
            self.end_headers()
            self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError):
            # The client gave up (timeout) before we answered. Whatever we
            # committed stays committed; its retry gets the replay.
            self.close_connection = True
            return
        self.log_request(code)

    def _error(self, code, error, message, extra_headers=()):
        self._send(code, canonical_json({"error": error, "message": message}),
                   extra_headers)

    def _drop(self):
        """Close the socket without any reply (chaos only)."""
        self.close_connection = True
        try:
            self.connection.shutdown(2)
        except OSError:
            pass

    def log_message(self, fmt, *args):
        if self.server.verbose:
            sys.stderr.write("%s - %s\n" % (self.address_string(), fmt % args))

    def do_GET(self):
        self._error(404, "not_found", "only POST /charge exists")

    def do_POST(self):
        if self.path != CHARGE_PATH:
            self._error(404, "not_found", "only POST /charge exists")
            return
        store = self.server.store
        chaos = self.server.chaos

        # 0. validation (never stored)
        try:
            length = int(self.headers.get("Content-Length", ""))
        except ValueError:
            self._error(411, "length_required", "Content-Length is required")
            return
        if length < 0 or length > MAX_BODY:
            self._error(413, "too_large", "body too large")
            return
        raw = self.rfile.read(length)
        try:
            key = validate_key(self.headers.get("Idempotency-Key"))
            body = validate_body(raw)
        except ValidationError as exc:
            self._error(400, exc.error, exc.message)
            return

        try:
            if chaos.before_processing(key, self.headers) == DROP:
                self._drop()
                return
        except ValueError as exc:  # bad X-Chaos-Plan (demo affordance)
            self._error(400, "invalid_chaos_plan", str(exc))
            return

        # 1. Phase 1
        outcome = store.begin(key, request_hash("POST", CHARGE_PATH, body))
        if outcome.kind == "mismatch":
            self._error(422, "idempotency_key_reused",
                        "this Idempotency-Key was used with a different request")
            return
        if outcome.kind == "replay":
            # A replayed reply can be lost too (failure mode c on a retry),
            # so the after_commit hook point covers this path as well.
            if chaos.after_commit(key, self.headers) == DROP:
                self._drop()
                return
            self._send(outcome.code, outcome.body, [("Idempotent-Replayed", "true")])
            return
        if outcome.kind == "in_flight":
            self._error(409, "request_in_progress",
                        "a request with this Idempotency-Key is in progress",
                        [("Retry-After", str(outcome.retry_after))])
            return

        # 2. work. Nothing durable is written here, so the recovery point is
        #    "Phase 1 done, no side effects":
        #    - SimulatedCrash (chaos fail_midway): no release; expiry decides.
        #    - any other HANDLED exception: release the lease now (fence-
        #      checked) so the next retry takes over at once (CP2 Q2).
        try:
            chaos.midway(key, self.headers)
            self.server.work(key, body)
        except SimulatedCrash:
            self._error(500, "internal_error", "crashed midway; safe to retry")
            return
        except Exception:
            store.release(outcome.rowid, outcome.fence)
            self._error(500, "internal_error", "failed midway; safe to retry")
            return

        # 3. Phase 2
        def build_response(charge_id, created):
            return 201, {"id": "ch_%06d" % charge_id, "object": "charge",
                         "amount": body["amount"], "customer": body["customer"],
                         "created": created}

        # An error inside Phase 2 is ambiguous (did COMMIT land?): no release,
        # the connection closes with no reply and lease expiry decides.
        done = store.finish(outcome.rowid, outcome.fence, key, body["amount"],
                            body["customer"], build_response)
        if chaos.after_commit(key, self.headers) == DROP:
            self._drop()
            return

        # 4. respond
        if done.kind == "created":
            self._send(done.code, done.body)
        elif done.kind == "replay":
            self._send(done.code, done.body, [("Idempotent-Replayed", "true")])
        else:  # fenced out while the new lease holder is still working
            self._error(409, "request_in_progress",
                        "a request with this Idempotency-Key is in progress",
                        [("Retry-After", str(done.retry_after))])


class ChargeServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, db_path, port=0, lease_seconds=None, chaos=None,
                 verbose=False, clock=None):
        if lease_seconds is None:
            lease_seconds = float(os.environ.get("LEASE_SECONDS",
                                                 DEFAULT_LEASE_SECONDS))
        kwargs = {"lease_seconds": lease_seconds}
        if clock is not None:
            kwargs["clock"] = clock
        self.store = Store(db_path, **kwargs)
        self.chaos = chaos or NoChaos()
        self.verbose = verbose
        ThreadingHTTPServer.__init__(self, (HOST, port), ChargeHandler)

    def work(self, key, body):
        """The fake 'call the card network' step. A no-op; tests override it
        to raise a handled error."""
        return None

    @property
    def url(self):
        return "http://%s:%d" % self.server_address


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--db", default="charges.db")
    args = ap.parse_args(argv)
    chaos = None
    seed = os.environ.get("CHAOS_SEED")
    allow_header = os.environ.get("CHAOS_HEADER") == "1"
    if seed is not None or allow_header:
        from chaos import Chaos
        chaos = Chaos(seed=int(seed) if seed is not None else None,
                      allow_header=allow_header)
    srv = ChargeServer(args.db, port=args.port, verbose=True, chaos=chaos)
    print("listening on %s (lease %.1fs, sync %s, chaos %s, db %s)"
          % (srv.url, srv.store.lease_seconds, srv.store.synchronous,
             "off" if chaos is None else "seed=%s header=%s" % (seed, allow_header),
             args.db))
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()


if __name__ == "__main__":
    main()
