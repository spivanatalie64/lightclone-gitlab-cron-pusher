#!/usr/bin/env python3
"""capture.py -- harvest real cron payloads from a live GitLab.

Sidekiq-cron enqueues each periodic job as a JSON payload on its
queue. This tool watches the queues across one full minute boundary
and records every unique (class, args) payload it sees. Those
captures become the templates the pusher replays: payloads are taken
from the real scheduler, never reverse-engineered, so field-level
fidelity is guaranteed by construction. (In the reference deployment,
a field-by-field diff of captures across two boundaries showed the
only varying fields are jid, created_at, enqueued_at and
correlation_id -- exactly the fields push.py regenerates.)

Run it inside a container with GitLab's Redis socket mounted at
/redis (same arrangement as push-batch.sh), or anywhere that can
reach the socket:

    REDIS_SOCKET=/path/to/redis.socket CAPTURE_OUT=payloads.jsonl \
        python3 capture.py

Capturing is read-only with respect to the queues (LRANGE only);
nothing is enqueued, removed, or modified.
"""

import socket, json, time, os
from collections import Counter

REDIS_SOCKET = os.environ.get("REDIS_SOCKET", "/redis/redis.socket")
CAPTURE_OUT = os.environ.get("CAPTURE_OUT", "payloads.jsonl")
QUEUES = ("queue:default", "queue:mailers")

class Redis:
    def __init__(self, path):
        self.s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.s.connect(path)
        self.f = self.s.makefile("rb")
    def cmd(self, *args):
        out = [("*%d\r\n" % len(args)).encode()]
        for a in args:
            b = str(a).encode()
            out.append(("$%d\r\n" % len(b)).encode())
            out.append(b)
            out.append(b"\r\n")
        self.s.sendall(b"".join(out))
        return self._read()
    def _read(self):
        line = self.f.readline().rstrip(b"\r\n")
        t, rest = line[:1], line[1:]
        if t == b"+":
            return rest.decode()
        if t == b"-":
            raise Exception(rest.decode())
        if t == b":":
            return int(rest)
        if t == b"$":
            n = int(rest)
            if n == -1:
                return None
            data = self.f.read(n)
            self.f.read(2)
            return data
        if t == b"*":
            n = int(rest)
            if n == -1:
                return None
            return [self._read() for _ in range(n)]
        raise Exception("bad reply " + repr(line))

r = Redis(REDIS_SOCKET)
print("PING:", r.cmd("PING"))
seen = {}
now = time.time()
end = (int(now // 60) + 1) * 60 + 10
while time.time() < end:
    for q in QUEUES:
        try:
            items = r.cmd("LRANGE", q, 0, -1) or []
        except Exception:
            items = []
        for raw in items:
            try:
                p = json.loads(raw)
            except Exception:
                continue
            key = (p.get("class"), json.dumps(p.get("args"), sort_keys=True))
            if key not in seen:
                seen[key] = p
    time.sleep(0.2)
with open(CAPTURE_OUT, "w") as fh:
    for p in seen.values():
        fh.write(json.dumps(p) + "\n")
c = Counter(k[0] for k in seen)
print("UNIQUE PAYLOADS:", len(seen))
for cls, n in sorted(c.items()):
    print(" ", cls, n)
