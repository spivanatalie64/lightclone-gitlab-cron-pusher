#!/usr/bin/env python3
"""flag.py -- enable/disable GitLab cron jobs at the source.

GitLab's periodic jobs live in Redis hashes named
`cron_job:<queue>:<job_name>`, and the sidekiq-cron poller skips any
job whose hash field `status` is not "enabled". GitLab's own job
initializer loads jobs with a nil status and does not overwrite an
existing enabled/disabled status, so a status set here survives
reconfigures and restarts.

This is the "off switch" half of the replacement: disable a job here,
and the built-in scheduler will never fire it again -- while the
pusher (push.py) fires it externally on the same schedule. Setting it
back to "enabled" restores stock behavior exactly; cron expressions
are never modified by any part of this system.

Usage:
    flag.py <enabled|disabled> <job_name> [job_name ...]

Configuration: REDIS_SOCKET (default /redis/redis.socket).
"""

import os
import socket
import sys

REDIS_SOCKET = os.environ.get("REDIS_SOCKET", "/redis/redis.socket")
QUEUE = os.environ.get("CRON_QUEUE", "default")


class Redis:
    def __init__(self, path):
        self.s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.s.connect(path)
        self.f = self.s.makefile("rb")

    def cmd(self, *args):
        out = [("*%d\r\n" % len(args)).encode()]
        for a in args:
            b = a.encode() if isinstance(a, str) else a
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


def main():
    if len(sys.argv) < 3 or sys.argv[1] not in ("enabled", "disabled"):
        print(__doc__)
        return 2
    status, jobs = sys.argv[1], sys.argv[2:]
    r = Redis(REDIS_SOCKET)
    rc = 0
    for job in jobs:
        key = "cron_job:%s:%s" % (QUEUE, job)
        exists = r.cmd("EXISTS", key)
        if not exists:
            print("NOT FOUND: %s" % job)
            rc = 1
            continue
        r.cmd("HSET", key, "status", status)
        now = r.cmd("HGET", key, "status")
        print("%s -> %s (verified: %s)" % (
            job, status, now.decode() if isinstance(now, bytes) else now))
    return rc


if __name__ == "__main__":
    sys.exit(main())
