#!/usr/bin/env python3
"""gitlab-cron-pusher -- fire batches of captured GitLab cron payloads
into GitLab's Redis, speaking the Sidekiq client protocol.

The pusher is an *ephemeral* process (run per batch by a systemd timer,
typically inside a throwaway container): it loads payload templates
captured earlier from the real scheduler (see capture.py), regenerates
the per-fire fields (jid, correlation_id, created_at, enqueued_at),
and LPUSHes the payloads onto their queues. GitLab's own Sidekiq then
executes the jobs exactly as if its built-in scheduler had fired them.

Configuration (environment):
    PUSHER_DIR    directory holding templates/batches/version files
                  (default /work -- the container mount point used by
                  push-batch.sh)
    REDIS_SOCKET  path to GitLab's Redis unix socket
                  (default /redis/redis.socket, ditto)

Usage: push.py <batch> [--dry-run] [--only=job1,job2]
Batch definitions live in batches.json; the a/b/c/poc batches defined
below are the every-minute "wave" batches of a stock GitLab schedule
and can be overridden by batches.json entries of the same name.
"""

import socket, json, time, sys, secrets, os

BASE = os.environ.get("PUSHER_DIR", "/work")
REDIS_SOCKET = os.environ.get("REDIS_SOCKET", "/redis/redis.socket")

BYJOB = {}
with open(os.path.join(BASE, "templates-by-job.json")) as fh:
    for name, e in json.load(fh).items():
        BYJOB[name] = e["payload"]
BATCHES = {}
with open(os.path.join(BASE, "batches.json")) as fh:
    for b, d in json.load(fh).items():
        BATCHES[b] = d["jobs"]
BATCHES.update({
    "a": ["background_operations_worker_ci_database","background_operations_worker_main_database","background_operations_worker_sec_database","background_operations_worker_cell_local_ci_database","background_operations_worker_cell_local_main_database","background_operations_worker_cell_local_sec_database","batched_background_migration_worker_ci_database","batched_background_migration_worker_sec_database","batched_background_migrations_worker"],
    "b": ["batched_git_ref_updates_cleanup_scheduler_worker","loose_foreign_keys_cleanup_worker","loose_foreign_keys_ci_pipelines_builds_cleanup_worker","loose_foreign_keys_merge_request_diff_commit_cleanup_worker","namespaces_process_outdated_namespace_descendants_cron_worker","schedule_merge_request_cleanup_refs_worker","user_status_cleanup_batch_worker","lost_transaction_recovery_worker"],
    "c": ["ci_schedule_unlock_pipelines_in_queue_worker","merge_requests_process_scheduled_merge","concurrency_limit_resume_worker","ci_catalog_resources_process_sync_events_worker"],
    "poc": ["user_status_cleanup_batch_worker"],
})

class Redis:
    def __init__(self, path):
        self.s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.s.connect(path)
        self.f = self.s.makefile("rb")
    def cmd(self, *args):
        out = [("*%d\r\n" % len(args)).encode()]
        for a in args:
            b = a.encode() if isinstance(a, str) else a
            out.append(("$%d\r\n" % len(b)).encode()); out.append(b); out.append(b"\r\n")
        self.s.sendall(b"".join(out))
        return self._read()
    def _read(self):
        line = self.f.readline().rstrip(b"\r\n")
        t, rest = line[:1], line[1:]
        if t == b"+": return rest.decode()
        if t == b"-": raise Exception(rest.decode())
        if t == b":": return int(rest)
        if t == b"$":
            n = int(rest)
            if n == -1: return None
            data = self.f.read(n); self.f.read(2); return data
        if t == b"*":
            n = int(rest)
            if n == -1: return None
            return [self._read() for _ in range(n)]
        raise Exception("bad reply " + repr(line))

def main():
    batch = sys.argv[1]
    dry = "--dry-run" in sys.argv
    only = None
    for a in sys.argv:
        if a.startswith("--only="):
            only = set(a.split("=", 1)[1].split(","))
    expected = open(os.path.join(BASE, "gitlab-version.txt")).read().strip()
    actual = os.environ.get("GITLAB_IMAGE_ACTUAL", "")
    if actual and actual != expected:
        print("WARNING: gitlab image %s != template version %s -- payload templates may be stale, re-capture needed" % (actual, expected))
    if batch not in BATCHES:
        print("ERROR: unknown batch %s" % batch); return 1
    jobs = BATCHES[batch]
    if only is not None:
        jobs = [j for j in jobs if j in only]
    missing = [j for j in jobs if j not in BYJOB]
    if missing:
        print("ERROR: no template for jobs: %s" % ", ".join(missing)); return 1
    r = None if dry else Redis(REDIS_SOCKET)
    now = time.time()
    for job in jobs:
        p = dict(BYJOB[job])
        p["jid"] = secrets.token_hex(12)
        p["correlation_id"] = secrets.token_hex(16)
        p["created_at"] = now
        p["enqueued_at"] = now
        payload = json.dumps(p)
        if dry:
            print("DRY %s (%s) jid=%s" % (job, p["class"], p["jid"]))
        else:
            r.cmd("SADD", "queues", p["queue"])
            r.cmd("LPUSH", "queue:" + p["queue"], payload)
            print("PUSHED %s (%s) jid=%s queue=%s" % (job, p["class"], p["jid"], p["queue"]))
    return 0

sys.exit(main())
