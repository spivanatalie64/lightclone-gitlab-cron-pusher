# gitlab-cron-pusher

Replace GitLab's built-in cron scheduler with an external, owned one —
without touching GitLab's configuration, its cron expressions, or a
single job's payload.

## The problem

GitLab CE runs its ~115 periodic jobs from an embedded poller inside
the Sidekiq process. The poller wakes every 30 seconds, scans the
whole cron registry in Redis, and enqueues whatever is due. On a busy
self-hosted instance this produces a standing tax plus a visible
"wave" at minute boundaries: in the reference deployment the run
queue spiked from 2 to 46 at boundaries as the poller's enqueues
landed, and the scheduler could not be tuned, staggered, or observed
from outside the application — because there is no outside: the
scheduler *is* the application.

## The mechanism

Two facts about how GitLab schedules jobs make a clean replacement
possible:

1. **The status flag.** Every periodic job lives in a Redis hash,
   `cron_job:<queue>:<job_name>`. The poller skips any job whose
   `status` field is not `enabled`. GitLab's job initializer loads
   jobs with a nil status and never overwrites an existing
   enabled/disabled value, so setting `status = disabled` (see
   `flag.py`) is a durable off-switch that survives reconfigures and
   restarts — and setting it back to `enabled` restores stock
   behavior exactly. Cron expressions are never modified.

2. **Payloads are just Sidekiq jobs.** A fired cron job is an
   ordinary Sidekiq payload LPUSHed onto its queue. So an external
   process that holds faithful copies of those payloads can fire
   every job itself, speaking the standard Sidekiq client protocol
   over GitLab's Redis unix socket — no code runs inside the GitLab
   container, and workers execute inside GitLab exactly as before.

The pusher holds payload **templates captured from the live
scheduler** (`capture.py` watches the queues across a minute boundary
and records unique payloads). Captures are never reverse-engineered;
a field-by-field diff across captures shows the only varying fields
are `jid`, `created_at`, `enqueued_at` and `correlation_id`, which
`push.py` regenerates on every fire. Deterministic fields such as
`idempotency_key` are replayed as captured.

Fires are driven by **systemd timers** — one per distinct cadence in
the registry (57 timers in the reference deployment), each
`Persistent=true` with randomized jitter, running an ephemeral
container that mounts the Redis socket directory and the pusher
directory read-only, and exits when the batch is pushed. There is no
resident pusher process at all.

## Measured numbers (reference deployment)

From the production cutover this code was taken from:

- **7,394 fires/day** across 114 of 115 registered jobs, on their
  original cron schedules.
- **Pusher cost: ~4–9 CPU-minutes/day total**, zero resident memory
  (ephemeral containers only).
- **Removed:** the poller's registry scans (~2,880/day) and the
  minute-boundary enqueue wave (run queue no longer spikes at
  boundaries; it drains to 0 between fires).
- **Verified:** pushed jobs appear in GitLab's own Sidekiq log as
  `start`/`done` with the pusher's jids; completion counts for a
  sampled minutely job matched the pusher's cadence exactly, with
  zero fires attributable to the built-in scheduler.

## Files

| File | Purpose |
| --- | --- |
| `push.py` | The pusher. Loads templates + batch map, regenerates per-fire fields, LPUSHes payloads. Supports `--dry-run` and `--only=`. |
| `push-batch.sh` | Wrapper: checks the live GitLab image tag against the pinned template version (warns on drift), runs `push.py` in an ephemeral container. |
| `capture.py` | Harvests payload templates from a live instance (read-only `LRANGE` polling). |
| `flag.py` | Sets/verifies the `status` flag on cron jobs — the off-switch and the revert, in one tool. |
| `pusher.env.example` | Configuration: paths and names are environment-driven; nothing instance-specific is hardcoded. |
| `examples/` | Structural examples of the three instance files (`templates-by-job.json`, `batches.json`, `gitlab-version.txt`) and example systemd units. Real captured templates are instance data and are never published (see `.gitignore`). |

## Safety properties

- **Version pinning.** Templates are captured from one GitLab
  version. `push-batch.sh` compares the running image tag against
  `gitlab-version.txt` on every fire and warns on drift; after a
  GitLab upgrade, re-capture templates before trusting the pusher.
- **One-command revert.** Disable the timers and set every job's
  status back to `enabled` with `flag.py`; the built-in scheduler
  resumes on its own. Nothing else was ever changed.
- **Fail-closed batches.** `push.py` refuses to fire a batch if any
  job in it lacks a template.

## Known limitations (as deployed)

- `push-batch.sh` forwards only the batch name; extra flags such as
  `--dry-run` are **not** passed through to `push.py`. Run `push.py`
  directly when you need them. (In the reference deployment this
  once caused a dry-run invocation to fire for real; no harm resulted
  because the affected batches were idempotent housekeeping, but the
  limitation is documented here rather than silently fixed, so this
  repo stays a faithful copy of the verified version.)
- One registered job cannot be owned this way: GitLab's service-ping
  job has a boot-randomized schedule and an instance-generated
  payload. It is left `enabled` under the built-in poller — the one
  job the poller still fires.
- Jobs whose payloads GitLab redacts in its logs must have their
  templates taken from queue captures, not log mining; `capture.py`
  is the reliable source.

## License

Apache-2.0. See `LICENSE`.
