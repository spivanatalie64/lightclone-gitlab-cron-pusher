#!/bin/sh
# gitlab-cron-pusher: fire one batch of captured GitLab cron payloads
# into GitLab's Redis from an ephemeral pusher container.
#
# The pusher speaks the Sidekiq client protocol over GitLab's own Redis
# unix socket, mounted in from the host. No process inside the GitLab
# container is invoked; workers still execute inside GitLab.
#
# Required configuration (environment, e.g. via a systemd
# EnvironmentFile -- see pusher.env.example):
#   REDIS_HOST_DIR   host directory containing GitLab's redis.socket
# Optional:
#   SCHEDULER_DIR    directory holding push.py + templates
#                    (default: this script's directory)
#   GITLAB_CONTAINER name of the GitLab container (default: gitlab)
#   PUSHER_IMAGE     image to run the pusher in
#                    (default: python:3.12-alpine)
#
# NOTE (known limitation of this version): only the batch name is
# forwarded to push.py; extra flags such as --dry-run are NOT passed
# through. Run push.py directly when you need them.
batch="$1"
dir="${SCHEDULER_DIR:-$(cd "$(dirname "$0")" && pwd)}"
: "${REDIS_HOST_DIR:?set REDIS_HOST_DIR to the host directory containing redis.socket}"
container="${GITLAB_CONTAINER:-gitlab}"
image="${PUSHER_IMAGE:-python:3.12-alpine}"
actual=$(docker inspect "$container" --format '{{.Config.Image}}' 2>/dev/null)
expected=$(cat "$dir/gitlab-version.txt")
if [ "$actual" != "$expected" ]; then
  echo "gitlab-cron-pusher WARNING: gitlab image '$actual' != template version '$expected' -- payload templates may be stale, re-capture needed" >&2
fi
exec docker run --rm \
  -v "$REDIS_HOST_DIR":/redis \
  -v "$dir":/work:ro \
  -e GITLAB_IMAGE_ACTUAL="$actual" \
  "$image" python3 /work/push.py "$batch"
