#!/usr/bin/env bash
# lock-race-probe.sh — DoD2 race for the task-file lock with the released
# programs: git-rest v0.51.0, vault-api v0.96.0 and agent-task-executor v0.76.0's
# lock path (two executors, each with its own vault-api and git-rest, on one
# remote). The Job start is the existing test double; the lock path is real.
#
# Meant for a Linux CI runner (Go, git, curl, jq); never run on the Mac.
# Inputs (env): GIT_REST_REF (default v0.51.0), VAULT_API_REF (default v0.96.0),
# WORKDIR (default mktemp -d).

set -euo pipefail

GIT_REST_REF="${GIT_REST_REF:-v0.51.0}"
VAULT_API_REF="${VAULT_API_REF:-v0.96.0}"
WORKDIR="${WORKDIR:-$(mktemp -d)}"
REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$WORKDIR"

log() { echo "== $*"; }
fail() { echo "FAIL: $*" >&2; exit 1; }

# 1. throwaway repository: bare remote + seed + two served clones
git init -q --bare "$WORKDIR/origin.git"
git init -q "$WORKDIR/seed"
git -C "$WORKDIR/seed" config user.email probe@example.com
git -C "$WORKDIR/seed" config user.name probe
git -C "$WORKDIR/seed" checkout -q -b main
mkdir -p "$WORKDIR/seed/25 Tasks" "$WORKDIR/seed/24 Goals"
for i in $(seq -w 1 20); do
  cat > "$WORKDIR/seed/25 Tasks/race-task-$i.md" <<EOF
---
task_identifier: race-task-$i
status: in_progress
phase: execution
assignee: claude
stage: prod
task_type: build-fix
repo: acme/app
---
do the work
EOF
  for side in a b; do
    cat > "$WORKDIR/seed/25 Tasks/race-pr-$side-$i.md" <<EOF
---
task_identifier: race-pr-$side-$i
status: in_progress
phase: execution
assignee: claude
stage: prod
task_type: pr-review
repo: acme/app
---
review the pull request
https://github.com/acme/app/pull/$((100 + 10#$i))
EOF
  done
done
cat > "$WORKDIR/seed/25 Tasks/race-slow-01.md" <<'EOF'
---
task_identifier: race-slow-01
status: in_progress
phase: execution
assignee: claude
stage: prod
task_type: build-fix
repo: acme/app
---
do the work
EOF
git -C "$WORKDIR/seed" add -A
git -C "$WORKDIR/seed" commit -q -m "seed"
git -C "$WORKDIR/seed" remote add origin "$WORKDIR/origin.git"
git -C "$WORKDIR/seed" push -q origin main
git -C "$WORKDIR/origin.git" symbolic-ref HEAD refs/heads/main
for side in A B; do
  git clone -q "$WORKDIR/origin.git" "$WORKDIR/clone-$side"
  git -C "$WORKDIR/clone-$side" config user.email probe@example.com
  git -C "$WORKDIR/clone-$side" config user.name probe
done

# slow push hook: sleeps 35 s once when the marker file exists
cat > "$WORKDIR/origin.git/hooks/pre-receive" <<'EOF'
#!/bin/sh
if [ -f slow-marker ]; then
  rm -f slow-marker
  sleep 35
fi
exit 0
EOF
chmod +x "$WORKDIR/origin.git/hooks/pre-receive"

# 2. build released programs
log "build git-rest @ $GIT_REST_REF"
git clone -q https://github.com/bborbe/git-rest "$WORKDIR/git-rest-src"
git -C "$WORKDIR/git-rest-src" checkout -q "$GIT_REST_REF"
(cd "$WORKDIR/git-rest-src" && go build -o "$WORKDIR/git-rest" .)
log "build vault-api @ $VAULT_API_REF"
git clone -q https://github.com/bborbe/vault-api "$WORKDIR/vault-api-src"
git -C "$WORKDIR/vault-api-src" checkout -q "$VAULT_API_REF"
(cd "$WORKDIR/vault-api-src" && go build -o "$WORKDIR/vault-api" .)

# 3. start two git-rest and two vault-api instances on one remote
GR_A=19090; GR_B=19091; VA_A=19092; VA_B=19093
"$WORKDIR/git-rest" --listen "127.0.0.1:$GR_A" --repo "$WORKDIR/clone-A" \
  --lock-enabled=true --cluster probeA --pull-interval 2s \
  --git-user-name probe --git-user-email probe@example.com \
  > "$WORKDIR/git-rest-a.log" 2>&1 &
GR_A_PID=$!
"$WORKDIR/git-rest" --listen "127.0.0.1:$GR_B" --repo "$WORKDIR/clone-B" \
  --lock-enabled=true --cluster probeB --pull-interval 2s \
  --git-user-name probe --git-user-email probe@example.com \
  > "$WORKDIR/git-rest-b.log" 2>&1 &
GR_B_PID=$!
"$WORKDIR/vault-api" --listen "127.0.0.1:$VA_A" --vault-path "$WORKDIR/clone-A" \
  --vault-name probe --tasks-dir "25 Tasks" --goals-dir "24 Goals" \
  --git-rest-url "http://127.0.0.1:$GR_A" --lock-enabled=true \
  --refresh-interval 2s --changedset-min-interval 0s --stale-after 0 \
  > "$WORKDIR/vault-api-a.log" 2>&1 &
VA_A_PID=$!
"$WORKDIR/vault-api" --listen "127.0.0.1:$VA_B" --vault-path "$WORKDIR/clone-B" \
  --vault-name probe --tasks-dir "25 Tasks" --goals-dir "24 Goals" \
  --git-rest-url "http://127.0.0.1:$GR_B" --lock-enabled=true \
  --refresh-interval 2s --changedset-min-interval 0s --stale-after 0 \
  > "$WORKDIR/vault-api-b.log" 2>&1 &
VA_B_PID=$!
trap 'dump_probe; kill $VA_A_PID $VA_B_PID $GR_A_PID $GR_B_PID 2>/dev/null || true' EXIT

dump_probe() {
  {
    echo "== dump: origin log"
    git -C "$WORKDIR/origin.git" log --oneline -40 2>&1 || true
    echo "== dump: race task files at origin main"
    for f in race-task-01 race-task-02 race-pr-a-01 race-pr-b-01 race-pr-a-02 race-pr-b-02; do
      echo "--- 25 Tasks/$f.md"
      git -C "$WORKDIR/origin.git" show "main:25 Tasks/$f.md" 2>&1 || true
    done
    for name in git-rest-a git-rest-b vault-api-a vault-api-b; do
      echo "== dump: $name.log"
      tail -300 "$WORKDIR/$name.log" 2>&1 || true
    done
  } | tee "$WORKDIR/probe-dump.log" || true
}

for _ in $(seq 1 120); do
  curl -sf "http://127.0.0.1:$VA_A/readiness" >/dev/null 2>&1 \
    && curl -sf "http://127.0.0.1:$VA_B/readiness" >/dev/null 2>&1 && break
  sleep 1
done
curl -sf "http://127.0.0.1:$VA_A/healthz" >/dev/null || fail "vault-api A not healthy"
curl -sf "http://127.0.0.1:$VA_B/healthz" >/dev/null || fail "vault-api B not healthy"
curl -sf "http://127.0.0.1:$GR_A/healthz" >/dev/null || fail "git-rest A not healthy"
curl -sf "http://127.0.0.1:$GR_B/healthz" >/dev/null || fail "git-rest B not healthy"
log "services healthy: git-rest $GR_A/$GR_B (pull 2s), vault-api $VA_A/$VA_B"

# 4. run the executor lock-path race harness
log "run TestLockRealRace + TestLockRealSlowPush"
(cd "$REPO_ROOT" && \
  LOCK_RACE_VAULT_A="http://127.0.0.1:$VA_A" \
  LOCK_RACE_VAULT_B="http://127.0.0.1:$VA_B" \
  LOCK_RACE_BARE="$WORKDIR/origin.git" \
  go test -mod=mod -v -count=1 -timeout 15m ./pkg/handler \
    -run 'TestLockRealRace$')

log "LOCK RACE PROBE PASSED"
