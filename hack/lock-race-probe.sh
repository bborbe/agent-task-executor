#!/usr/bin/env bash
# lock-race-probe.sh — DoD2 race for the task-file lock with the released
# programs: git-rest v0.51.0, vault-api v0.96.0 (and the lock write-deadline
# fix db54fe64), and agent-task-executor v0.76.0's lock path (two executors,
# each with its own vault-api and git-rest, on one remote). The Job start is
# the existing test double; the lock path is real.
#
# Meant for a Linux CI runner (Go, git, curl, flock); never run on the Mac.
# Inputs (env): GIT_REST_REF, VAULT_API_REF, VAULT_API_FIX_REF, WORKDIR,
# RACE_REMOTE_URL, RACE_BRANCH, GH_TOKEN.
#
# Real GitHub test repo: when RACE_REMOTE_URL is set (e.g.
# https://github.com/bborbe/lock-race-test.git) the race fixture seeds
# RACE_BRANCH there and both git-rest instances push their lock commits to
# that branch; otherwise the race uses a throwaway bare remote. GH_TOKEN, when
# set, authenticates the pushes through git's http extraheader, so the token
# never appears in a URL or log line.

set -euo pipefail

GIT_REST_REF="${GIT_REST_REF:-v0.51.0}"
VAULT_API_REF="${VAULT_API_REF:-v0.97.2}"
VAULT_API_FIX_REF="${VAULT_API_FIX_REF:-db54fe6486aaee7522a723dd4ccd7508426b9b81}"
WORKDIR="${WORKDIR:-$(mktemp -d)}"
REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
RACE_REMOTE_URL="${RACE_REMOTE_URL:-}"
RACE_BRANCH="${RACE_BRANCH:-race-2026-12-27}"
GH_TOKEN="${GH_TOKEN:-}"
mkdir -p "$WORKDIR"
PIDS=()
FIXTURES=()

if [ -n "$GH_TOKEN" ]; then
  export GIT_CONFIG_COUNT=1
  export GIT_CONFIG_KEY_0="http.https://github.com/.extraheader"
  export GIT_CONFIG_VALUE_0="AUTHORIZATION: basic $(printf 'x-access-token:%s' "$GH_TOKEN" | base64 | tr -d '\n')"
fi

log() { echo "== $*"; }
fail() { echo "FAIL: $*" >&2; exit 1; }

# new_fixture <name> <task_id> <repo> <task_type> [body]
new_fixture() {
  local name="$1" task_id="$2" repo="$3" task_type="$4" body="${5:-do the work}"
  local dir="$WORKDIR/$name"
  mkdir -p "$dir"
  git init -q --bare "$dir/origin.git"
  git init -q "$dir/seed"
  git -C "$dir/seed" config user.email probe@example.com
  git -C "$dir/seed" config user.name probe
  git -C "$dir/seed" checkout -q -b main
  mkdir -p "$dir/seed/25 Tasks" "$dir/seed/24 Goals"
  printf -- '---\ntask_identifier: %s\nstatus: in_progress\nphase: execution\nassignee: claude\nstage: prod\ntask_type: %s\nrepo: %s\n---\n%s\n' \
    "$task_id" "$task_type" "$repo" "$body" > "$dir/seed/25 Tasks/$task_id.md"
  git -C "$dir/seed" add -A
  git -C "$dir/seed" commit -q -m seed
  git -C "$dir/seed" remote add origin "$dir/origin.git"
  git -C "$dir/seed" push -q origin main
  git -C "$dir/origin.git" symbolic-ref HEAD refs/heads/main
  for side in A B; do
    git clone -q "$dir/origin.git" "$dir/clone-$side"
    git -C "$dir/clone-$side" config user.email probe@example.com
    git -C "$dir/clone-$side" config user.name probe
  done
  FIXTURES+=("$name")
  FIXTURE_DIR="$dir"
}

# install_hook <fixture dir> <hook file>
install_hook() {
  local dir="$1" hook="$2"
  cp "$hook" "$dir/origin.git/hooks/pre-receive"
  chmod +x "$dir/origin.git/hooks/pre-receive"
}

# start_pair <name> <dir> <grA> <grB> <vaA> <vaB> <vault-api binary>
start_pair() {
  local name="$1" dir="$2" grA="$3" grB="$4" vaA="$5" vaB="$6" vault_bin="$7"
  "$WORKDIR/git-rest" --listen "127.0.0.1:$grA" --repo "$dir/clone-A" \
    --lock-enabled=true --cluster probeA --pull-interval 2s \
    --git-user-name probe --git-user-email probe@example.com \
    > "$WORKDIR/$name-git-rest-a.log" 2>&1 &
  PIDS+=($!)
  "$WORKDIR/git-rest" --listen "127.0.0.1:$grB" --repo "$dir/clone-B" \
    --lock-enabled=true --cluster probeB --pull-interval 2s \
    --git-user-name probe --git-user-email probe@example.com \
    > "$WORKDIR/$name-git-rest-b.log" 2>&1 &
  PIDS+=($!)
  "$vault_bin" --listen "127.0.0.1:$vaA" --vault-path "$dir/clone-A" \
    --vault-name probe --tasks-dir "25 Tasks" --goals-dir "24 Goals" \
    --git-rest-url "http://127.0.0.1:$grA" --lock-enabled=true \
    --refresh-interval 2s --changedset-min-interval 0s --stale-after 0 \
    > "$WORKDIR/$name-vault-api-a.log" 2>&1 &
  PIDS+=($!)
  "$vault_bin" --listen "127.0.0.1:$vaB" --vault-path "$dir/clone-B" \
    --vault-name probe --tasks-dir "25 Tasks" --goals-dir "24 Goals" \
    --git-rest-url "http://127.0.0.1:$grB" --lock-enabled=true \
    --refresh-interval 2s --changedset-min-interval 0s --stale-after 0 \
    > "$WORKDIR/$name-vault-api-b.log" 2>&1 &
  PIDS+=($!)
  for _ in $(seq 1 120); do
    curl -sf "http://127.0.0.1:$vaA/readiness" >/dev/null 2>&1 \
      && curl -sf "http://127.0.0.1:$vaB/readiness" >/dev/null 2>&1 && break
    sleep 1
  done
  curl -sf "http://127.0.0.1:$vaA/healthz" >/dev/null || fail "$name vault-api A not healthy"
  curl -sf "http://127.0.0.1:$vaB/healthz" >/dev/null || fail "$name vault-api B not healthy"
  curl -sf "http://127.0.0.1:$grA/healthz" >/dev/null || fail "$name git-rest A not healthy"
  curl -sf "http://127.0.0.1:$grB/healthz" >/dev/null || fail "$name git-rest B not healthy"
  sleep 3
  log "$name healthy: git-rest $grA/$grB, vault-api $vaA/$vaB"
}

dump_probe() {
  {
    for name in "${FIXTURES[@]}"; do
      if [ -d "$WORKDIR/$name/origin.git" ]; then
        echo "== dump $name: origin log"
        git -C "$WORKDIR/$name/origin.git" log --oneline -40 2>&1 || true
        echo "== dump $name: task files at origin main"
        for f in "$WORKDIR/$name"/seed/25\ Tasks/*.md; do
          base="$(basename "$f")"
          echo "--- 25 Tasks/$base"
          git -C "$WORKDIR/$name/origin.git" show "main:25 Tasks/$base" 2>&1 || true
        done
      else
        echo "== dump $name: real remote $RACE_REMOTE_URL branch $RACE_BRANCH log"
        git -C "$WORKDIR/$name/clone-A" fetch -q origin "$RACE_BRANCH" 2>&1 || true
        git -C "$WORKDIR/$name/clone-A" log --format='%H %s' -80 FETCH_HEAD 2>&1 || true
      fi
      for side in git-rest-a git-rest-b vault-api-a vault-api-b; do
        echo "== dump $name-$side.log"
        tail -150 "$WORKDIR/$name-$side.log" 2>&1 || true
      done
    done
  } | tee "$WORKDIR/probe-dump.log" || true
}
trap 'dump_probe; kill "${PIDS[@]}" 2>/dev/null || true' EXIT

# 1. build the released programs
log "build git-rest @ $GIT_REST_REF"
git clone -q https://github.com/bborbe/git-rest "$WORKDIR/git-rest-src"
git -C "$WORKDIR/git-rest-src" checkout -q "$GIT_REST_REF"
(cd "$WORKDIR/git-rest-src" && go build -o "$WORKDIR/git-rest" .)
log "build vault-api @ $VAULT_API_REF"
git clone -q https://github.com/bborbe/vault-api "$WORKDIR/vault-api-src"
git -C "$WORKDIR/vault-api-src" checkout -q "$VAULT_API_REF"
(cd "$WORKDIR/vault-api-src" && go build -o "$WORKDIR/vault-api-v096" .)
log "build vault-api @ $VAULT_API_FIX_REF"
if ! git -C "$WORKDIR/vault-api-src" checkout -q "$VAULT_API_FIX_REF" 2>/dev/null; then
  git -C "$WORKDIR/vault-api-src" fetch -q origin
  git -C "$WORKDIR/vault-api-src" checkout -q "$VAULT_API_FIX_REF"
fi
(cd "$WORKDIR/vault-api-src" && go build -o "$WORKDIR/vault-api-fix" .)

# 2. race fixture: one repository with 20 same-task files and 20 pairs of
# pr-review files for one pull request each — RACE_REMOTE_URL when set, else
# a throwaway bare remote
RACE="$WORKDIR/race"
mkdir -p "$RACE"
if [ -z "$RACE_REMOTE_URL" ]; then
  git init -q --bare "$RACE/origin.git"
fi
git init -q "$RACE/seed"
git -C "$RACE/seed" config user.email probe@example.com
git -C "$RACE/seed" config user.name probe
git -C "$RACE/seed" checkout -q -b main
mkdir -p "$RACE/seed/25 Tasks" "$RACE/seed/24 Goals"
for i in $(seq -w 1 20); do
  cat > "$RACE/seed/25 Tasks/race-task-$i.md" <<EOF
---
task_identifier: race-task-$i
status: in_progress
phase: execution
assignee: claude
stage: prod
task_type: build-fix
repo: acme/task-$i
---
do the work
EOF
  for side in a b; do
    cat > "$RACE/seed/25 Tasks/race-pr-$side-$i.md" <<EOF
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
git -C "$RACE/seed" add -A
git -C "$RACE/seed" commit -q -m seed
if [ -n "$RACE_REMOTE_URL" ]; then
  # real GitHub test repo: seed RACE_BRANCH there and clone both sides from it
  git -C "$RACE/seed" remote add origin "$RACE_REMOTE_URL"
  git -C "$RACE/seed" push -q --force origin "HEAD:refs/heads/$RACE_BRANCH"
  log "race remote: $RACE_REMOTE_URL branch $RACE_BRANCH"
  for side in A B; do
    git clone -q --branch "$RACE_BRANCH" --single-branch "$RACE_REMOTE_URL" "$RACE/clone-$side"
    git -C "$RACE/clone-$side" config user.email probe@example.com
    git -C "$RACE/clone-$side" config user.name probe
  done
else
  git -C "$RACE/seed" remote add origin "$RACE/origin.git"
  git -C "$RACE/seed" push -q origin main
  git -C "$RACE/origin.git" symbolic-ref HEAD refs/heads/main
  log "race remote: $RACE/origin.git (throwaway bare) branch main"
  for side in A B; do
    git clone -q "$RACE/origin.git" "$RACE/clone-$side"
    git -C "$RACE/clone-$side" config user.email probe@example.com
    git -C "$RACE/clone-$side" config user.name probe
  done
fi
FIXTURES+=(race)
start_pair race "$RACE" 19090 19091 19092 19093 "$WORKDIR/vault-api-v096"

# 2b. old-run repro fixture: the old race test used one shared repo acme/app
# for every build-fix task and returned the cumulative spawn counter, which
# produced the old "started=2" line for two tasks of one pull request.
OLD="$WORKDIR/old-repro"
mkdir -p "$OLD"
git init -q --bare "$OLD/origin.git"
git init -q "$OLD/seed"
git -C "$OLD/seed" config user.email probe@example.com
git -C "$OLD/seed" config user.name probe
git -C "$OLD/seed" checkout -q -b main
mkdir -p "$OLD/seed/25 Tasks" "$OLD/seed/24 Goals"
for i in 01 02; do
  cat > "$OLD/seed/25 Tasks/old-task-$i.md" <<EOF
---
task_identifier: old-task-$i
status: in_progress
phase: execution
assignee: claude
stage: prod
task_type: build-fix
repo: acme/app
---
do the work
EOF
done
for side in a b; do
  cat > "$OLD/seed/25 Tasks/old-pr-$side-01.md" <<EOF
---
task_identifier: old-pr-$side-01
status: in_progress
phase: execution
assignee: claude
stage: prod
task_type: pr-review
repo: acme/app
---
review the pull request
https://github.com/acme/app/pull/101
EOF
done
git -C "$OLD/seed" add -A
git -C "$OLD/seed" commit -q -m seed
git -C "$OLD/seed" remote add origin "$OLD/origin.git"
git -C "$OLD/seed" push -q origin main
git -C "$OLD/origin.git" symbolic-ref HEAD refs/heads/main
for side in A B; do
  git clone -q "$OLD/origin.git" "$OLD/clone-$side"
  git -C "$OLD/clone-$side" config user.email probe@example.com
  git -C "$OLD/clone-$side" config user.name probe
done
FIXTURES+=(old-repro)
start_pair old-repro "$OLD" 19140 19141 19142 19143 "$WORKDIR/vault-api-v096"

# 3. slow (a) without the fix: first push sleeps 35 s
HOOK_SLOW_A="$WORKDIR/hook-slow-a.sh"
cat > "$HOOK_SLOW_A" <<'EOF'
#!/bin/sh
DIR="$(pwd)"
n=$(flock "$DIR/push-count.lock" sh -c 'n=$(cat "$1" 2>/dev/null || echo 0); n=$((n+1)); echo "$n" > "$1"; echo "$n"' sh "$DIR/push-count")
if [ "$n" = "1" ]; then
  sleep 35
fi
exit 0
EOF
chmod +x "$HOOK_SLOW_A"
new_fixture slow-a-without slow-a-01 acme/slow-a build-fix
SLOW_A_WITHOUT="$FIXTURE_DIR"
install_hook "$SLOW_A_WITHOUT" "$HOOK_SLOW_A"
start_pair slow-a-without "$SLOW_A_WITHOUT" 19100 19101 19102 19103 "$WORKDIR/vault-api-v096"

# 4. slow (a) with the vault-api write-deadline fix (db54fe64)
new_fixture slow-a-with slow-a-01 acme/slow-a build-fix
SLOW_A_WITH="$FIXTURE_DIR"
install_hook "$SLOW_A_WITH" "$HOOK_SLOW_A"
start_pair slow-a-with "$SLOW_A_WITH" 19110 19111 19112 19113 "$WORKDIR/vault-api-fix"

# 5. slow (b): two 25 s rejected pushes and a third 20 s accepted push
HOOK_SLOW_B="$WORKDIR/hook-slow-b.sh"
cat > "$HOOK_SLOW_B" <<'EOF'
#!/bin/sh
DIR="$(pwd)"
n=$(flock "$DIR/push-count.lock" sh -c 'n=$(cat "$1" 2>/dev/null || echo 0); n=$((n+1)); echo "$n" > "$1"; echo "$n"' sh "$DIR/push-count")
case "$n" in
  1|2) sleep 25; exit 1 ;;
  3) sleep 20; exit 0 ;;
  *) sleep 1; exit 0 ;;
esac
EOF
chmod +x "$HOOK_SLOW_B"
new_fixture slow-b1 slow-b1-01 acme/slow-b1 build-fix
SLOW_B1="$FIXTURE_DIR"
install_hook "$SLOW_B1" "$HOOK_SLOW_B"
start_pair slow-b1 "$SLOW_B1" 19120 19121 19122 19123 "$WORKDIR/vault-api-v096"
new_fixture slow-b2 slow-b2-01 acme/slow-b2 build-fix
SLOW_B2="$FIXTURE_DIR"
install_hook "$SLOW_B2" "$HOOK_SLOW_B"
start_pair slow-b2 "$SLOW_B2" 19130 19131 19132 19133 "$WORKDIR/vault-api-v096"

# 6. run the executor lock-path harness against the real services
log "dev vault-api host: https://vault-api-openclaw.dev.nuke.benjamin-borbe.de (nuke dev deployed versions: vault-api v0.97.2, git-rest v0.51.0); harness local vault-api URL: http://127.0.0.1:19092"
log "run race + slow tests"
(cd "$REPO_ROOT" && \
  LOCK_RACE_VAULT_A="http://127.0.0.1:19092" \
  LOCK_RACE_VAULT_B="http://127.0.0.1:19093" \
  LOCK_OLD_REPRO_VAULT_A="http://127.0.0.1:19142" \
  LOCK_OLD_REPRO_VAULT_B="http://127.0.0.1:19143" \
  LOCK_SLOW_A_WITHOUT_VAULT_A="http://127.0.0.1:19102" \
  LOCK_SLOW_A_WITHOUT_VAULT_B="http://127.0.0.1:19103" \
  LOCK_SLOW_A_WITHOUT_TASK="slow-a-01" \
  LOCK_SLOW_A_WITH_VAULT_A="http://127.0.0.1:19112" \
  LOCK_SLOW_A_WITH_VAULT_B="http://127.0.0.1:19113" \
  LOCK_SLOW_A_WITH_TASK="slow-a-01" \
  LOCK_SLOW_B1_VAULT_A="http://127.0.0.1:19122" \
  LOCK_SLOW_B1_VAULT_B="http://127.0.0.1:19123" \
  LOCK_SLOW_B1_TASK="slow-b1-01" \
  LOCK_SLOW_B2_VAULT_A="http://127.0.0.1:19132" \
  LOCK_SLOW_B2_VAULT_B="http://127.0.0.1:19133" \
  LOCK_SLOW_B2_TASK="slow-b2-01" \
  go test -mod=mod -v -count=1 -timeout 20m ./pkg/handler \
    -run 'TestLockRealRace$|TestLockRealOldCounterRepro$|TestLockRealSlowAWithout$|TestLockRealSlowAWith$|TestLockRealSlowBOrphan$|TestLockRealSlowBSecond$' \
    -args -logtostderr)

if [ -n "$RACE_REMOTE_URL" ]; then
  log "race remote probe: $RACE_REMOTE_URL branch $RACE_BRANCH"
  git ls-remote "$RACE_REMOTE_URL" "refs/heads/$RACE_BRANCH" || true
  git -C "$RACE/clone-A" fetch -q origin "$RACE_BRANCH" || true
  echo "== race remote commits on $RACE_BRANCH:"
  git -C "$RACE/clone-A" log --format='%H %s' -80 FETCH_HEAD || true
fi

log "LOCK RACE PROBE PASSED"
