#!/bin/sh
# Merge NousResearch/hermes-agent main into the anlek/hermes-agent fork's main,
# but only when the tests of the fork's own changes still pass afterwards.
#
# Why this exists: `hermes update` on a checkout of the upstream repo does
# `git reset --hard origin/main` when history diverges, which silently deleted the
# fork's changes three times (2026-08-03, 2026-08-19, 2026-09-22). The Studio's
# origin is therefore the fork; upstream only reaches main through this script,
# and only with those tests green. A failed merge changes nothing.
#
# Runs from a dedicated worktree so the live gateway checkout is never touched.
set -eu

FORK_REMOTE=${FORK_REMOTE:-origin}
UPSTREAM_REMOTE=${UPSTREAM_REMOTE:-upstream}
UPSTREAM_URL=${UPSTREAM_URL:-https://github.com/NousResearch/hermes-agent.git}
LIVE_CHECKOUT=${LIVE_CHECKOUT:-/Users/hermesagent/code/helix/hermes-agent}
SYNC_WORKTREE=${SYNC_WORKTREE:-/Users/hermesagent/code/helix/hermes-fork-sync}
STATUS_FILE=${STATUS_FILE:-/Users/hermesagent/.hermes/logs/fork-sync.status}
TEST_LOG=${STATUS_FILE%.status}-tests.log
LOG_TAG="fork-sync $(date '+%Y-%m-%d %H:%M:%S')"

# The fork's own changes: Matrix (strict mentions, voice messages, one client per key store, sending
# through the gateway) and the guard that keeps tests out of the live home.
TESTS="tests/gateway/test_matrix.py \
tests/gateway/test_matrix_crypto_store_per_profile.py \
tests/gateway/test_matrix_send_relay.py \
tests/gateway/test_matrix_strict_mentions.py \
tests/plugins/platforms/matrix \
tests/test_live_home_guard.py"

# OK is silent on stdout (Hermes cron --no-agent delivers stdout only when non-empty),
# so only failures reach the Matrix room. Every run is recorded in STATUS_FILE and stderr.
status() { printf '%s %s %s\n' "$(date '+%Y-%m-%dT%H:%M:%S')" "$1" "$2" > "$STATUS_FILE"; echo "$LOG_TAG: $1 $2" >&2; }
fail() { status FAILED "$1"; echo "hermes fork sync FAILED: $1"; exit 1; }
# After the merge is committed: drop it. Git makes the same one again, and a kept one stops every later run,
# even once the cause is fixed on the fork's main (2026-12-23 to 25).
fail_merged() { git checkout --quiet -B fork-sync "$FORK_REMOTE/main" || fail "$1 (and fork-sync could not be reset)"; fail "$1"; }

cd "$LIVE_CHECKOUT"
git remote get-url "$UPSTREAM_REMOTE" >/dev/null 2>&1 || git remote add "$UPSTREAM_REMOTE" "$UPSTREAM_URL"
git fetch --quiet "$FORK_REMOTE" main || fail "fetch $FORK_REMOTE failed"
git fetch --quiet "$UPSTREAM_REMOTE" main || fail "fetch $UPSTREAM_REMOTE failed"

if [ ! -d "$SYNC_WORKTREE" ]; then
  git worktree add --quiet -B fork-sync "$SYNC_WORKTREE" "$FORK_REMOTE/main" || fail "worktree add failed"
fi
cd "$SYNC_WORKTREE"
# Someone's work here would be deleted below, or tested without being pushed, so only start on a clean checkout.
changes=$(git status --porcelain) || fail "git status failed in $SYNC_WORKTREE"
if [ -n "$changes" ] || git rev-parse --quiet --verify MERGE_HEAD >/dev/null ||
   [ "$(git rev-list --count HEAD fork-sync --not "$FORK_REMOTE/main")" != 0 ]; then
  fail "$SYNC_WORKTREE has a merge, commits, edits or extra files in it; finish or remove them first"
fi
git checkout --quiet -B fork-sync "$FORK_REMOTE/main" || fail "checkout of $FORK_REMOTE/main failed"

if git merge-base --is-ancestor "$UPSTREAM_REMOTE/main" HEAD; then
  status OK "fork main already contains upstream main ($(git rev-parse --short "$UPSTREAM_REMOTE/main"))"
  exit 0
fi

if ! git -c user.name="fork-sync" -c user.email="helix@eightstory.com" \
     merge --no-edit --no-ff "$UPSTREAM_REMOTE/main" \
     -m "Merge upstream main $(git rev-parse --short "$UPSTREAM_REMOTE/main") into fork (fork changes kept)"; then
  conflicts=$(git diff --name-only --diff-filter=U | tr '\n' ' ')
  git reset --quiet --hard
  fail "merge conflict with upstream in: $conflicts -- resolve by hand on branch fork-sync, then push $FORK_REMOTE main"
fi

for f in $TESTS; do
  [ -e "$f" ] || fail_merged "$f missing after merge; the fork's change may be lost"
done

upstream=$(git rev-parse --short "$UPSTREAM_REMOTE/main")
ulimit -n 10240 2>/dev/null || true   # macOS allows 256 open files by default, too few for the tests
if ! scripts/run_tests.sh -j 4 $TESTS > "$TEST_LOG" 2>&1; then
  tail -20 "$TEST_LOG" || true
  fail_merged "tests of the fork's changes failed after merging upstream $upstream; see $TEST_LOG. Fix it in a pull request on the fork's main; the next run tries again"
fi

# LEFTHOOK=0: upstream's pre-push hook checks a contributor's own small change. On a merge it
# judges thousands of upstream lines (size caps, type-checker false positives), takes minutes and
# needs the dev environment; on 2026-12-10 it blocked the sync for a week. The tests above are the gate.
LEFTHOOK=0 git push --quiet "$FORK_REMOTE" fork-sync:main || fail_merged "push to $FORK_REMOTE main failed"
status OK "merged upstream $(git rev-parse --short "$UPSTREAM_REMOTE/main") into fork main $(git rev-parse --short HEAD); run 'hermes update' to deploy"
