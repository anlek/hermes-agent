#!/bin/sh
# Merge NousResearch/hermes-agent main into the anlek/hermes-agent fork's main,
# but only when the Talk to Helix gateway tests still pass afterwards.
#
# Why this exists: the Talk to Helix route (POST /v1/platform-turns/matrix) is a
# Studio-local feature. `hermes update` on a checkout of the upstream repo does
# `git reset --hard origin/main` when history diverges, which silently deleted
# the feature three times (2026-08-03, 2026-08-19, 2026-09-22). The Studio's
# origin is therefore the fork; upstream only reaches main through this script,
# and only with the feature's tests green. A failed merge changes nothing.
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

# test_trusted_matrix_current_gateway.py is omitted: it needs mautrix, which macOS
# installs do not ship; run it by hand with a scratch mautrix when touching the seam.
TESTS="tests/gateway/test_trusted_matrix_turn.py \
tests/gateway/test_matrix.py \
tests/gateway/test_api_server.py \
tests/tools/test_tts_command_providers.py"

# OK is silent on stdout (Hermes cron --no-agent delivers stdout only when non-empty),
# so only failures reach the Matrix room. Every run is recorded in STATUS_FILE and stderr.
status() { printf '%s %s %s\n' "$(date '+%Y-%m-%dT%H:%M:%S')" "$1" "$2" > "$STATUS_FILE"; echo "$LOG_TAG: $1 $2" >&2; }
fail() { status FAILED "$1"; echo "hermes fork sync FAILED: $1"; exit 1; }
# After the merge is committed: drop it. Git makes the same one again, and a kept one stops every later run,
# even once the cause is fixed on the fork's main (2026-12-23 to 25).
fail_merged() { git checkout --quiet -B fork-sync "$FORK_REMOTE/main" || fail "$1 (and fork-sync could not be reset)"; fail "$1"; }

# The fork lets the Matrix extras install on macOS, by editing the platform marker on the very lines that
# carry upstream's version pins, so every bump of those pins conflicts (2026-12-19). Replay that edit on
# upstream's side, merge again, and rebuild uv.lock from upstream's. Anything but version numbers changing
# on those lines is left to a person. Sets $why when it can't; called with ||, so set -e is off in here.
MACOS_MARKERS="/^matrix(-e2ee)? = \\[/,/^\\]/{/python-olm/!s/sys_platform == 'linux'/sys_platform != 'win32'/;}"
fork_edit() { diff "$1" "$2" > "$tmp/diff"; [ $? = 1 ] && sed -nE '/^[<>]/{s/==[0-9][0-9A-Za-z.]*/==N/g;p;}' "$tmp/diff"; }
locked() { awk '/^name = /{n=$3} /^version = "/{if (n != "\"python-olm\"") print n, $3}' "$1"; }
resolve_packaging() {
  tmp=$(mktemp -d) && trap 'rm -rf "$tmp"' EXIT && base=$(git merge-base HEAD MERGE_HEAD) &&
    git show "$base:pyproject.toml" > "$tmp/base" && sed -E "$MACOS_MARKERS" "$tmp/base" > "$tmp/base.mac" &&
    git show MERGE_HEAD:pyproject.toml > "$tmp/up" && sed -E "$MACOS_MARKERS" "$tmp/up" > "$tmp/up.mac" &&
    git show HEAD:pyproject.toml > "$tmp/fork" && cp "$tmp/fork" pyproject.toml &&
    git show MERGE_HEAD:uv.lock > "$tmp/up.lock" && cp "$tmp/up.lock" uv.lock || { why="reading both sides failed"; return 1; }
  git merge-file pyproject.toml "$tmp/base.mac" "$tmp/up.mac" 2>/dev/null || { why="pyproject.toml still conflicts"; return 1; }
  fork_edit "$tmp/base" "$tmp/fork" > "$tmp/edit" && fork_edit "$tmp/up" pyproject.toml > "$tmp/edit.new" &&
    [ -s "$tmp/edit" ] && cmp -s "$tmp/edit" "$tmp/edit.new" || { why="more than version numbers changed next to the fork's edit"; return 1; }
  # Hermes' own uv: another version writes the lock in another format
  uv=$(ls -d "$HOME"/.hermes/tools/uv-*/uv 2>/dev/null | sort -V | tail -1)
  "${uv:-uv}" lock --quiet || { why="uv lock failed"; return 1; }
  locked "$tmp/up.lock" > "$tmp/want" && locked uv.lock > "$tmp/have" &&
    [ -s "$tmp/want" ] && cmp -s "$tmp/want" "$tmp/have" || { why="uv.lock has other package versions than upstream"; return 1; }
  git add pyproject.toml uv.lock &&
    LEFTHOOK=0 git -c user.name="fork-sync" -c user.email="helix@eightstory.com" commit --quiet \
      -m "Merge upstream main $(git rev-parse --short MERGE_HEAD) into fork (Talk to Helix kept)" || { why="commit failed"; return 1; }
}
why=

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
     -m "Merge upstream main $(git rev-parse --short "$UPSTREAM_REMOTE/main") into fork (Talk to Helix kept)"; then
  conflicts=$(git diff --name-only --diff-filter=U | tr '\n' ' ')
  case "$conflicts" in
    "pyproject.toml uv.lock "|"pyproject.toml "|"uv.lock ") resolve_packaging || conflicts="$conflicts(automatic packaging merge failed: $why)" ;;
    *) why=other ;;
  esac
  if [ -n "$why" ]; then
    git reset --quiet --hard   # not merge --abort: it refuses when only one of the packaging files conflicted
    fail "merge conflict with upstream in: $conflicts -- resolve by hand on branch fork-sync, then push $FORK_REMOTE main"
  fi
fi

for f in gateway/trusted_matrix_turn.py scripts/check_talk_to_helix.sh; do
  [ -f "$f" ] || fail_merged "$f missing after merge; feature lost"
done

upstream=$(git rev-parse --short "$UPSTREAM_REMOTE/main")
ulimit -n 10240 2>/dev/null || true   # macOS default 256 fds breaks the api_server tests
if ! scripts/run_tests.sh -j 4 $TESTS > "$TEST_LOG" 2>&1; then
  tail -20 "$TEST_LOG" || true
  fail_merged "Talk to Helix tests failed after merging upstream $upstream; see $TEST_LOG. Fix it in a pull request on the fork's main; the next run tries again"
fi

# LEFTHOOK=0: upstream's pre-push hook checks a contributor's own small change. On a merge it
# judges thousands of upstream lines (size caps, type-checker false positives), takes minutes and
# needs the dev environment; on 2026-12-10 it blocked the sync for a week. The tests above are the gate.
LEFTHOOK=0 git push --quiet "$FORK_REMOTE" fork-sync:main || fail_merged "push to $FORK_REMOTE main failed"
status OK "merged upstream $(git rev-parse --short "$UPSTREAM_REMOTE/main") into fork main $(git rev-parse --short HEAD); run 'hermes update' to deploy"
