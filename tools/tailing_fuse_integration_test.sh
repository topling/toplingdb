#!/usr/bin/env bash
#
# Integration test: RocksDB secondary catch-up on a tailing-fuse mount.
#
# Mounts libfuse's example/passthrough_hp with --tailing-read-timeout=-1
# and runs the standalone TailingFuseIntegrationTest
# (tools/tailing_fuse_integration_test.cc, built by `make auto_all_tests`).
# The primary DB directory (MANIFEST and SSTs) and its WAL directory both
# live on the mount.
#
# The test opens both DBs with memtable_as_log_index = true, which
# KeepCatchUpWithPrimary() requires.  The hard timeout below guards against
# a hung tailing loop.
#
# Requirements: Linux with FUSE (/dev/fuse + fusermount3), and a built
# passthrough_hp from the passthrough-tailing-read-better-log branch.
#
# Usage:
#   tools/tailing_fuse_integration_test.sh
#
# Environment:
#   LIBFUSE_DIR         libfuse checkout        (~/osc/libfuse)
#   PASSTHROUGH_HP      daemon binary
#                       ($LIBFUSE_DIR/build/example/passthrough_hp)
#   IT_BIN              integration test binary (newest one found in the repo)
#   TAILING_TIMEOUTS    space-separated tailing-read-timeout values
#                       (default "-1 100"; TAILING_TIMEOUT_MS overrides)
#   TEST_TIMEOUT        hard timeout, seconds    (120)
#   SKIP_BUILD          1 = require a built binary (0)
#   KEEP_TMP            1 = keep source/mount dirs (0)
set -euo pipefail

REPO_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
LIBFUSE_DIR=${LIBFUSE_DIR:-$HOME/osc/libfuse}
PASSTHROUGH_HP=${PASSTHROUGH_HP:-$LIBFUSE_DIR/build/example/passthrough_hp}
IT_BIN=${IT_BIN:-}
TAILING_TIMEOUTS=${TAILING_TIMEOUTS:-}
if [ -z "$TAILING_TIMEOUTS" ]; then
  TAILING_TIMEOUTS=${TAILING_TIMEOUT_MS:--1 100}
fi
TEST_TIMEOUT=${TEST_TIMEOUT:-120}
SKIP_BUILD=${SKIP_BUILD:-0}
KEEP_TMP=${KEEP_TMP:-0}

die() {
  echo "ERROR: $*" >&2
  exit 1
}

find_it_bin() {
  find "$REPO_DIR" -type f -name tailing_fuse_integration_test -perm -u+x \
    -printf '%T@ %p\n' 2>/dev/null | sort -nr | head -n1 | cut -d' ' -f2-
}

[ -e /dev/fuse ] || die "/dev/fuse is not available (enable FUSE)"
command -v mountpoint >/dev/null 2>&1 || die "mountpoint(1) not found"

if [ "$SKIP_BUILD" = 0 ]; then
  if [ ! -x "$PASSTHROUGH_HP" ]; then
    echo "Building passthrough_hp in $LIBFUSE_DIR ..."
    if [ -d "$LIBFUSE_DIR/build" ]; then
      ninja -C "$LIBFUSE_DIR/build"
    else
      (cd "$LIBFUSE_DIR" && meson setup build && ninja -C build)
    fi
  fi
fi

if [ -z "$IT_BIN" ]; then
  IT_BIN=$(find_it_bin)
fi
if [ -z "$IT_BIN" ] && [ "$SKIP_BUILD" = 0 ]; then
  echo "No tailing_fuse_integration_test binary found; running" \
       "make auto_all_tests (builds all tests) ..."
  (cd "$REPO_DIR" && make auto_all_tests -j"$(nproc)")
  IT_BIN=$(find_it_bin)
fi

[ -x "$PASSTHROUGH_HP" ] || die "missing passthrough_hp: $PASSTHROUGH_HP"
[ -n "$IT_BIN" ] && [ -x "$IT_BIN" ] ||
  die "missing tailing_fuse_integration_test; build with 'make auto_all_tests'"

TMP=""
DAEMON_PID=""
cleanup() {
  if [ -n "$TMP" ] && mountpoint -q "$TMP/mnt" 2>/dev/null; then
    fusermount3 -u "$TMP/mnt" 2>/dev/null ||
      fusermount3 -uz "$TMP/mnt" 2>/dev/null ||
      fusermount -u "$TMP/mnt" 2>/dev/null || true
  fi
  if [ -n "$DAEMON_PID" ]; then
    kill "$DAEMON_PID" 2>/dev/null || true
    wait "$DAEMON_PID" 2>/dev/null || true
  fi
  if [ -n "$TMP" ]; then
    if [ "$KEEP_TMP" = 1 ]; then
      echo "Kept temp dir: $TMP"
    else
      rm -rf "$TMP"
    fi
  fi
}
trap cleanup EXIT

run_case() {
  local timeout_ms=$1
  TMP=$(mktemp -d "${TMPDIR:-/tmp}/tailing-fuse-it.XXXXXX")
  local SRC=$TMP/src
  local MNT=$TMP/mnt
  local DB_DIR=$MNT/db
  local WAL_DIR=$MNT/wal
  mkdir -p "$SRC" "$MNT"

  echo "Mounting $SRC at $MNT (tailing-read-timeout=$timeout_ms) ..."
  "$PASSTHROUGH_HP" --foreground --num-threads=16 \
    --tailing-read-timeout="$timeout_ms" "$SRC" "$MNT" &
  DAEMON_PID=$!

  for _ in $(seq 1 100); do
    mountpoint -q "$MNT" && break
    kill -0 "$DAEMON_PID" 2>/dev/null ||
      die "passthrough_hp exited during mount"
    sleep 0.1
  done
  mountpoint -q "$MNT" || die "mount did not become ready: $MNT"

  mkdir -p "$DB_DIR" "$WAL_DIR"

  echo "Running: $IT_BIN"
  set +e
  TEST_TAILING_FUSE_ROOT="$MNT" \
  LD_LIBRARY_PATH="$REPO_DIR${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
    timeout -k 10 "$TEST_TIMEOUT" \
    "$IT_BIN" --gtest_filter='TailingFuseIntegrationTest.*'
  local rc=$?
  set -e

  if [ "$rc" = 124 ] || [ "$rc" = 137 ]; then
    echo "ERROR: timed out after ${TEST_TIMEOUT}s;" \
         "the tailing loop did not finish" >&2
  fi

  cleanup
  TMP=""
  DAEMON_PID=""
  return "$rc"
}

for timeout_ms in $TAILING_TIMEOUTS; do
  run_case "$timeout_ms" || exit $?
done
