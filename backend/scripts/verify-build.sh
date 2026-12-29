#!/usr/bin/env bash
# Fail loudly when the artifact does not match the working tree (T3).
#
# Why: on 2026-12-01 the demo launcher used a jar built at 12:23 while sources
# were edited at 15:14. Every "but I changed it" investigation was invalid.
#
# What "consistent" means here (and what it deliberately does NOT mean):
#
#   The question is *"does this jar contain the current sources?"*, NOT
#   *"is HEAD the same commit the jar was built from?"*.
#
#   Those differ in practice. A commit that only touches wiki/, docs/ or
#   scripts/ moves HEAD but changes nothing the jar is made of. Failing on sha
#   mismatch alone would force a pointless 60-second rebuild after every doc
#   commit, and people would start ignoring the check — which is exactly how a
#   safety net dies.
#
#   So the rule is:
#     * any build input (src/main/** , pom.xml) newer than the jar -> FAIL, always
#     * sha differs but no input changed                        -> WARN, pass
#     * sha differs and inputs changed                          -> FAIL (mtime catches it)
#
# Usage:
#   scripts/verify-build.sh              # strict
#   scripts/verify-build.sh --warn-only  # report but always exit 0
#
# Exit codes: 0 ok / 1 stale / 2 missing stamp
set -uo pipefail
cd "$(dirname "$0")/.."

WARN_ONLY=0
[ "${1:-}" = "--warn-only" ] && WARN_ONLY=1

fail() {
  echo "FAIL: $*" >&2
  [ "$WARN_ONLY" = "1" ] && { echo "(warn-only: not failing the build)"; exit 0; }
  exit 1
}

INFO=target/build-info.properties
[ -f "$INFO" ] || { echo "FAIL: $INFO missing - run scripts/build.sh first" >&2; exit 2; }

SHA_STAMP=$(grep '^git.sha=' "$INFO" | cut -d= -f2)
JAR=$(grep '^jar.path=' "$INFO" | cut -d= -f2)
SHA_NOW=$(git rev-parse --short HEAD 2>/dev/null || echo nogit)

[ -f "$JAR" ] || fail "stamped jar $JAR not found"

echo "stamp sha : $SHA_STAMP"
echo "HEAD sha  : $SHA_NOW"
echo "jar       : $JAR"

# ---- 0. Hard rule: the jar must carry its own stamp ------------------------
# target/build-info.properties is a file next to the jar; it does not travel with
# the jar. The copy inside the jar (BOOT-INF/classes/build-info.properties) is what
# lets a *running process* prove its origin via /actuator/info. If that copy is
# missing or still contains @placeholders@, the artifact is untraceable no matter
# what the side-car file says.
if command -v unzip >/dev/null 2>&1; then
  JAR_STAMP=$(unzip -p "$JAR" BOOT-INF/classes/build-info.properties 2>/dev/null)
  if [ -z "$JAR_STAMP" ]; then
    fail "jar has no BOOT-INF/classes/build-info.properties - it was not built by scripts/build.sh"
  fi
  if echo "$JAR_STAMP" | grep -q '@git\.sha@'; then
    fail "build-info.properties inside the jar was not filtered (placeholder @git.sha@ survived) - check pom.xml <resources>"
  fi
  SHA_IN_JAR=$(echo "$JAR_STAMP" | grep '^build\.git\.sha=' | cut -d= -f2 | tr -d '[:space:]')
  if [ "$SHA_IN_JAR" != "$SHA_STAMP" ]; then
    fail "jar embeds sha=$SHA_IN_JAR but $INFO says sha=$SHA_STAMP - the jar was rebuilt/replaced inconsistently"
  fi
  echo "jar stamp : $SHA_IN_JAR (embedded, readable at runtime via /actuator/info)"
else
  echo "WARN: unzip not available; skipped the embedded build-stamp check" >&2
fi

# ---- 1. Hard rule: no build input may be newer than the jar -----------------
NEWEST_SRC=$(find src/main/java src/main/resources pom.xml -type f -newer "$JAR" 2>/dev/null | head -5)
if [ -n "$NEWEST_SRC" ]; then
  echo "newer than jar:" >&2
  echo "$NEWEST_SRC" | sed 's/^/  /' >&2
  fail "sources changed after the jar was built - rebuild before testing"
fi

# ---- 2. Hard rule: uncommitted build-input changes are never in the jar -----
# git.dirty counts *all* modified files, which a doc edit also trips. Ask git
# specifically about the paths that end up inside the jar.
DIRTY_SRC=$(git status --porcelain -- src/main/java src/main/resources pom.xml 2>/dev/null | head -5)
if [ -n "$DIRTY_SRC" ]; then
  echo "uncommitted build inputs:" >&2
  echo "$DIRTY_SRC" | sed 's/^/  /' >&2
  fail "build inputs have uncommitted changes - the jar cannot be reproduced from any commit"
fi

# ---- 3. Soft rule: HEAD moved, but only on non-build paths ------------------
if [ "$SHA_STAMP" != "$SHA_NOW" ]; then
  CHANGED=$(git diff --name-only "$SHA_STAMP" "$SHA_NOW" 2>/dev/null \
            | grep -E '^(src/main/|pom\.xml)' | head -5)
  if [ -n "$CHANGED" ]; then
    echo "build inputs changed between $SHA_STAMP and $SHA_NOW:" >&2
    echo "$CHANGED" | sed 's/^/  /' >&2
    fail "jar was built from $SHA_STAMP but build inputs changed up to $SHA_NOW - rebuild"
  fi
  echo "WARN: HEAD is $SHA_NOW but the jar was built from $SHA_STAMP;"
  echo "      no build input changed since (docs/scripts/wiki only), so the jar is still valid."
fi

DIRTY=$(grep '^git.dirty=' "$INFO" | cut -d= -f2)
if [ "${DIRTY:-0}" != "0" ]; then
  echo "WARN: build was made from a dirty tree ($DIRTY changed files); artifact is NOT reproducible from $SHA_STAMP alone"
fi

echo "OK: artifact is consistent with the working tree"
