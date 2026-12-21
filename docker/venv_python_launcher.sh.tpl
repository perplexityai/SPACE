#!/bin/sh
set -eu
RUNFILES_DIR=$(CDPATH="" cd -P "${0%/*}/@@RUNFILES@@" && pwd -P)
export RUNFILES_DIR
exec "$RUNFILES_DIR/@@PYTHON@@" "$@"
