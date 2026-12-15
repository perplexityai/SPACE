#!/bin/sh
set -eu
script_dir="${0%/*}"
exec "${script_dir}/@@REL_TARGET@@" "$@"
