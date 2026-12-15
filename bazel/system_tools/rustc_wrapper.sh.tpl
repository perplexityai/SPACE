#!/bin/sh
set -eu
script_dir="${0%/*}"
rustc_bin="${script_dir}/@@REL_RUSTC@@"
sysroot="${script_dir}/@@REL_SYSROOT@@"
has_sysroot=0
is_compile=0
for arg in "$@"; do
  case "$arg" in
    --sysroot|--sysroot=*) has_sysroot=1 ;;
    --crate-name|--crate-name=*|--test|*.rs) is_compile=1 ;;
  esac
done
if [ "$has_sysroot" -eq 0 ] && [ "$is_compile" -eq 1 ]; then
  exec "$rustc_bin" --sysroot "$sysroot" -C linker-features=-lld -C link-self-contained=-linker "$@"
elif [ "$has_sysroot" -eq 0 ]; then
  exec "$rustc_bin" --sysroot "$sysroot" "$@"
elif [ "$is_compile" -eq 1 ]; then
  exec "$rustc_bin" -C linker-features=-lld -C link-self-contained=-linker "$@"
else
  exec "$rustc_bin" "$@"
fi
