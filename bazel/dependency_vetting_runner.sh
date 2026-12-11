#!/usr/bin/env bash
set -euo pipefail

mode=""
tool=""
cargo_bin=""
rustc_bin=""
manifest=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        --mode)
            mode="$2"
            shift 2
            ;;
        --tool)
            tool="$2"
            shift 2
            ;;
        --cargo)
            cargo_bin="$2"
            shift 2
            ;;
        --rustc)
            rustc_bin="$2"
            shift 2
            ;;
        --manifest)
            manifest="$2"
            shift 2
            ;;
        *)
            echo "Unknown argument: $1" >&2
            exit 2
            ;;
    esac
done

if [[ -z "${mode}" || -z "${tool}" || -z "${cargo_bin}" || -z "${rustc_bin}" || -z "${manifest}" ]]; then
    echo "Usage: $0 --mode <deny|vet> --tool <bin> --cargo <cargo> --rustc <rustc> --manifest <Cargo.toml>" >&2
    exit 2
fi

tool_abs="$(realpath "${tool}")"
cargo_abs="$(realpath "${cargo_bin}")"
rustc_abs="$(realpath "${rustc_bin}")"
workspace_dir="$(cd "$(dirname "${manifest}")" && pwd -P)"

tmp_root="${TEST_TMPDIR:-$(mktemp -d)}"
export HOME="${tmp_root}/home"
export CARGO_HOME="${tmp_root}/cargo-home"
export CARGO_TARGET_DIR="${tmp_root}/target"
export CARGO="${cargo_abs}"
export RUSTC="${rustc_abs}"
PATH="$(dirname "${tool_abs}"):$(dirname "${cargo_abs}"):$(dirname "${rustc_abs}"):${PATH}"
export PATH

mkdir -p "${HOME}" "${CARGO_HOME}" "${CARGO_TARGET_DIR}"

cd "${workspace_dir}"

case "${mode}" in
    deny)
        exec "${tool_abs}" --locked --all-features check advisories licenses sources
        ;;
    vet)
        store_dir="${tmp_root}/supply-chain"
        mkdir -p "${store_dir}"
        cp -L "${workspace_dir}/supply-chain/audits.toml" \
            "${workspace_dir}/supply-chain/config.toml" \
            "${workspace_dir}/supply-chain/imports.lock" \
            "${store_dir}/"
        chmod u+w "${store_dir}"/*
        exec "${tool_abs}" vet --locked \
            --store-path "${store_dir}" \
            --cache-dir "${tmp_root}/cargo-vet-cache"
        ;;
    *)
        echo "Unsupported mode: ${mode}" >&2
        exit 2
        ;;
esac
