#!/usr/bin/env bash
set -euo pipefail

port=""
pg_isready=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --port)
      port="$2"
      shift 2
      ;;
    --pg-isready)
      pg_isready="$2"
      shift 2
      ;;
    *)
      echo "postgres_healthcheck.sh: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

if [[ -z "${port}" || -z "${pg_isready}" ]]; then
  echo "usage: postgres_healthcheck.sh --port PORT --pg-isready PATH" >&2
  exit 2
fi

exec "${pg_isready}" -h 127.0.0.1 -p "${port}" -U postgres -d postgres -q
