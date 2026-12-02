#!/usr/bin/env bash
# Fail unless the bundled .proto is byte-for-byte the contract published in
# RociaDB/rociadb-sdks for the version named in proto/CONTRACT. Not part of the
# published jar.
#
#   ROCIADB_SDKS_DIR=/path/to/rociadb-sdks  compare against a local checkout
#   ROCIADB_SDKS_URL=<base>                 override the raw-content base URL
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
copy="$root/src/main/proto/rocia/v1/rocia.proto"
contract="$(tr -d '[:space:]' < "$root/proto/CONTRACT")"
if [[ ! "$contract" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "proto/CONTRACT must hold a version like 1.0.0, got: '$contract'" >&2
  exit 1
fi
path="proto/v${contract}/rocia.proto"

if [[ -n "${ROCIADB_SDKS_DIR:-}" ]]; then
  published="$ROCIADB_SDKS_DIR/$path"
else
  published="$(mktemp)"
  trap 'rm -f "$published"' EXIT
  base="${ROCIADB_SDKS_URL:-https://raw.githubusercontent.com/RociaDB/rociadb-sdks/main}"
  curl -fsSL --retry 3 "$base/$path" -o "$published"
fi

if cmp -s "$published" "$copy"; then
  echo "src/main/proto/rocia/v1/rocia.proto matches the published rocia-db $contract contract"
else
  echo "src/main/proto/rocia/v1/rocia.proto differs from rociadb-sdks/$path:" >&2
  diff -u "$published" "$copy" >&2 || true
  exit 1
fi
