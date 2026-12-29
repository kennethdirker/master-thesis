#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "Usage: $0 FILE" >&2
  exit 1
fi

file=$1/cwl-wf/clt/folder.cwl
sed -i 's/^cwlVersion: v1\.0$/cwlVersion: v1.2/' "$file"

if ! grep -Fxq 'id: folder' "$file"; then
  printf 'id: folder\n' >> "$file"
fi

file=$1/cwl-wf/clt/shell.cwl
sed -i 's/^cwlVersion: v1\.0$/cwlVersion: v1.2/' "$file"

if ! grep -Fxq 'id: shell' "$file"; then
  printf 'id: shell\n' >> "$file"
fi

file=$1/cwl-wf/main.cwl
sed -i 's/^cwlVersion: v1\.0$/cwlVersion: v1.2/' "$file"

if ! grep -Fxq 'id: main' "$file"; then
  printf 'id: main\n' >> "$file"
fi