#!/usr/bin/env bash
# Package only project sources, documentation, and recorded verification.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export LC_ALL=C

manifest=verification/archive-manifest.txt
{
    printf '%s\n' .dockerignore Dockerfile README.md compose.yaml compose.5.yaml coverage.out go.mod "$manifest"
    find cmd configs docs internal scripts web -type f \( -name '*.go' -o -name '*.md' -o \
        -name '*.json' -o -name '*.sh' -o -name '*.mjs' -o -name '*.js' -o \
        -name '*.css' -o -name '*.html' -o -name '*.svg' \)
    find experiments -maxdepth 1 -type f \( -name '*.md' -o -name 'summary.csv' \)
    find experiments/raw experiments/plots -type f \( -name '*.json' -o -name '*.json.gz' -o \
        -name '*.svg' -o -name '.gitkeep' \)
    find verification -maxdepth 1 -type f \( -name '*.log' -o -name 'README.md' -o \
        -name 'coverage-functions.txt' \)
} | sort -u > "$manifest"

zip_path="$work/raftkv-final.zip"
zip -q -9 -X "$zip_path" -@ < "$manifest"
unzip -tq "$zip_path"
unzip -Z1 "$zip_path" | sort | cmp - "$manifest"
unzip -q "$zip_path" -d "$work/extracted"
while IFS= read -r path; do
    cmp "$path" "$work/extracted/$path"
done < "$manifest"
mv "$zip_path" raftkv-final.zip
printf 'Verified %s files in %s/raftkv-final.zip\n' "$(wc -l < "$manifest" | tr -d ' ')" "$PWD"
shasum -a 256 raftkv-final.zip
