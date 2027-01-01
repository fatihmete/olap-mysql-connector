#!/usr/bin/env bash
# Regenerates patches/ from the current tree: everything in this repository that differs from
# plugin/trino-mysql of the Trino release named in patches/BASE_VERSION.
#
# Usage: scripts/make-patches.sh [path-to-trino-checkout]
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
base_version="$(cat "$root/patches/BASE_VERSION")"
trino="${1:-$root/.work/trino}"
upstream="$trino/plugin/trino-mysql"

if [[ "$(git -C "$trino" describe --tags --exact-match 2>/dev/null || true)" != "$base_version" ]]; then
    echo "error: $trino is not a checkout of Trino tag $base_version" >&2
    exit 1
fi

rm -f "$root"/patches/*.patch "$root/patches/removed-files.txt"

# Upstream files changed in place. Paths in the patch are relative to the module root.
number=1
while IFS= read -r file; do
    relative="${file#"$upstream"/}"
    [[ -f "$root/$relative" ]] || continue
    if ! diff -q "$file" "$root/$relative" >/dev/null; then
        name="$(printf '%04d' "$number")-$(echo "$relative" | tr '/' '-' | sed 's/\.[a-z]*$//').patch"
        diff -u --label "a/$relative" --label "b/$relative" "$file" "$root/$relative" > "$root/patches/$name" || true
        number=$((number + 1))
    fi
done < <(find "$upstream/pom.xml" "$upstream/src/main" -type f | sort)

# Upstream main sources that this module does not carry.
while IFS= read -r file; do
    relative="${file#"$upstream"/}"
    [[ -f "$root/$relative" ]] || echo "$relative"
done < <(find "$upstream/src/main" -type f | sort) > "$root/patches/removed-files.txt"

echo "Patches against Trino $base_version:"
ls -1 "$root/patches"
