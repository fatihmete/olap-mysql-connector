#!/usr/bin/env bash
# Re-creates this module on top of another Trino release and builds it.
#
#   1. fetches plugin/trino-mysql of the given Trino tag,
#   2. replaces the upstream sources carried in this repository (src/main/java/io/trino/plugin/mysql),
#   3. re-applies patches/ (the pom patch and the list of upstream files that are not carried),
#   4. builds the plugin; the files under src/main/java/io/fatihmete are this project's own and are left alone.
#
# Usage: scripts/rebase-on-trino.sh <trino-tag> [--with-tests]
#
# Needs git, patch and a JDK that Trino accepts (JDK 25 or newer with javac). Tests need Docker.
set -euo pipefail

if [[ $# -lt 1 ]]; then
    echo "usage: $0 <trino-tag> [--with-tests]" >&2
    exit 2
fi
tag="$1"
with_tests="${2:-}"

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
base_version="$(cat "$root/patches/BASE_VERSION")"
checkout="$root/.work/trino-$tag"
upstream="$checkout/plugin/trino-mysql"

if [[ ! -d "$checkout/.git" ]]; then
    git clone --quiet --depth 1 --branch "$tag" https://github.com/trinodb/trino.git "$checkout"
fi

echo "==> Replacing upstream sources with Trino $tag"
rm -rf "$root/src/main/java/io/trino/plugin/mysql"
mkdir -p "$root/src/main/java/io/trino/plugin"
cp -r "$upstream/src/main/java/io/trino/plugin/mysql" "$root/src/main/java/io/trino/plugin/"
if [[ -d "$upstream/src/main/resources" ]]; then
    mkdir -p "$root/src/main/resources"
    cp -r "$upstream/src/main/resources/." "$root/src/main/resources/"
fi
cp "$upstream/pom.xml" "$root/pom.xml"
cp "$checkout/mvnw" "$root/mvnw"
rm -rf "$root/.mvn"
cp -r "$checkout/.mvn" "$root/.mvn"

echo "==> Removing upstream files this module does not carry"
while IFS= read -r relative; do
    [[ -z "$relative" ]] || rm -f "$root/$relative"
done < "$root/patches/removed-files.txt"

echo "==> Applying patches"
for patch_file in "$root"/patches/*.patch; do
    echo "    $(basename "$patch_file")"
    # The patches were made against $base_version; the only version-specific context is the release number.
    sed "s/<version>$base_version<\/version>/<version>$tag<\/version>/" "$patch_file" | patch --quiet --forward -p1 -d "$root"
done

echo "==> Building"
cd "$root"
if [[ "$with_tests" == "--with-tests" ]]; then
    ./mvnw -Dair.check.skip-enforcer=true verify
else
    ./mvnw -Dair.check.skip-enforcer=true -DskipTests verify
fi

echo "$tag" > "$root/patches/BASE_VERSION"
"$root/scripts/make-patches.sh" "$checkout"
echo "==> Done: target/olap-mysql-connector-$tag.zip"
