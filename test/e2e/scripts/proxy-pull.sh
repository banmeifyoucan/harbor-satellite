#!/bin/sh
# Pulls one image through the satellite OCI proxy: the manifest by tag, a
# platform manifest when the tag is an index, then every blob it lists.
# Runs inside the satellite container: docker exec -i satellite sh -s -- <repo> <tag>
set -eu

repo="$1"
tag="$2"
proxy="http://127.0.0.1:${PROXY_PORT:-8585}/v2/${repo}"
accept="application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json"
headers="$(mktemp)"
body="$(mktemp)"
trap 'rm -f "$headers" "$body"' EXIT

digests() {
  grep -o '"digest" *: *"sha256:[0-9a-f]*"' "$1" | grep -o 'sha256:[0-9a-f]*'
}

curl -sf -D "$headers" -o "$body" -H "Accept: ${accept}" "${proxy}/manifests/${tag}"
if grep -qiE 'manifest\.list\.v2|image\.index\.v1' "$headers"; then
  child="$(digests "$body" | head -n 1)"
  curl -sf -o "$body" -H "Accept: ${accept}" "${proxy}/manifests/${child}"
fi
for digest in $(digests "$body"); do
  curl -sf -o /dev/null "${proxy}/blobs/${digest}"
done
echo "pulled ${repo}:${tag} through the proxy"
