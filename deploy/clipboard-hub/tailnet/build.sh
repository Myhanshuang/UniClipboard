#!/bin/sh
# Run from the Unic checkout root. The module cache is read-only input.
set -eu
out=${1:?output binary path required}
go mod download github.com/tailscale/tailcat
src="$(go list -m -f '{{.Dir}}' github.com/tailscale/tailcat)/tailcat.go"
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
cp -R "$(dirname "$src")" "$stage/tailcat"
chmod -R u+w "$stage/tailcat"
patch --fuzz=0 "$stage/tailcat/tailcat.go" < deploy/clipboard-hub/tailnet/advertise.patch
cp go.mod "$stage/hub.mod"
cp go.sum "$stage/hub.sum"
go mod edit -modfile="$stage/hub.mod" -replace="github.com/tailscale/tailcat=$stage/tailcat"
CGO_ENABLED=0 go build -trimpath -modfile="$stage/hub.mod" -ldflags='-s -w' -o "$out" ./app/service/cmd/unicd
