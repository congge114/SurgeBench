#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
VERSION=${VERSION:-dev}
mkdir -p dist

build() {
    os=$1
    arch=$2
    file=$3
    CGO_ENABLED=0 GOOS="$os" GOARCH="$arch" go build -trimpath \
        -ldflags="-s -w -X main.version=$VERSION" \
        -o "dist/$file" ./cmd/pulsechaos
    printf '%s\n' "dist/$file"
}

build windows amd64 pulsechaos-windows-amd64.exe
build darwin arm64 pulsechaos-darwin-arm64
build darwin amd64 pulsechaos-darwin-amd64
build linux amd64 pulsechaos-linux-amd64
