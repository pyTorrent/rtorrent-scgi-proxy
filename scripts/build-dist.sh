#!/usr/bin/env sh
set -eu

cd "$(dirname "$0")/.."
mkdir -p dist

VERSION="${VERSION:-$(git describe --tags --always --dirty 2>/dev/null || date -u +%Y%m%d%H%M%S)}"
GOOS="${GOOS:-linux}"
GOARCH="${GOARCH:-amd64}"
OUT="dist/rtorrent-scgi-proxy-${VERSION}-${GOOS}-${GOARCH}"

CGO_ENABLED=0 GOOS="$GOOS" GOARCH="$GOARCH" go build \
  -trimpath \
  -ldflags="-s -w -X main.version=${VERSION}" \
  -o "$OUT" \
  ./cmd/rtorrent-scgi-proxy

ln -sf "$(basename "$OUT")" "dist/rtorrent-scgi-proxy-${GOOS}-${GOARCH}"
printf '%s\n' "$OUT"
