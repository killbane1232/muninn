#!/bin/sh
set -eu
sh scripts/check-rns-release.sh
version=$(tr -d '[:space:]' < RNS_VERSION)
os=$(uname -s | tr '[:upper:]' '[:lower:]')
arch=$(uname -m)
case "$arch" in
    x86_64) arch=amd64 ;;
    aarch64) arch=arm64 ;;
esac
out="dist/muninn-rns_rns-v${version}_${os}_${arch}.tar.gz"
stage=$(mktemp -d dist/package.XXXXXXXX)
trap 'rm -rf "$stage"' EXIT
cp dist/muninn-rns README.md LICENSE RNS_VERSION "$stage/"
cp -R examples/rns "$stage/"
tar -C "$stage" -czf "$out" .
