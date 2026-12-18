#!/bin/sh
# Fetch the platform binary directly. No package manager or install scripts.
set -eu
cd "$(dirname "$0")"
version=1.20261208.1
case "$(uname -s)-$(uname -m)" in
  Darwin-x86_64) platform=darwin-64; digest=95425df515f406bf1d3bb724f5eabb5342c96ab1c06aee78457ef41d94614d38eb61eb1f0f4b856da2688e0126e4b70f639b30923f74a8a8869a0dfcc057b803 ;;
  Darwin-arm64) platform=darwin-arm64; digest=51da85a5e2e9fcbb709357976fc8529ab6567a6dab656d84263d4832e9171194d74be212804ccac9c41cc6def7665d5d2df13bb61b95d1a1219c17728ca291a0 ;;
  Linux-x86_64) platform=linux-64; digest=db8e82802ee17f29935c0e603a7428568d0dc6aed21720caf6a71675b79c08709d9df9aa09c2a4e739ff31a8faaba163966f24ed4c56910702a13ec5fc54eeb8 ;;
  Linux-aarch64|Linux-arm64) platform=linux-arm64; digest=b0a7baa7a3c731a2c9407c0646b7bf8424a125e63b21e0058379c4617e6f5337fff62d74a17c389a9d2de1926ee60e50869b707423e06eb6e18b75edbb57b718 ;;
  *) echo "Unsupported platform" >&2; exit 1 ;;
esac
mkdir -p .bin
tmp=$(mktemp -d .bin/install.XXXXXXXX)
trap 'rm -rf "$tmp"' EXIT
curl -fsSL --retry 3 "https://registry.npmjs.org/@cloudflare/workerd-$platform/-/workerd-$platform-$version.tgz" -o "$tmp/workerd.tgz"
if command -v sha512sum >/dev/null; then
  sum=$(sha512sum "$tmp/workerd.tgz")
else
  sum=$(shasum -a 512 "$tmp/workerd.tgz")
fi
[ "${sum%% *}" = "$digest" ] || { echo "Invalid workerd checksum" >&2; exit 1; }
tar -xzf "$tmp/workerd.tgz" -C "$tmp" package/bin/workerd
chmod 755 "$tmp/package/bin/workerd"
"$tmp/package/bin/workerd" --version
mv "$tmp/package/bin/workerd" .bin/workerd
