#!/bin/sh
# The installer lives in freightdock/Freightdock now (its README says how to use it). This runs that one with the same
# arguments, so the older line that names this repository still works:
#
#   curl -fsSL https://raw.githubusercontent.com/freightdock/Freightdock/main/install.sh | sudo sh -s -- first
set -eu
url=https://raw.githubusercontent.com/freightdock/Freightdock/main/install.sh
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
if command -v curl >/dev/null; then curl -fsSL -o "$tmp" "$url"
elif command -v wget >/dev/null; then wget -q -O "$tmp" "$url"
else echo "freightdock: needs curl or wget" >&2; exit 1; fi
sh "$tmp" "$@"
