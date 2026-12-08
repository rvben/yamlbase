#!/usr/bin/env bash
# Build the PostgreSQL client (psql and libpq) from the official source release
# into a prefix, for macOS runners that ship only the Command Line Tools.
#
# Usage: scripts/install-psql-macos.sh PREFIX
# The tarball is verified against the pinned SHA-256 before it is unpacked.
# An existing PREFIX/bin/psql of the pinned version is reused as is.
set -euo pipefail

version=18.7
sha256=441dfae4280cae3e0425e5f876f80559fb0731c140f1aae22b3e5a54d0411bfd

prefix=${1:?usage: install-psql-macos.sh PREFIX}
case $prefix in
    /*) ;;
    *) prefix="$PWD/$prefix" ;;
esac

if "$prefix/bin/psql" --version 2>/dev/null | grep -qx "psql (PostgreSQL) $version"; then
    "$prefix/bin/psql" --version
    exit 0
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

tarball="$work/postgresql-$version.tar.bz2"
curl --fail --silent --show-error --location --proto '=https' --tlsv1.2 \
    --output "$tarball" \
    "https://ftp.postgresql.org/pub/source/v$version/postgresql-$version.tar.bz2"
echo "$sha256  $tarball" | shasum -a 256 -c -

tar -xjf "$tarball" -C "$work"
cd "$work/postgresql-$version"
# PostgreSQL generates headers such as nodes/nodetags.h only when its make runs
# at the top level, so the state a calling make exports must not leak in.
unset MAKELEVEL MAKEFLAGS MFLAGS
# The client needs neither ICU nor readline; both would require Homebrew.
./configure --quiet --prefix="$prefix" --without-icu --without-readline
jobs=$(sysctl -n hw.ncpu)
make -s -j "$jobs" -C src/include install
make -s -j "$jobs" -C src/common install
make -s -j "$jobs" -C src/port install
make -s -j "$jobs" -C src/interfaces/libpq install
make -s -j "$jobs" -C src/fe_utils install
make -s -j "$jobs" -C src/bin/psql install

"$prefix/bin/psql" --version
