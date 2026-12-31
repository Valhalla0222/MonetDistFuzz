#!/usr/bin/env bash
set -euo pipefail

export PATH=/usr/bin:/bin
export CC=/usr/bin/gcc
export CXX=/usr/bin/g++

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
SRC="$ROOT/third_party/MonetDB"
BUILD="$ROOT/build_monetdb"
PREFIX="$ROOT/install_monetdb"

mkdir -p "$BUILD" "$PREFIX"

echo "[*] Configuring MonetDB (Assertions=ON, gcov coverage enabled)..."
cmake -S "$SRC" -B "$BUILD" -G Ninja \
  -DCMAKE_INSTALL_PREFIX="$PREFIX" \
  -DPython3_EXECUTABLE=/usr/bin/python3 \
  -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_C_FLAGS_DEBUG="-O1 -g --coverage -Wno-error" \
  -DCMAKE_CXX_FLAGS_DEBUG="-O1 -g --coverage -Wno-error" \
  -DCMAKE_C_FLAGS="-O1 -g --coverage -Wno-error" \
  -DCMAKE_CXX_FLAGS="-O1 -g --coverage -Wno-error" \
  -DCMAKE_EXE_LINKER_FLAGS="--coverage" \
  -DCMAKE_SHARED_LINKER_FLAGS="--coverage" \
  -DCMAKE_MODULE_LINKER_FLAGS="--coverage" \
  -DASSERT=ON \
  -DSTRICT=OFF \
  -DTESTING=OFF \
  -DODBC=OFF \
  -DGEOM=OFF \
  -DFITS=OFF \
  -DNETCDF=OFF \
  -DSHP=OFF \
  -DWITH_CURL=OFF \
  -DWITH_PROJ=OFF \
  -DWITH_HTSLIB=OFF \
  -DWITH_VALGRIND=OFF \
  -DWITH_CMOCKA=OFF \
  -DWITH_SNAPPY=OFF \
  -DWITH_BROTLI=OFF \
  -DWITH_LZMA=OFF \
  -DWITH_RTREE=OFF \
  -DCINTEGRATION=OFF \
  -DPY3INTEGRATION=OFF \
  -DRINTEGRATION=OFF

echo "[*] Building MonetDB with Ninja..."
ninja -C "$BUILD" -j 16

echo "[*] Installing MonetDB to $PREFIX..."
ninja -C "$BUILD" install

echo "[+] Build complete! Checking mserver5..."
"$PREFIX/bin/mserver5" --version
