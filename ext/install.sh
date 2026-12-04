#!/bin/sh
# Build và cài duck.so vào Postgres 18. Cần sudo. Đổi bgworker/GUC preload thì phải restart Postgres.
set -e
PGC=${PGC:-/usr/lib/postgresql/18/bin/pg_config}
cd "$(dirname "$0")/.."
zig build ext -Doptimize=ReleaseSafe -Dpg_include="$($PGC --includedir-server)"
sudo cp zig-out/lib/libduck.so "$($PGC --pkglibdir)/duck.so"
cat ext/functions.sql src/duck_objects.sql > /tmp/duck--0.1.sql
sudo cp /tmp/duck--0.1.sql ext/duck.control "$($PGC --sharedir)/extension/"
