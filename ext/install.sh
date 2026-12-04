#!/bin/sh
# Build và cài duck.so, script extension (cài mới 0.2 và nâng cấp 0.1 -> 0.2). Cần sudo.
# Đổi GUC preload/autostart hoặc nâng cấp duck.so thì phải restart Postgres.
# duckctl: zig build -Doptimize=ReleaseSafe  ->  zig-out/bin/duckctl
set -e
PGC=${PGC:-/usr/lib/postgresql/18/bin/pg_config}
cd "$(dirname "$0")/.."
zig build ext -Doptimize=ReleaseSafe -Dpg_include="$($PGC --includedir-server)"
# ghi ra file tạm rồi đổi tên: ghi đè tại chỗ làm hỏng bản đang được Postgres đang chạy ánh xạ (segfault)
DST="$($PGC --pkglibdir)/duck.so"
sudo cp zig-out/lib/libduck.so "$DST.new"
sudo mv "$DST.new" "$DST"
cat ext/functions.sql ext/functions_0.2.sql src/duck_objects.sql > /tmp/duck--0.2.sql
cat ext/functions_0.2.sql src/duck_objects.sql > /tmp/duck--0.1--0.2.sql
sudo cp /tmp/duck--0.2.sql /tmp/duck--0.1--0.2.sql ext/duck.control "$($PGC --sharedir)/extension/"
