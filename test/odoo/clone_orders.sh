#!/bin/bash
set -eu
DB=duck_odoo20
SQL=$(cd "$(dirname "$0")" && pwd)/clone_orders.sql
C=${COPIES:-1}
P() { sudo -n -u postgres psql -d $DB -Atq -v ON_ERROR_STOP=1 -c "$1"; }
BO=${BO:-$(P "SELECT max(id) FROM sale_order")}
BM=${BM:-$(P "SELECT max(id) FROM account_move")}
START=${START:-1}
echo "base: BO=$BO BM=$BM, bản sao $START..$C"
for k in $(seq $START $C); do
  delta=$(( (k * 37) % 700 ))
  sed -e "s/__K__/$k/g" -e "s/__DELTA__/$delta/g" -e "s/__BO__/$BO/g" -e "s/__BM__/$BM/g" "$SQL" \
    | sudo -n -u postgres psql -d $DB -q -v ON_ERROR_STOP=1 -f - >/dev/null 2>/tmp/clone_err.log \
    || { echo "lỗi ở bản $k:"; cat /tmp/clone_err.log; exit 1; }
  [ $((k % 25)) = 0 ] && echo "xong bản $k"
done
echo "CLONE_DONE copies=$C"
