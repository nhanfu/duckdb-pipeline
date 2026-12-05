#!/bin/bash
set -e
S=${1:-/tmp/claude-1000/s/767749031387/scratchpad}
HERE=$(cd "$(dirname "$0")" && pwd)
sudo -n -u postgres psql -d postgres -q -f "$HERE/gen_pg.sql" >/dev/null
sudo -n -u postgres psql -d duck_bench -Atq -c "COPY sale_line TO STDOUT WITH (FORMAT csv)" > "$S/sale_line.csv"
python3 -I "$HERE/gen_bootstrap_sql.py" "$S/sale_line.csv" "$S/boot_insert_1000.sql" 1000 insert
python3 -I "$HERE/gen_bootstrap_sql.py" "$S/sale_line.csv" "$S/boot_replace_1000.sql" 1000 replace
for m in insert replace; do
  rm -f "$S/b_$m.db"
  /usr/bin/time -f "bootstrap-sql-$m: %e s wall, %M KB maxrss" duckdb -no-agent "$S/b_$m.db" < "$S/boot_${m}_1000.sql" >/dev/null
done
rm -f "$S/b_csv.db"
/usr/bin/time -f "bulk-read_csv-insert: %e s wall, %M KB maxrss" duckdb -no-agent "$S/b_csv.db" -c "CREATE TABLE sale_line (id BIGINT PRIMARY KEY, order_id BIGINT NOT NULL, partner_id BIGINT, name VARCHAR, qty DECIMAL(16,4), price_subtotal DECIMAL(16,2), state VARCHAR, create_date TIMESTAMP, write_date TIMESTAMP, note VARCHAR); INSERT INTO sale_line SELECT * FROM read_csv('$S/sale_line.csv', header=false, columns={'id':'BIGINT','order_id':'BIGINT','partner_id':'BIGINT','name':'VARCHAR','qty':'DECIMAL(16,4)','price_subtotal':'DECIMAL(16,2)','state':'VARCHAR','create_date':'TIMESTAMP','write_date':'TIMESTAMP','note':'VARCHAR'}, nullstr='');" >/dev/null
