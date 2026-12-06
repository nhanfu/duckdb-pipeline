#!/bin/bash
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
DNODE=$ROOT/zig-out/bin/duck-node
PORT=9520; TOK=odoo20tok; DB=duck_odoo20
PQ() { sudo -n -u postgres psql -d $DB -Atq -F "$(printf "\t")" -v ON_ERROR_STOP=1 -c "$1"; }
NQ() { "$DNODE" query $PORT $TOK "SET search_path = 'public,main'; $1" 2>&1; }
now() { date +%s.%N; }
med() { for i in 1 2 3; do s=$(now); "$@" >/dev/null 2>&1; e=$(now); echo "$e - $s" | bc; done | sort -n | sed -n 2p; }
run() {
  name=$1; sql=$2
  pg=$(med PQ "$sql"); nd=$(med NQ "$sql")
  pgo=$(PQ "$sql" | md5sum | cut -c1-8); ndo=$(NQ "$sql" | md5sum | cut -c1-8)
  ok=$([ "$pgo" = "$ndo" ] && echo khop || echo LECH)
  printf '%-34s | PG %8.3fs | node %8.3fs | nhanh hơn %5.1fx | %s\n' "$name" "$pg" "$nd" "$(echo "$pg / $nd" | bc -l)" "$ok"
}
run "Q1 doanh thu theo tháng" "$(sed '/^--/d' $ROOT/test/odoo/reports/r1_doanh_thu_thang.sql)"
run "Q2 công nợ phải thu" "$(sed '/^--/d' $ROOT/test/odoo/reports/r2_cong_no_phai_thu.sql)"
run "Q3 bất biến kế toán" "$(sed '/^--/d' $ROOT/test/odoo/reports/r3_bat_bien_nghiep_vu.sql)"
run "Q4 top 20 khách theo doanh thu" "SELECT partner_id, round(sum(amount_total),2) s, count(*) FROM sale_order WHERE state IN ('sale','done') GROUP BY 1 ORDER BY 2 DESC LIMIT 20"
run "Q5 lọc chọn lọc (1 khách, 1 năm)" "SELECT count(*), round(sum(amount_total),2) FROM sale_order WHERE partner_id = 150 AND date_order >= '2026-01-01' AND date_order < '2027-01-01'"
run "Q6 join dòng hàng với sản phẩm" "SELECT p.default_code, count(*), round(sum(l.price_subtotal),2) FROM sale_order_line l JOIN product_product p ON p.id = l.product_id WHERE l.display_type IS NULL GROUP BY 1 ORDER BY 3 DESC LIMIT 10"
run "Q7 tra cứu một đơn theo id" "SELECT id, name, amount_total FROM sale_order WHERE id = 150000"
run "Q8 hóa đơn theo tháng (ghi sổ)" "SELECT date_trunc('month', invoice_date) m, count(*), round(sum(amount_total),2) FROM account_move WHERE move_type='out_invoice' AND state='posted' GROUP BY 1 ORDER BY 1"
