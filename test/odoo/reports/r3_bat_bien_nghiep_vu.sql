-- Bất biến nghiệp vụ: số dòng vi phạm. Kết quả đúng là 0 ở mọi nguồn.
SELECT
  (SELECT count(*) FROM (
     SELECT so.id, so.amount_untaxed AS untaxed, sum(sol.price_subtotal) AS lines
     FROM sale_order so JOIN sale_order_line sol ON sol.order_id = so.id AND sol.display_type IS NULL
     GROUP BY so.id, so.amount_untaxed) x
   WHERE abs(untaxed - lines) > 0.02) AS don_lech_tien_hang,
  (SELECT count(*) FROM (
     SELECT move_id, sum(balance) AS b FROM account_move_line GROUP BY move_id) y
   WHERE abs(b) > 0.01) AS but_toan_khong_can,
  (SELECT count(*) FROM account_move WHERE move_type = 'out_invoice' AND state = 'posted') AS so_hoa_don_ghi_so
