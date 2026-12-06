-- Doanh thu theo tháng, nhân viên bán hàng và nhóm sản phẩm (đơn đã xác nhận).
SELECT count(*) AS n,
       round(sum(revenue)::numeric, 2) AS total,
       md5(string_agg(concat_ws('|', m, login, cat, orders, round(revenue::numeric, 2)::text), ';' ORDER BY m, login, cat)) AS h
FROM (
  SELECT date_trunc('month', so.date_order)::date::text AS m,
         u.login AS login,
         pc.complete_name AS cat,
         count(DISTINCT so.id) AS orders,
         sum(sol.price_subtotal) AS revenue
  FROM sale_order so
  JOIN sale_order_line sol ON sol.order_id = so.id AND sol.display_type IS NULL
  JOIN res_users u ON u.id = so.user_id
  JOIN product_product pp ON pp.id = sol.product_id
  JOIN product_template pt ON pt.id = pp.product_tmpl_id
  JOIN product_category pc ON pc.id = pt.categ_id
  WHERE so.state IN ('sale', 'done')
  GROUP BY 1, 2, 3
) q
