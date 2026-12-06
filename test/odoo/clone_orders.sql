BEGIN;

CREATE TEMP TABLE so_m AS SELECT id AS old_id, nextval(pg_get_serial_sequence('sale_order','id'))::int AS new_id FROM sale_order WHERE id <= __BO__;
CREATE TEMP TABLE sol_m AS SELECT id AS old_id, nextval(pg_get_serial_sequence('sale_order_line','id'))::int AS new_id FROM sale_order_line WHERE order_id <= __BO__;
CREATE TEMP TABLE am_m AS SELECT id AS old_id, nextval(pg_get_serial_sequence('account_move','id'))::int AS new_id FROM account_move WHERE id <= __BM__;
CREATE TEMP TABLE aml_m AS SELECT id AS old_id, nextval(pg_get_serial_sequence('account_move_line','id'))::int AS new_id FROM account_move_line WHERE move_id <= __BM__;

CREATE TEMP TABLE cust AS SELECT id, (row_number() OVER (ORDER BY id) - 1)::int AS idx FROM res_partner WHERE name LIKE 'Khách e2e %';
CREATE TEMP TABLE usr AS SELECT id, (row_number() OVER (ORDER BY id) - 1)::int AS idx FROM res_users WHERE login LIKE 'sales%@duck.e2e';
CREATE TEMP TABLE pmap AS SELECT c1.id AS old_p, c2.id AS new_p FROM cust c1 JOIN cust c2 ON c2.idx = (c1.idx + __K__ * 37) % (SELECT count(*) FROM cust);
CREATE TEMP TABLE umap AS SELECT u1.id AS old_u, u2.id AS new_u FROM usr u1 JOIN usr u2 ON u2.idx = (u1.idx + __K__) % (SELECT count(*) FROM usr);

CREATE TEMP TABLE t_so AS SELECT * FROM sale_order WHERE false;
INSERT INTO t_so SELECT * FROM sale_order WHERE id <= __BO__;
UPDATE t_so t SET
  id = m.new_id,
  name = 'S' || m.new_id,
  partner_id = COALESCE((SELECT new_p FROM pmap WHERE old_p = t.partner_id), t.partner_id),
  partner_invoice_id = COALESCE((SELECT new_p FROM pmap WHERE old_p = t.partner_invoice_id), t.partner_invoice_id),
  partner_shipping_id = COALESCE((SELECT new_p FROM pmap WHERE old_p = t.partner_shipping_id), t.partner_shipping_id),
  user_id = COALESCE((SELECT new_u FROM umap WHERE old_u = t.user_id), t.user_id),
  date_order = t.date_order + make_interval(days => __DELTA__),
  validity_date = t.validity_date + __DELTA__,
  access_token = md5(random()::text),
  create_date = now(), write_date = now()
FROM so_m m
WHERE m.old_id = t.id;

CREATE TEMP TABLE t_sol AS SELECT * FROM sale_order_line WHERE false;
INSERT INTO t_sol SELECT * FROM sale_order_line WHERE order_id <= __BO__;
UPDATE t_sol t SET
  id = sm.new_id,
  order_id = som.new_id,
  salesman_id = so.user_id,
  order_partner_id = so.partner_id,
  create_date = now(), write_date = now()
FROM sol_m sm, so_m som, t_so so
WHERE sm.old_id = t.id AND som.old_id = t.order_id AND so.id = som.new_id;

CREATE TEMP TABLE t_am AS SELECT * FROM account_move WHERE false;
INSERT INTO t_am SELECT * FROM account_move WHERE id <= __BM__;
UPDATE t_am t SET
  id = m.new_id,
  name = 'CLN/' || m.new_id,
  partner_id = COALESCE((SELECT new_p FROM pmap WHERE old_p = t.partner_id), t.partner_id),
  commercial_partner_id = COALESCE((SELECT new_p FROM pmap WHERE old_p = t.commercial_partner_id), t.commercial_partner_id),
  partner_shipping_id = COALESCE((SELECT new_p FROM pmap WHERE old_p = t.partner_shipping_id), t.partner_shipping_id),
  invoice_user_id = COALESCE((SELECT new_u FROM umap WHERE old_u = t.invoice_user_id), t.invoice_user_id),
  invoice_origin = COALESCE((SELECT 'S' || sm.new_id FROM sale_order o JOIN so_m sm ON sm.old_id = o.id WHERE o.name = t.invoice_origin), t.invoice_origin),
  date = t.date + __DELTA__,
  invoice_date = t.invoice_date + __DELTA__,
  invoice_date_due = t.invoice_date_due + __DELTA__,
  delivery_date = t.delivery_date + __DELTA__,
  taxable_supply_date = t.taxable_supply_date + __DELTA__,
  access_token = md5(random()::text),
  secure_sequence_number = NULL,
  inalterable_hash = NULL,
  create_date = now(), write_date = now()
FROM am_m m
WHERE m.old_id = t.id;

CREATE TEMP TABLE t_aml AS SELECT * FROM account_move_line WHERE false;
INSERT INTO t_aml SELECT * FROM account_move_line WHERE move_id <= __BM__;
UPDATE t_aml t SET
  id = ml.new_id,
  move_id = mm.new_id,
  move_name = 'CLN/' || mm.new_id,
  partner_id = COALESCE((SELECT new_p FROM pmap WHERE old_p = t.partner_id), t.partner_id),
  date = t.date + __DELTA__,
  invoice_date = t.invoice_date + __DELTA__,
  date_maturity = t.date_maturity + __DELTA__,
  stock_move_id = NULL,
  purchase_line_id = NULL,
  cogs_origin_id = NULL,
  create_date = now(), write_date = now()
FROM aml_m ml, am_m mm
WHERE ml.old_id = t.id AND mm.old_id = t.move_id;

INSERT INTO sale_order SELECT * FROM t_so;
INSERT INTO sale_order_line SELECT * FROM t_sol;
INSERT INTO account_move SELECT * FROM t_am;
INSERT INTO account_move_line SELECT * FROM t_aml;

INSERT INTO account_tax_sale_order_line_rel (account_tax_id, sale_order_line_id)
  SELECT r.account_tax_id, sm.new_id FROM account_tax_sale_order_line_rel r JOIN sol_m sm ON sm.old_id = r.sale_order_line_id;
INSERT INTO account_move_line_account_tax_rel (account_tax_id, account_move_line_id)
  SELECT r.account_tax_id, ml.new_id FROM account_move_line_account_tax_rel r JOIN aml_m ml ON ml.old_id = r.account_move_line_id;
INSERT INTO sale_order_line_invoice_rel (invoice_line_id, order_line_id)
  SELECT iml.new_id, sml.new_id FROM sale_order_line_invoice_rel r
  JOIN aml_m iml ON iml.old_id = r.invoice_line_id
  JOIN sol_m sml ON sml.old_id = r.order_line_id;

COMMIT;
