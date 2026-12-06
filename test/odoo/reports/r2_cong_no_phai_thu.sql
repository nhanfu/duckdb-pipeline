-- Công nợ phải thu theo nhóm tuổi nợ, mốc tính cố định 2026-12-31.
WITH open_inv AS (
  SELECT am.partner_id AS partner_id,
         DATE '2026-12-31' - am.invoice_date_due AS days_over,
         am.amount_residual AS residual
  FROM account_move am
  WHERE am.move_type = 'out_invoice' AND am.state = 'posted' AND am.amount_residual > 0
),
bucketed AS (
  SELECT partner_id,
         CASE WHEN days_over <= 0 THEN 'current'
              WHEN days_over <= 30 THEN '1-30'
              WHEN days_over <= 60 THEN '31-60'
              ELSE '60+' END AS bucket,
         residual
  FROM open_inv
)
SELECT count(*) AS n,
       round(sum(residual)::numeric, 2) AS total,
       md5(string_agg(concat_ws('|', partner_id, bucket, round(amt::numeric, 2)::text), ';' ORDER BY partner_id, bucket)) AS h
FROM (
  SELECT partner_id, bucket, sum(residual) AS amt, sum(residual) AS residual
  FROM bucketed GROUP BY partner_id, bucket
) g
