DROP DATABASE IF EXISTS duck_bench;
CREATE DATABASE duck_bench;
\c duck_bench
CREATE TABLE sale_line (
  id bigint PRIMARY KEY,
  order_id bigint NOT NULL,
  partner_id bigint,
  name text,
  qty numeric(16,4),
  price_subtotal numeric(16,2),
  state varchar(32),
  create_date timestamp,
  write_date timestamp,
  note text
);
INSERT INTO sale_line
SELECT g, (g % 2000000) + 1, (g % 50000) + 1, 'line ' || g,
       (g % 17) + 0.5, round((g % 100000) / 100.0, 2), 'done',
       timestamp '2016-01-01' + (g % 3650) * interval '1 day',
       timestamp '2016-01-01' + (g % 3650) * interval '1 day' + interval '3 hours',
       CASE WHEN g % 5 = 0 THEN NULL ELSE 'note ' || (g % 1000) END
FROM generate_series(1, 5000000) g;
ANALYZE sale_line;
SELECT count(*) FROM sale_line;
