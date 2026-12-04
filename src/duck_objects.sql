-- Đối tượng SQL của hệ thống đồng bộ. Nguồn duy nhất: ext/install.sh ghép vào script extension,
-- test Zig chạy trực tiếp file này.

CREATE TABLE IF NOT EXISTS public._ddl_log (
    id   bigserial PRIMARY KEY,
    ts   timestamptz NOT NULL DEFAULT now(),
    spec jsonb NOT NULL
);

-- Mô tả bảng (cột, kiểu, khóa chính) để node DuckDB dựng lại. Bỏ cột generated vì pgoutput không gửi.
CREATE OR REPLACE FUNCTION duck_table_spec(rel oid) RETURNS jsonb
LANGUAGE sql STABLE AS $$
  SELECT jsonb_build_object(
    'tag', 'CREATE TABLE', 'schema', n.nspname, 'name', c.relname,
    'columns', (SELECT coalesce(jsonb_agg(jsonb_build_object(
                    'name', a.attname, 'type', format_type(a.atttypid, a.atttypmod),
                    'notnull', a.attnotnull) ORDER BY a.attnum), '[]'::jsonb)
                FROM pg_attribute a
                WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''),
    'pk', (SELECT coalesce(jsonb_agg(a.attname ORDER BY k.ord), '[]'::jsonb)
           FROM pg_index i
           CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
           JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
           WHERE i.indrelid = c.oid AND i.indisprimary))
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE c.oid = rel
$$;

-- Bảng không có khóa chính cần REPLICA IDENTITY FULL để update/delete có dữ liệu cũ.
CREATE OR REPLACE FUNCTION duck_fix_replica_identity(rel oid) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_class c WHERE c.oid = rel AND c.relkind IN ('r','p') AND c.relreplident = 'd'
             AND NOT EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary)) THEN
    EXECUTE format('ALTER TABLE %s REPLICA IDENTITY FULL', rel::regclass);
  END IF;
END $$;

CREATE OR REPLACE FUNCTION duck_replicated_tables() RETURNS TABLE(schemaname name, tablename name)
LANGUAGE sql STABLE AS $$
  SELECT p.schemaname, p.tablename FROM pg_publication_tables p
  WHERE p.pubname = 'duck_pub' AND p.tablename <> '_ddl_log'
  ORDER BY 1, 2
$$;

-- Bảng có nằm trong phạm vi replicate (publication duck_pub) không. Event trigger chỉ ghi DDL của bảng trong phạm vi.
CREATE OR REPLACE FUNCTION duck_in_scope(rel oid) RETURNS boolean
LANGUAGE sql STABLE AS $$
  SELECT EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                 JOIN pg_publication_tables p ON p.schemaname = n.nspname AND p.tablename = c.relname
                 WHERE c.oid = rel AND p.pubname = 'duck_pub')
$$;

CREATE OR REPLACE FUNCTION duck_ddl_end() RETURNS event_trigger
LANGUAGE plpgsql AS $$
DECLARE r record; seen oid[] := '{}'; stmt text; relname text;
BEGIN
  FOR r IN SELECT * FROM pg_event_trigger_ddl_commands() LOOP
    CONTINUE WHEN r.schema_name IS NULL AND r.command_tag <> 'CREATE SCHEMA';
    CONTINUE WHEN r.schema_name LIKE 'pg\_temp%' OR r.schema_name = 'pg_catalog';
    IF r.object_type = 'table' AND r.command_tag IN ('CREATE TABLE', 'CREATE TABLE AS', 'SELECT INTO') AND duck_in_scope(r.objid) THEN
      PERFORM duck_fix_replica_identity(r.objid);
      INSERT INTO public._ddl_log(spec) VALUES (duck_table_spec(r.objid));
    ELSIF r.object_type = 'table' AND r.command_tag = 'ALTER TABLE' AND NOT (r.objid = ANY (seen)) AND duck_in_scope(r.objid) THEN
      seen := seen || r.objid;
      relname := replace(split_part(r.object_identity, '.', 2), '"', '');
      -- current_query() có thể chứa nhiều câu lệnh: chọn câu ALTER TABLE nhắc tới bảng này
      SELECT s INTO stmt FROM regexp_split_to_table(current_query(), ';') AS s
       WHERE s ~* '^\s*alter\s+table' AND s ~* ('\m"?' || relname || '"?\M') LIMIT 1;
      CONTINUE WHEN stmt IS NULL;
      INSERT INTO public._ddl_log(spec) VALUES (jsonb_build_object(
        'tag', 'ALTER TABLE', 'schema', r.schema_name, 'name', relname, 'query', stmt));
    ELSIF r.command_tag = 'CREATE SCHEMA' THEN
      INSERT INTO public._ddl_log(spec) VALUES (jsonb_build_object('tag', 'CREATE SCHEMA', 'name', r.object_identity));
    END IF;
  END LOOP;
END $$;

CREATE OR REPLACE FUNCTION duck_ddl_drop() RETURNS event_trigger
LANGUAGE plpgsql AS $$
DECLARE r record;
BEGIN
  FOR r IN SELECT * FROM pg_event_trigger_dropped_objects()
           WHERE object_type = 'table' AND NOT is_temporary AND object_name <> '_ddl_log' LOOP
    INSERT INTO public._ddl_log(spec) VALUES (jsonb_build_object(
      'tag', 'DROP TABLE', 'schema', r.schema_name, 'name', r.object_name));
  END LOOP;
END $$;

DROP EVENT TRIGGER IF EXISTS duck_ddl_end;
CREATE EVENT TRIGGER duck_ddl_end ON ddl_command_end EXECUTE FUNCTION duck_ddl_end();
DROP EVENT TRIGGER IF EXISTS duck_ddl_drop;
CREATE EVENT TRIGGER duck_ddl_drop ON sql_drop EXECUTE FUNCTION duck_ddl_drop();

DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'duck_pub') THEN
    CREATE PUBLICATION duck_pub FOR ALL TABLES;
  END IF;
END $$;

-- Publication do phạm vi replicate (YAML) quản lý và tạo lại khi đổi phạm vi: không để nó là thành viên extension.
DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM pg_depend d JOIN pg_extension e ON e.oid = d.refobjid
             WHERE d.classid = 'pg_publication'::regclass AND d.refclassid = 'pg_extension'::regclass AND d.deptype = 'e'
               AND d.objid = (SELECT oid FROM pg_publication WHERE pubname = 'duck_pub') AND e.extname = 'duck') THEN
    ALTER EXTENSION duck DROP PUBLICATION duck_pub;
  END IF;
END $$;

-- Bảng đã có sẵn mà chưa có khóa chính.
SELECT duck_fix_replica_identity(c.oid) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r','p') AND n.nspname NOT IN ('pg_catalog','information_schema') AND n.nspname !~ '^pg_toast';
