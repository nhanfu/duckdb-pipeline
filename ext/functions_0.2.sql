-- Thêm ở 0.2: điều khiển worker (duckctl) và trạng thái.
CREATE FUNCTION duck_spawn(worker text) RETURNS void
  AS 'MODULE_PATHNAME' LANGUAGE C STRICT;

-- Worker đang chạy. Worker không có kết nối database nên không hiện trong pg_stat_activity;
-- mỗi worker giữ một khóa advisory (xem worker_lock trong duck.c): classid 0x6475636b, objid 1 = relay, 2 = dispatcher.
CREATE FUNCTION duck_workers() RETURNS TABLE(name text, pid int) LANGUAGE sql STABLE AS $$
  SELECT CASE l.objid::int WHEN 1 THEN 'duck relay' ELSE 'duck dispatcher' END, l.pid
  FROM pg_locks l
  WHERE l.locktype = 'advisory' AND l.database = 0 AND l.classid = 1685414763::oid AND l.objsubid = 1 AND l.granted
  ORDER BY l.objid
$$;

-- Khởi động các worker còn thiếu. Trả về số worker vừa đăng ký.
CREATE FUNCTION duck_start() RETURNS int LANGUAGE plpgsql AS $$
DECLARE n int := 0; w text;
BEGIN
  FOREACH w IN ARRAY ARRAY['duck relay', 'duck dispatcher'] LOOP
    IF NOT EXISTS (SELECT 1 FROM duck_workers() x WHERE x.name = w) THEN
      PERFORM duck_spawn(w);
      n := n + 1;
    END IF;
  END LOOP;
  RETURN n;
END $$;

-- Tình trạng hiện tại: worker, cấu hình, slot, bảng được replicate.
CREATE FUNCTION duck_status() RETURNS TABLE(item text, value text) LANGUAGE plpgsql AS $$
BEGIN
  RETURN QUERY SELECT 'enabled', current_setting('duck.enabled');
  RETURN QUERY SELECT 'config_file', coalesce(nullif(current_setting('duck.config_file', true), ''), '(không dùng, đọc GUC duck.*)');
  RETURN QUERY SELECT 'config_generation', current_setting('duck.config_generation');
  RETURN QUERY SELECT 'worker ' || w.name, 'pid ' || w.pid FROM duck_workers() w;
  RETURN QUERY SELECT 'slot ' || slot_name,
    format('active=%s confirmed=%s lag_bytes=%s', active, confirmed_flush_lsn,
           coalesce(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint::text, '?'))
    FROM pg_replication_slots WHERE slot_name = current_setting('duck.slot');
  RETURN QUERY SELECT 'publication', coalesce(obj_description(oid, 'pg_publication'), '') FROM pg_publication WHERE pubname = 'duck_pub';
  RETURN QUERY SELECT 'table ' || schemaname || '.' || tablename, '' FROM duck_replicated_tables();
END $$;
