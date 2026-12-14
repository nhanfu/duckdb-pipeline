CREATE ROLE duck_node_key LOGIN;
GRANT USAGE ON SCHEMA duck TO duck_node_key;
GRANT SELECT ON duck.encryption_key TO duck_node_key;
GRANT EXECUTE ON FUNCTION duck.snapshot_begin() TO duck_node_key;
GRANT EXECUTE ON FUNCTION duck.snapshot_read(text, integer, bigint, integer) TO duck_node_key;
GRANT EXECUTE ON FUNCTION duck.snapshot_end(text) TO duck_node_key;
GRANT EXECUTE ON FUNCTION duck.log_read(bigint, integer, integer, bigint, bigint, bigint, text) TO duck_node_key;
