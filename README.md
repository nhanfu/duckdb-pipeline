# duck

Đồng bộ Postgres -> DuckDB, viết bằng Zig. Postgres là nguồn sự thật, Redis stream là bus, mỗi node DuckDB (qua Quack) là bản chiếu để đọc.
Thiết kế: `docs/adr/0002-postgres-source-redis-bus.md`. Phát hiện khi triển khai: `docs/adr/0003-implementation-notes.md`.

## Module (`src/`)
- Lõi: `lsn`, `pgoutput` (giải mã B/C/R/I/U/D/T), `typemap`, `sqlgen`, `ddl`, `txbatch` (ghép giao dịch), `resp`, `redis`, `event`, `ack`, `config`.
- Chạy: `relay` (slot -> XADD, xác nhận slot = min(applied)), `dispatcher` (stream -> node, một batch + `_sync_offset` một transaction), `node` (DuckDB local hoặc `quack:`), `bootstrap` (snapshot REPEATABLE READ), `pipeline` (vòng chạy + test e2e).
- Đọc: `route` (phân loại câu lệnh, chờ LSN, pool), `ext` (hàm xuất cho C).
- `duck_objects.sql`: `_ddl_log`, `duck_table_spec`, event trigger, publication. Nguồn duy nhất cho script extension và test.
- `ext/duck.c`: shim C (GUC, bgworker relay + dispatcher, ExecutorRun hook, `duck_query`, `duck_wait_lsn`, `duck_last_commit_lsn`).

## Build và test
```
zig build test                      # 82 test, cần Postgres (db duck_test), Redis (db 15), libduckdb
ext/install.sh                      # build duck.so và duck--0.1.sql, cài vào Postgres
test/e2e.sh                         # kịch bản end-to-end trên hệ thống chạy thật
```

## Cấu hình
`shared_preload_libraries='duck'`, `wal_level=logical`, rồi `CREATE EXTENSION duck`. GUC:
`duck.redis_host`, `redis_port`, `redis_db`, `conninfo`, `slot`, `publication`,
`nodes` (`name=uri#token,...`, uri `quack:host:port` hoặc đường dẫn file), `extension_dir`,
`node_timeout_s`, `wait_timeout_ms`, `route_reads`.

Môi trường: Zig 0.17.1 (`/opt/zig`), Postgres 18, Redis 8 (AOF everysec, noeviction), hiredis, libduckdb v2.0.1 (`/opt/duckdb`).

## Giấy phép
Miễn phí cho nghiên cứu, phát triển, thử nghiệm; dùng cho doanh nghiệp (production, dịch vụ cho bên thứ ba) cần giấy phép thương mại. Xem `LICENSE`.

## Quy ước
Zig không gọi `ereport`; lỗi trả về bằng mã và phần C ném lỗi.

## Giới hạn đã biết
Xem ADR 0003.
# duckdb-pipeline
# duckdb-pipeline
