# duck

Đồng bộ Postgres -> DuckDB, viết bằng Zig. Postgres là nguồn sự thật, hàng đợi là file DuckDB (hoặc RAM khi chỉ có một node), mỗi node DuckDB (tiến trình `duck-node`, giao thức khung nhị phân của `src/client/wire.zig`) là bản chiếu để đọc.
Thiết kế: `docs/adr/0002-postgres-source-redis-bus.md`, thay bus Redis bằng hàng đợi: `docs/adr/0005-duckdb-queue.md`, chuyển sang segment Parquet: `docs/adr/0006-parquet-queue.md`. Phát hiện khi triển khai: `docs/adr/0003-implementation-notes.md`.

## Module (`src/`)
- Lõi: `lsn`, `pgoutput` (giải mã B/C/R/I/U/D/T), `typemap`, `sqlgen`, `ddl`, `txbatch` (ghép giao dịch), `ack`, `config`.
- Chạy: `queue` (hàng đợi: thư mục segment Parquet hoặc RAM), `bus` (hàng đợi + trạng thái node + bảng `duck_ctl`), `relay` (slot -> hàng đợi, xác nhận slot = min(applied)), `dispatcher` (hàng đợi -> node, một batch + `_sync_offset` một transaction), `node` (DuckDB local hoặc `node:host:port` tới `duck-node`), `client/wire` (giao thức), `nodesrv` (máy chủ của `duck-node`), `bootstrap` (snapshot REPEATABLE READ), `pipeline` (vòng chạy + test e2e).
- Cấu hình và điều khiển: `yaml` (bộ phân tích tối thiểu), `appconfig` (file YAML -> cấu hình, publication), `scope` (áp phạm vi lên Postgres và `duck_ctl`), `ctl` (lệnh của `duckctl`).
- Đọc: `route` (phân loại câu lệnh, chờ LSN, pool), `ext` (hàm xuất cho C).
- `duck_objects.sql`: `_ddl_log`, `duck_table_spec`, event trigger, publication. Nguồn duy nhất cho script extension và test.
- `ext/duck.c`: shim C (GUC, bgworker relay + dispatcher, ExecutorRun hook, `duck_query`, `duck_wait_lsn`, `duck_last_commit_lsn`).

## Build và test
```
zig build                           # duckctl -> zig-out/bin/duckctl
zig build test                      # cần Postgres (db duck_test) cho test e2e, libduckdb; không cần Redis
ext/install.sh                      # build duck.so, cài script extension 0.2 (và nâng cấp 0.1 -> 0.2)
test/e2e.sh                         # end-to-end trên hệ thống chạy thật (mục 11 kiểm thử duckctl)
```

## File cấu hình và `duckctl`
`duck.example.yaml` mô tả đầy đủ. Phần quyết định phạm vi replicate:
```yaml
replicate:
  database: app
  schemas:
    - public                      # cả schema (gồm bảng tạo sau)
    - name: sales
      tables: [orders, customers] # hoặc chỉ các bảng liệt kê
```
```
duckctl -c duck.yaml check     # kiểm tra file, không đụng tới server
duckctl -c duck.yaml load      # kiểm tra (kể cả thử áp publication), đặt file cho server, nạp ngay
duckctl -c duck.yaml reload    # đọc lại sau khi sửa file
duckctl -c duck.yaml start | stop | restart
duckctl -c duck.yaml status    # worker, slot, bảng được replicate, trạng thái từng node
```
Cơ chế: `load`/`reload` đặt `duck.config_file` và tăng `duck.config_generation` bằng `ALTER SYSTEM` + `pg_reload_conf()`;
mọi tiến trình (worker, session) đọc lại YAML khi thế hệ đổi, và file lỗi thì giữ cấu hình cũ.
Relay tạo lại publication `duck_pub` theo `replicate` (băm phạm vi lưu trong COMMENT của publication) rồi mới mở slot.
Phạm vi đổi nghĩa là node đang giữ tập bảng khác, nên mọi node được đánh dấu dựng lại từ snapshot.
Bảng ngoài phạm vi không được replicate, không bị event trigger ghi DDL và không được định tuyến đọc tới node.
`stop` đặt `duck.enabled=off` (giữ qua restart Postgres), worker tự thoát và định tuyến đọc tắt; `start` bật lại và đăng ký worker còn thiếu.
Không đặt `duck.config_file` thì extension dùng các GUC `duck.*` như trước.

## Cấu hình
`shared_preload_libraries='duck'`, `wal_level=logical`, rồi `CREATE EXTENSION duck`. GUC:
`config_file`, `config_generation`, `enabled`, `autostart` (do `duckctl` quản lý), `slot`, `publication`, `wait_timeout_ms`, `route_reads`;
khi không dùng YAML: `queue_path` (bắt buộc khi có nhiều node), `conninfo`, `nodes` (`name=uri#token,...`), `node_timeout_s`, `tunnel` (GUC `duck.tunnel`, mặc định false).
YAML: `queue: { path: ... }` là một thư mục, bắt buộc khi có nhiều node; một node thì hàng đợi nằm trong RAM.

Môi trường: Zig 0.17.1 (`/opt/zig`), Postgres 18, libduckdb v2.0.1 (`/opt/duckdb`).

## Giấy phép
Miễn phí cho nghiên cứu, phát triển, thử nghiệm; dùng cho doanh nghiệp (production, dịch vụ cho bên thứ ba) cần giấy phép thương mại. Xem `LICENSE`.

## Quy ước
Zig không gọi `ereport`; lỗi trả về bằng mã và phần C ném lỗi.

## Giới hạn đã biết
Xem ADR 0003.
# duckdb-pipeline
# duckdb-pipeline
