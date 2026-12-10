# Kiến trúc duck

duck là extension của Postgres 18. Nó replicate dữ liệu từ Postgres vào một file DuckDB cục bộ, và có thể định tuyến đọc, ghi, DDL sang DuckDB. Toàn bộ chạy trong một background worker duy nhất, gồm replicator và endpoint SQL.

## Thành phần

| Thành phần | File | Vai trò |
|---|---|---|
| Extension và worker | `ext/duck.c` | Đăng ký GUC, đăng ký background worker `duck replicator`, bắt SIGTERM để dừng sạch |
| Định tuyến | `ext/route.c` | Hook `ExecutorRun` và `ProcessUtility`, client endpoint phía backend, xact callback |
| Replicator | `src/handlers/replicator.zig` | Snapshot, đọc WAL logical, áp thay đổi vào DuckDB theo group transaction |
| Partition sink | `src/sink/partsink.zig` | Ghi dòng vào DuckDB, vòng đời file partition, LRU, DDL fan-out; dùng chung với endpoint qua `Ctx` |
| Quản lý partition | `src/common/partmanager.zig` | Kiểu dùng chung (PartSink, PartCfg, Ctx), registry file đang mở, đường dẫn và đóng file; partread chỉ dùng file này |
| Giải mã pgoutput | `src/common/pgoutput.zig` | Parse các message Begin, Commit, Relation, Insert, Update, Delete, Logical message |
| Endpoint SQL | `src/common/sqlendpoint.zig` | Server TCP, xác thực token, mỗi client có một connection DuckDB riêng |
| Entry và định tuyến | `src/handlers/handlers.zig` | Điểm vào chung: `run` khởi động replicator, `serve` chọn handler theo config (`duck.duckdb_only`) và loại câu lệnh (đọc, ghi duckonly, từ chối) |
| Đọc partition | `src/handlers/partread.zig` | Phân tích SELECT trên bảng partition và chạy truy vấn trên đúng file |
| Ghi duckonly | `src/handlers/duckonly_writer.zig` | Ghi INSERT vào bảng partition qua SQL endpoint khi duckdb_only |
| Lexer SQL | `src/common/sqllex.zig` | Tách token và nhận diện DDL cho replicator và partsink |
| Khóa | `src/common/dblock.zig` | Mutex pthread, giữ trong suốt một group của replicator và từng lệnh của endpoint |
| Cầu nối | `src/ffi.zig` | Hàm C `duck_replicator_run` để `ext/duck.c` gọi vào Zig |
| Header C | `src/common/c.h` | Khai báo C dùng cho module `c` |

## Cấu hình

Tất cả là GUC, đặt trong `postgresql.conf`. Ví dụ đầy đủ ở `duck.example.conf`.

| GUC | Context | Ý nghĩa |
|---|---|---|
| `duck.conninfo` | postmaster | Chuỗi kết nối libpq tới database nguồn |
| `duck.slot` | postmaster | Tên replication slot |
| `duck.publication` | postmaster | Tên publication |
| `duck.tables` | postmaster | `tên:appender,...`, writer chỉ có thể là `appender` |
| `duck.database_file` | postmaster | Đường dẫn file DuckDB |
| `duck.group_rows` | postmaster | Số thay đổi tối đa trong một transaction DuckDB khi stream |
| `duck.sql_listen` | postmaster | `host:port` của endpoint SQL, rỗng là tắt |
| `duck.token_file` | postmaster | File chứa token của endpoint SQL |
| `duck.route_reads` | user | `on`: SELECT đi qua DuckDB, lỗi thì về Postgres |
| `duck.duckdb_only` | sighup | `on`: mọi ghi chỉ vào DuckDB, Postgres không nhận INSERT/UPDATE/DELETE |

Worker chỉ được đăng ký khi đã preload extension và có đủ `duck.conninfo`, `duck.tables`, `duck.database_file`.

## Writer của từng bảng

- **`appender`** là writer duy nhất. INSERT được gom theo lô rồi ghi qua DuckDB appender theo chunk 2048 dòng. Bảng có khóa chính: DELETE và UPDATE xóa theo khóa, trước khi ghi lại dòng mới. Bảng không có khóa chính: DELETE và UPDATE khớp theo toàn bộ dòng (đa tập hợp, NULL khớp NULL).

## Replicator

1. Mở file DuckDB, tạo bảng `_meta(lsn)` nếu chưa có.
2. Đọc `_meta.lsn`:
   - Bằng 0: chụp snapshot. Tạo slot với `EXPORT_SNAPSHOT`, `COPY` từng bảng trong cùng snapshot, ghi `_meta.lsn` cùng transaction với dữ liệu, rồi stream từ LSN của snapshot.
   - Khác 0: tạo slot nếu chưa có, rồi stream từ `_meta.lsn`.
3. `START_REPLICATION` với `proto_version '1'`, `binary 'true'`, `messages 'true'`.
4. Mỗi transaction Postgres được gom vào một group DuckDB. Group commit khi đạt `duck.group_rows`, khi group đã mở quá 1 giây, hoặc khi chạm endpos. Trong cùng transaction DuckDB có cập nhật `_meta.lsn`, rồi mới gửi standby status cho Postgres. Vì vậy LSN Postgres nhận được chỉ tiến khi dữ liệu đã bền trong DuckDB. Khi không có group nào đang mở, keepalive của Postgres cũng làm LSN tiến, để WAL của bảng không publish không bị giữ lại.
5. Lỗi trong stream không làm dừng worker. Replicator rollback group đang mở, nhả mutex, đóng kết nối Postgres, rồi thử lại sau 5 giây. Endpoint vẫn phục vụ trong lúc đó.

## DDL

- **`duck.duckdb_only = off`**: hook `ProcessUtility` ghi DDL vào WAL bằng `LogLogicalMessage` với prefix `duck_ddl`, chỉ khi bảng đích nằm trong `duck.tables`. Replicator nhận message theo đúng thứ tự WAL, đóng appender, chạy DDL trong group transaction, rồi đánh dấu mọi bảng cần dựng lại từ Relation message kế tiếp.
- **`duck.duckdb_only = on`**: GRANT, REVOKE và lệnh quản lý role (CREATE, ALTER, DROP ROLE) chạy trên Postgres và không vào DuckDB. DDL chạy trên DuckDB trước, trong transaction của session hiện tại. Sau đó mới chạy trên Postgres. Hai bên được commit trong `XACT_EVENT_PRE_COMMIT`. Nếu DuckDB lỗi thì Postgres báo lỗi và rollback.

## Định tuyến từ Postgres (`ext/route.c`)

- **SELECT** (`duck.route_reads = on`): chỉ áp dụng cho `SELECT` thuần trên bảng người dùng, không dùng catalog, bảng tạm, `FOR UPDATE`, hàm trả bảng. Nếu DuckDB lỗi hoặc không chuyển được kiểu, truy vấn chạy lại trên Postgres. Nếu đang trong transaction DuckDB thì lỗi được báo ngay.
- **INSERT, UPDATE, DELETE, MERGE** (`duck.duckdb_only = on`): gửi câu lệnh gốc sang DuckDB. Không hỗ trợ `RETURNING` và tham số bind.
- Các lệnh utility khác khi `duck.duckdb_only = on` bị từ chối, trừ transaction control, SET/SHOW, FETCH, PREPARE/EXECUTE/DEALLOCATE và EXPLAIN.

## Transaction phía Postgres

- Mỗi backend giữ một kết nối endpoint, mở lazily.
- Lần ghi đầu tiên trong một transaction Postgres sẽ gửi `BEGIN` sang DuckDB.
- `PRE_COMMIT`: gửi `COMMIT`. Nếu lỗi, Postgres abort.
- `ABORT`: gửi `ROLLBACK`.
- `PREPARE TRANSACTION` bị chặn khi có ghi DuckDB.
- Abort của subtransaction sau khi đã ghi DuckDB làm transaction bị đánh dấu hỏng, và lỗi ở commit. Đây là cách bảo thủ vì DuckDB không có savepoint.

## Endpoint SQL (`src/common/`)

- Giao thức theo frame: `kind (1 byte) + độ dài u32 big-endian + payload`.
- Client gửi `A` (token), nhận `O` hoặc `E`. Sau đó gửi `Q` (câu lệnh), nhận `H` (tên cột), `R` (từng dòng), rồi `C` (tag) hoặc `E` (lỗi).
- Mỗi client có một `duckdb_connection` riêng. Mutex được giữ trong từng lần thực thi lệnh, không giữ qua nhiều request.
- Chỉ nhận một câu lệnh mỗi lần. `BEGIN`, `COMMIT`, `ROLLBACK` được xử lý theo phiên. Khi client ngắt giữa transaction, server tự rollback.
- Bind `127.0.0.1` khi cấu hình đúng, bắt buộc token từ file. Chưa có TLS.

## Kiểm thử

Mỗi test dựng một cluster Postgres riêng trong thư mục tạm, nạp `libduck.so` qua symlink, rồi kiểm tra kết quả bằng checksum giữa Postgres và endpoint. Helper dùng chung ở `test/lib/cluster.sh`.

| Test | Kiểm tra |
|---|---|
| `converges` | Snapshot và stream ghi trộn `appender` và `sql` khớp với Postgres |
| `appender_update_delete` | Bảng `appender` áp dụng UPDATE và DELETE, DuckDB khớp Postgres |
| `grant_under_duckdb_only` | GRANT, REVOKE và lệnh role chạy trên Postgres khi `duckdb_only` bật, không vào DuckDB |
| `kill_resume` | Kill worker giữa lúc ghi, Postgres khôi phục, DuckDB khớp lại |
| `endpoint_guards` | Token sai, nhiều câu lệnh, transaction không rò sang phiên khác |
| `read_routing` | SELECT đi qua DuckDB, catalog và bảng ngoài replicate về Postgres |
| `duckdb_only` | INSERT, UPDATE, DELETE, DDL đi vào DuckDB, Postgres không đổi |
| `duckdb_txn` | ROLLBACK và lỗi giữa giao dịch hủy đúng cả DML lẫn DDL |
| `ddl_wal` | DDL qua WAL áp dụng đúng, bảng ngoài `duck.tables` bị lọc |
| `stream_retry` | Stream lỗi, worker thử lại, endpoint vẫn phục vụ |

## Giới hạn hiện tại

- Chưa dịch cú pháp SQL giữa Postgres và DuckDB.
- Lọc DDL theo tên bảng, không kèm schema.
- Endpoint nằm cùng worker với replicator. Tắt stream chưa tách được khỏi endpoint.
- Chưa có TLS cho endpoint.
- Đọc qua DuckDB có thể cũ hơn Postgres theo độ trễ replication.
