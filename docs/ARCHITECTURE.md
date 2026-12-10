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
- **COPY ... FROM STDIN** (`duck.duckdb_only = on`, phải liệt kê cột):
  - `FORMAT binary`: đọc luồng PGCOPY, dựng các lô `INSERT ... VALUES` gửi sang DuckDB.
  - `FORMAT csv`: ghi dữ liệu client vào file tạm `duck_copy_<pid>.csv` trong data directory, chạy `COPY ... FROM '<file>' (FORMAT CSV, AUTO_DETECT false, ALLOW_QUOTED_NULLS false, ...)` trên DuckDB trong transaction hiện tại, rồi xóa file kể cả khi lỗi. DuckDB tự ép kiểu theo cột. Số dòng lấy từ `duckdb_rows_changed`, endpoint trả tag `COPY n`. Hỗ trợ `DELIMITER` (1 ký tự), `NULL`, `HEADER` (true/false/on/off/1/0), `QUOTE` (1 ký tự), `ESCAPE` (1 ký tự, mặc định bằng `QUOTE`). Cần client_encoding và encoding database là UTF8. Dòng sai số trường hoặc giá trị không ép được kiểu làm COPY lỗi kèm thông báo của DuckDB và transaction bị rollback.
  - Bảng partition (`write=partition:...`): COPY đi cùng đường với `INSERT` vào bảng partition, không vào bảng chính. Binary dựng một câu `INSERT INTO t (cột) VALUES ...` duy nhất cho cả luồng, CSV dựng `INSERT INTO t (cột) SELECT * FROM read_csv('<file>', auto_detect = false, ..., columns = {'c0': 'VARCHAR', ...})`. Câu được gửi ở chế độ autocommit, endpoint tách dòng theo khóa partition và ghi vào file của từng khóa dưới `dblock`, bảng chính DuckDB không nhận dòng nào. Với CSV (nguồn `SELECT * FROM read_csv(...)`), endpoint chạy read_csv dạng streaming, ép kiểu theo cột bảng chính và đọc từng chunk: mỗi dòng được gán vào file theo khóa rồi chuyển ngay sang appender (hoặc lô `INSERT` với `writer=insert`) của file đó, không gom cả input vào bộ nhớ. Mọi file đã mở giữ transaction tới cuối lệnh, lỗi ở bất kỳ dòng nào rollback tất cả. Giới hạn giống `INSERT`: tối đa 64 giá trị khóa mỗi lệnh COPY, khóa không được NULL, và COPY trong `BEGIN` bị endpoint từ chối (Postgres rollback). Tag vẫn là `COPY n`.
  - Tùy chọn khác (`HEADER match`, `FORCE_QUOTE`, `FORCE_NOT_NULL`, `FORCE_NULL`, `ENCODING`, `ON_ERROR`, `DEFAULT`, `FREEZE`, ...), `FORMAT text`, `COPY ... FROM 'file'`, `PROGRAM`, `WHERE` không được định tuyến và bị từ chối như lệnh utility khác.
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

Mỗi test dựng một cluster Postgres riêng trong thư mục tạm, nạp `libduck.so` qua symlink, rồi kiểm tra kết quả bằng checksum giữa Postgres và endpoint. Helper dùng chung ở `test/framework/cluster.zig`; test e2e nằm ở `test/e2e/*.zig` (chạy bằng `zig build e2e`), benchmark ở `test/perf/*.zig` (chạy bằng `zig build perf`, kích thước đặt qua biến môi trường).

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
| `copy_csv_duckdb_only` | COPY CSV (mặc định và HEADER, DELIMITER, NULL tùy chỉnh) vào DuckDB khi `duckdb_only` bật, giá trị khớp nguồn Postgres |
| `copy_partition` | COPY binary và CSV vào bảng partition ghi đúng file theo `test_id`, bảng chính không có dòng, tag `COPY n`, COPY trong BEGIN bị từ chối, đọc qua Postgres khớp endpoint |
| `copy_csv_bad_row` | COPY CSV có dòng sai bị DuckDB từ chối, số dòng không đổi, tùy chọn chưa hỗ trợ bị chặn |
| `stream_retry` | Stream lỗi, worker thử lại, endpoint vẫn phục vụ |

## Giới hạn hiện tại

- Chưa dịch cú pháp SQL giữa Postgres và DuckDB.
- Lọc DDL theo tên bảng, không kèm schema.
- Endpoint nằm cùng worker với replicator. Tắt stream chưa tách được khỏi endpoint.
- Chưa có TLS cho endpoint.
- Đọc qua DuckDB có thể cũ hơn Postgres theo độ trễ replication.
