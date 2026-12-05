# ADR 0003: Ghi chú triển khai và thay đổi so với ADR 0002

- **Trạng thái:** Chấp nhận (2026-12-04). Bổ sung cho ADR 0002; mục nào mâu thuẫn thì ADR này thắng.

## Thay đổi thiết kế

1. **Đường ghi tới node Quack dùng `quack_query`.** UPDATE qua ATTACH Quack chưa được hỗ trợ (bản beta). Với node remote, mỗi batch là một lần gọi `BEGIN; ...; UPDATE _sync_offset; COMMIT;`, câu lệnh không có tiền tố catalog. Node local vẫn ATTACH với catalog `node`.
2. **Safe point.** Có những commit có LSN thuộc WAL không được nhân bản (ví dụ commit chỉ chứa sequence), nên offset của node không bao giờ tới LSN đó và read-after-write bị treo. Relay công bố `duck:safe = wal_end` khi không còn gì chờ và không đang trong giao dịch; dispatcher đọc safe trước XREAD và nếu stream rỗng thì đẩy offset tới safe. Relay đặt safe = 0 khi khởi động để safe cũ sau khi mất Redis không làm mất event.
3. **XTRIM có thể cắt giữa giao dịch.** Assembler bỏ qua message ngoài giao dịch (`skipped_outside_tx`) thay vì lỗi.
4. **Bootstrap.** Snapshot REPEATABLE READ, tạo bảng từ `duck_table_spec`, đổ dữ liệu theo cursor 1000 dòng. Node giữ `applied=0, pos=0-0` trong lúc dựng, sau đó phát lại toàn bộ stream còn giữ; phát lại idempotent nên hội tụ.
5. **Bảng không có khóa chính** tự động chuyển REPLICA IDENTITY FULL (trigger và `duck_fix_replica_identity`); DML là delete rồi insert.
6. **DDL.** ALTER idempotent (`ADD COLUMN IF NOT EXISTS`, `DROP COLUMN IF EXISTS`); ALTER có constraint/primary key bị bỏ qua có chủ ý.
7. **Hiện thực bằng Zig + thin C shim.** ADR 0002 ghi "C (PGXS)"; thực tế lõi là Zig, C chỉ là lớp mỏng.

## File cấu hình YAML và `duckctl` (bổ sung)
8. **Phạm vi replicate nằm trong YAML** (`replicate.database`, `replicate.schemas[]` với `tables` tùy chọn), một database cho mỗi cấu hình. Chọn publication gốc của Postgres (`TABLES IN SCHEMA` và `TABLE`) thay vì bộ lọc riêng, vì relay chỉ nhận đúng những gì pgoutput gửi. `public._ddl_log` luôn nằm trong publication.
9. **Nạp cấu hình qua GUC.** `duck.config_file` và `duck.config_generation` (SIGHUP) do `duckctl` đặt bằng `ALTER SYSTEM`. Mọi tiến trình đọc lại YAML khi thế hệ đổi, nên không cần kênh riêng tới worker. YAML lỗi thì giữ bản cũ; `duckctl load/reload` kiểm tra trước, kể cả thử `CREATE PUBLICATION` rồi ROLLBACK.
10. **Phạm vi đổi thì node dựng lại.** Băm phạm vi lưu ở COMMENT của publication (Postgres) và `duck_ctl.scope` (ADR 0005; trước đây là `duck:scope` trên Redis). Redis khác băm mới thì đánh dấu mọi node `removed`; lần đầu (chưa có băm) chỉ ghi nhận.
11. **start/stop.** `duck.enabled` (SIGHUP) quyết định; worker thoát bằng mã 0 nên không bị khởi động lại, `duck_start()` đăng ký worker động còn thiếu. Worker không có kết nối database nên không hiện trong `pg_stat_activity`: mỗi worker giữ một khóa advisory, `duck_workers()` đọc từ `pg_locks`. Khóa phải được nhả tường minh khi thoát, vì bgworker không qua `InitPostgres` thì không ai nhả.
12. **Event trigger chỉ ghi DDL của bảng trong phạm vi** (`duck_in_scope`), và hook định tuyến chỉ cho bảng thuộc `duck_pub`.
13. `ext/install.sh` ghi `duck.so` qua file tạm rồi `mv`: ghi đè tại chỗ làm hỏng bản đang được ánh xạ và các tiến trình Postgres đang chạy bị segfault.

Giới hạn thêm: bảng ra khỏi phạm vi vẫn còn trên node (không bị xóa, có thể cũ); bảng liệt kê trong `tables` phải tồn tại lúc nạp; chỉ hỗ trợ một database cho mỗi cấu hình.

## Môi trường test
Test dùng Postgres db `duck_test`. Trạng thái điều khiển nằm trong schema `duck_ctl` của database nên test và relay thật không chung khóa (ADR 0005). Kết quả: `zig build test` 96/96; `test/e2e.sh` qua 11 nhóm kịch bản (nhóm 11: duckctl, phạm vi YAML, start/stop, reload) (DML, DDL, routing, read-after-write, fallback, Redis ngắt, node chết và bootstrap lại).

## Giới hạn đã biết
- Kết quả truy vấn được route được materialize toàn bộ; cột array và bytea chưa route.
- Bootstrap trên node remote không atomic; router chưa kiểm tra node đang dựng dở (`stream_id=''`).
- RENAME sau snapshot có thể lỗi khi phát lại; ADD PRIMARY KEY sau khi tạo bị bỏ qua.
- Race trim margin (60s) được chấp nhận.
- Giới hạn Quack beta (không UPDATE qua ATTACH).
- Chưa hiện thực lịch snapshot node (ADR 0002 mục 9).

## Việc còn mở
Ngưỡng snapshot (X MB / N giờ), `max_slot_wal_keep_size`, sequence, thứ tự loại node.
