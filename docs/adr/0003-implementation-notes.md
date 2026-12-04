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

## Môi trường test
Test dùng Postgres db `duck_test`, Redis db 15 (cấu hình `redis_db`), vì relay chạy thật ở db 0 sẽ đánh dấu node test là removed nếu dùng chung keyspace. Kết quả: `zig build test` 82/82; `test/e2e.sh` qua 10 nhóm kịch bản (DML, DDL, routing, read-after-write, fallback, Redis ngắt, node chết và bootstrap lại).

## Giới hạn đã biết
- Kết quả truy vấn được route được materialize toàn bộ; cột array và bytea chưa route.
- Bootstrap trên node remote không atomic; router chưa kiểm tra node đang dựng dở (`stream_id=''`).
- RENAME sau snapshot có thể lỗi khi phát lại; ADD PRIMARY KEY sau khi tạo bị bỏ qua.
- Race trim margin (60s) được chấp nhận.
- Giới hạn Quack beta (không UPDATE qua ATTACH).
- Chưa hiện thực lịch snapshot node (ADR 0002 mục 9).

## Việc còn mở
Ngưỡng snapshot (X MB / N giờ), `max_slot_wal_keep_size`, sequence, thứ tự loại node.
