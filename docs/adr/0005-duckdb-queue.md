# ADR 0005: Hàng đợi DuckDB thay Redis; một tiến trình sở hữu relay và dispatcher

- **Trạng thái:** Accepted
- **Ngày:** 2026-12-05
- **Thay thế một phần:** ADR 0002 (mục 2, 3, 5, 5b, 9 về Redis và stream `events`). Các mục về nguồn sự thật, xác nhận slot, phục hồi từ WAL và bootstrap vẫn giữ nguyên.

## Bối cảnh

- ADR 0002 đặt Redis làm bus giữa relay và dispatcher. Mục tiêu bỏ Redis: bớt một hệ cần vận hành (`maxmemory`, `noeviction`, AOF), và giới hạn đệm bởi disk thay vì RAM.
- Vì Postgres vẫn giữ WAL cho đến khi mọi node đã áp, hàng đợi chỉ là bộ đệm: mất nó không mất dữ liệu, relay đọc lại từ slot.
- Khi chỉ có một node, không cần hàng đợi bền: relay có thể giữ vài thông điệp trong RAM.

## Quyết định

1. **Hàng đợi là file DuckDB** (`queue.zig`): bảng `events(seq, lsn, msg BLOB)` và `rels(oid, raw)`. Mỗi lô relay được ghi trong một transaction. `seq` tăng dần.
2. **Một node: không dùng file.** Hàng đợi nằm trong RAM, và relay ngừng đọc slot khi còn `cap` (256) thông điệp chưa được node tiêu thụ. Khi node lỗi, WAL giữ nguyên trên Postgres, cùng cơ chế backpressure như trước.
3. **Một tiến trình sở hữu relay, hàng đợi và mọi dispatcher.** DuckDB chỉ cho một tiến trình ghi file, nên hai bgworker `duck relay` và `duck dispatcher` được gộp thành `duck relay` (`ext.zig` `relayLoop`). Vòng lặp: bơm relay không chặn, rồi `tick` từng node.
4. **Vị trí của node là `<epoch>-<seq>`.** `epoch` ngẫu nhiên, đổi khi tạo hàng đợi mới. Node có vị trí thuộc epoch khác (hàng đợi bị xóa, hoặc node đến từ bản Redis) được đọc lại từ đầu hàng đợi hiện có. Việc này an toàn vì dispatcher bỏ qua mọi giao dịch có LSN không lớn hơn `_sync_offset`, và hàng đợi luôn chứa mọi giao dịch sau điểm xác nhận của slot.
5. **Cắt hàng đợi** theo vị trí nhỏ nhất của các node còn hoạt động (`bus.zig` `trim`). Chế độ RAM cắt ngay sau mỗi lần node báo cáo.
6. **Trạng thái điều khiển nằm trong Postgres** (schema `duck_ctl`), để `duckctl` đọc được mà không cần mở file DuckDB đang bị worker giữ khóa:
   - `node_status` và `relay_status`: **UNLOGGED**, ghi mỗi giây.
   - `node_flag` (cờ removed) và `scope` (băm phạm vi): bảng thường, ghi hiếm, bền qua crash.
7. **Cấu hình:** YAML `queue: { path: ... }` bắt buộc khi có nhiều node, bị bỏ qua khi có một node. GUC `duck.queue_path`. Các GUC `duck.redis_*` bị bỏ.

## Phát hiện khi triển khai

- **Vòng lặp phản hồi qua publication.** Publication mặc định là `FOR ALL TABLES` (`duck_objects.sql`). Nếu `duck_ctl` ghi bằng bảng thường, mỗi lần sync sinh WAL, relay đọc lại WAL đó, và không bao giờ dừng (commit LSN tăng liên tục). Cách sửa: ghi thường xuyên vào bảng UNLOGGED (không sinh WAL). PG 18 không cho loại bảng khỏi `FOR ALL TABLES` (`EXCEPT` chưa có trong `ALTER PUBLICATION`), nên không chọn được cách khác.
- **Mất trạng thái UNLOGGED khi crash** chỉ làm mất số liệu hiển thị và `confirmed`, relay ghi lại ngay khi chạy. Cờ removed và băm phạm vi là bảng thường nên không mất.
- **Bootstrap chạy trong vòng lặp relay.** Khi một node bootstrap lâu, relay không đọc socket trong thời gian đó. Nếu vượt `wal_sender_timeout` của Postgres, kết nối replication bị đóng và relay nối lại từ điểm xác nhận. Đây là hành vi tự phục hồi, nhưng làm chậm đồng bộ các node khác khi có bootstrap dài.
- **Một tiến trình ghi DuckDB** cũng có nghĩa `duckctl` không mở file queue khi worker đang chạy. Mọi thông tin cần thiết đã được đưa ra Postgres.

## Hệ quả

**Thuận lợi**
- Không còn Redis: bớt một dịch vụ, một cấu hình AOF và `maxmemory`.
- Hàng đợi có đệm lớn bằng disk. Chế độ một node không tốn disk và không có I/O.
- Trạng thái điều khiển nằm ở một nơi (Postgres), `duckctl status` và `scope` không đổi cách dùng.

**Đánh đổi**
- Hàng đợi nằm trên host Postgres: disk đầy có thể làm dừng ghi WAL của primary. Cần giám sát dung lượng file queue và ngưỡng cảnh báo.
- Relay và dispatcher gắn chặt trong một tiến trình: lỗi nặng ở một node làm worker khởi động lại (`bus_down`) thay vì chỉ node đó.
- `duckctl` không đọc được file queue trực tiếp, chỉ thấy trạng thái đã ghi ra Postgres (tối đa một giây trễ).

## Chưa kiểm chứng

- `zig build test` đạt toàn bộ, gồm các test end-to-end Postgres -> slot -> hàng đợi -> node (RAM và file DuckDB, mất file giữa chừng, node bị loại và bootstrap lại).
- `test/e2e.sh` đã được cập nhật khỏi Redis nhưng **chưa chạy** trên hệ thống này: cần cài lại extension (`ext/install.sh`), restart Postgres, và tiến trình `duck-node serve` cho `n1` ở cổng 9494 (đã thay Quack). Vòng lặp gộp trong `ext.zig` (`relayLoop`) chỉ được kiểm tra qua đường chạy `pipeline`, chưa qua bgworker thật.
