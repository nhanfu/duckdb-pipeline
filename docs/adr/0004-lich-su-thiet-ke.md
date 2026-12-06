# 0004: Lịch sử thiết kế

Gom lại các quyết định đã bị thay thế, để không phải đọc hết ADR cũ.

| Giai đoạn | Quyết định | Trạng thái |
|---|---|---|
| ADR 0001 | Nhật ký sự kiện trên Redis | Đã thay bằng ADR 0002 |
| ADR 0002 | Nguồn sự thật là Postgres (slot logical), bus không dùng Redis; bootstrap REPEATABLE READ, offset `0-0` rồi replay | Còn hiệu lực |
| ADR 0003 | Ghi chú triển khai (phát hiện khi làm) | Còn hiệu lực, phần giới hạn có thể cũ |
| ADR 0005 | Hàng đợi bằng DuckDB file | Đã thay bằng ADR 0006 |
| ADR 0006 | Hàng đợi bằng segment Parquet | Còn hiệu lực, có cập nhật ở cuối file |
| ADR 0007 | Kiến trúc hiện tại | Đang dùng |

Các quyết định đã đảo ngược:
- Hàng đợi RAM cho một node: đã xóa. Một node cũng dùng hàng đợi file.
- Bootstrap `fetch_sql`: đã xóa. Chỉ còn `copy_sql` và `copy_append`.
- Cấu hình qua GUC `duck.nodes`, `duck.queue_path`: đã xóa. Chỉ còn file YAML.
- `Bus.touchAll` (vá cho node không được phục vụ coi như còn sống): đã xóa, node không sống thì bị loại thật.
- Ba module xử lý text Postgres gom thành `pgtext.zig`.
