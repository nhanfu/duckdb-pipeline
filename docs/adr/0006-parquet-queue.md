# 0006: Hàng đợi lưu dạng segment Parquet

## Quyết định
Hàng đợi bền (nhiều node) lưu trong một thư mục `queue.path`:

- `seg-<first>-<last>.parquet`: mỗi commit ghi một segment bất biến (ZSTD). Ghi qua file `.tmp-*` rồi `rename`, nên crash không để lại file dở.
- `rels.parquet`: quan hệ (rel) gửi kèm event.
- `meta`: epoch và `next_seq`, ghi nguyên tử.
- `readAfter` đọc bằng `read_parquet(...) WHERE seq > after`. Các segment có `last <= after` bị bỏ qua mà không mở file. Một bộ đệm đọc 8192 dòng phục vụ các lô nhỏ của dispatcher.
- `trim` xóa nguyên file segment khi `last <= upto`.
- Khi có hơn 64 segment, 16 segment cũ nhất được gộp thành một.

RAM vẫn dùng cho hàng đợi một node.

## Lý do
Node offline lâu thì offset cũ nằm xa. Đọc từ vị trí đó chỉ cần mở các segment liên quan, không quét cả file.

## Số đo (một máy, 300k message × 200 byte, commit mỗi 256)
| | Ghi (tổng) | Đọc theo lô 500 |
|---|---|---|
| DuckDB file (cũ) | 17.8 s | 0.68 s |
| Parquet segment | 4.8 s | 0.63 s |

Đọc theo lô chỉ bằng bản cũ nhờ bộ đệm. Không có bộ đệm, đọc chậm hơn bốn lần, vì mỗi lô phải mở nhiều file nhỏ.

## Hệ quả
- Bản DuckDB cũ bị bỏ. `queue.path` từ nay là thư mục, file cũ không được đọc.
- Sửa lỗi cũ: `next_seq` được lưu trong `meta`. Trước đây seq tính từ `max(seq)` nên sau khi trim hết, seq bắt đầu lại từ 1 và node có offset lớn sẽ bỏ qua event mới.
- Mỗi commit tạo một file. Với lô nhỏ, số file lớn, nên có compaction. Commit mỗi 256 message vẫn tạo nhiều file (1172 file trong lần đo), chi phí chủ yếu là từng lệnh COPY.
- Chưa có cơ chế nào gom commit lại để giảm số file. Đó là hướng tối ưu tiếp theo.

## Cập nhật (bước 3 của refactor)
Phần triển khai ở trên đã đổi. Hiện tại:
- Segment là Parquet PLAIN, không nén, do `src/parquet.zig` ghi và đọc. Không còn gọi DuckDB để đọc Parquet. Reader từ chối file ZSTD của DuckDB có chủ đích.
- Đọc theo `readAfter` qua `queue.Reader`, mỗi node có một reader với bộ đệm 8192 dòng.
- Commit theo ngưỡng 8 MB (`commit_bytes`) và cuối mỗi lượt pump, thay cho `flush_every`.
- Gộp: 16 segment cũ nhất khi có hơn 64 segment.
Xem ADR 0007 cho bố cục hiện tại.
