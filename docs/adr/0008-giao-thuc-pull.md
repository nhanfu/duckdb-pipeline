# ADR 0008: Giao thức pull, node tự quản lý offset

- **Trạng thái:** Đề xuất (chưa triển khai)
- **Ngày:** 2026-12-07
- **Liên quan:** [ADR 0007](0007-kien-truc-hien-tai.md) (kiến trúc push hiện tại)

## Bối cảnh

Hiện tại relay đẩy dữ liệu xuống node (`op_append`, `op_append_stream`), node ghi offset bằng lệnh `S` ngay sau mỗi lô. Mô hình này có ba vấn đề:

- Offset nằm ở hai nơi (relay giữ `confirmed`, node giữ `_sync_offset`) nên dễ lệch nhau khi có lỗi mạng.
- Relay phải biết trạng thái của từng node để quyết định retry, gửi lại và xóa bộ nhớ.
- Node không kiểm soát được tốc độ nhận: relay đẩy theo tốc độ WAL, không theo khả năng ghi của node.

Mục tiêu của thiết kế: node sở hữu offset, node chủ động lấy dữ liệu với kích thước phù hợp với máy, và relay không cần giữ trạng thái riêng của từng node ngoài cursor pull.

## Quyết định

1. **Node pull dữ liệu** từ relay bằng một request có tham số `from_lsn` và `max_rows`.
2. **Offset do node giữ trong file cục bộ**, không còn trong bảng `_sync_offset` cập nhật từng lô. Node ghi file mỗi `persist_interval_ms` (mặc định 1000 ms).
3. **Pull request mang offset đã persist** như một ack ngầm: relay được phép xóa mọi dữ liệu có LSN nhỏ hơn `from_lsn` của tất cả node.
4. **Relay không gửi SQL.** Dữ liệu là các frame lô đã có sẵn (cùng định dạng cell như append hiện tại). DDL là frame riêng, node thực thi như DDL tự động.
5. **Giao thức là at-least-once.** Trùng dòng được xử lý ở node bằng chế độ replay upsert (mục 8).

## Thành phần

| Thành phần | Vai trò |
|---|---|
| Relay | Giữ các transaction đã commit từ WAL trong bộ nhớ theo thứ tự LSN, từ `min(acked)` trở đi. Phục vụ pull. Báo `confirmed_flush_lsn = min(acked)` cho slot. |
| Node | Pull, áp dữ liệu bằng appender (autocommit mỗi lô), ghi offset file mỗi giây. |
| Slot Postgres | Là queue bền. WAL chưa được ack vẫn nằm trên slot, nên relay khởi động lại đọc tiếp từ `confirmed_flush_lsn`. |
| Offset file | Một file mỗi node: `lsn`, `stream_id`, `epoch`, `persisted_at_ms`. Ghi bằng tmp + rename + fsync. |

## Vòng đời node

1. **Khởi động.** Đọc offset file. Nếu chưa có file, node chưa bootstrap: chạy bootstrap copy (ADR 0007), ghi offset = LSN snapshot rồi mới pull.
2. **Handshake.** Pull đầu tiên gửi `need_head = 1`. Relay trả `head_lsn` (LSN commit mới nhất relay đã thấy). Node đặt `replay_until = head_lsn`.
3. **Vòng pull.**
   - Gửi `pull(from_lsn = persisted_lsn, max_rows, max_bytes, wait_ms)`.
   - Áp các frame trả về theo thứ tự. Mỗi transaction được áp đủ mới cập nhật `applied_lsn` trong RAM.
   - Lặp. Nếu không có dữ liệu, relay giữ request tối đa `wait_ms` rồi trả frame kết thúc rỗng.
4. **Ghi offset mỗi giây.** Node ghi `persisted_lsn = applied_lsn` xuống file. Vì mỗi lô append đã commit đồng bộ khi flush, mọi dữ liệu đến `applied_lsn` đã bền trước khi ghi offset.
5. **Replay.** Khi `persisted_lsn < replay_until`, node áp với chế độ upsert (mục 8). Khi vượt `replay_until`, quay về append thường.

## Request

Dùng header wire hiện có (`version = 1`), `op = 8` (`op_pull`), token và chuỗi payload theo định dạng `encodeOpRequest`. Thân payload:

| Trường | Kiểu | Ý nghĩa |
|---|---|---|
| `node` | u16 len + bytes | Tên node trong cấu hình. Relay dùng để lưu cursor `acked`. |
| `from_lsn` | u64 | Offset đã persist của node. Mọi LSN nhỏ hơn được xem là đã nhận. |
| `applied_lsn` | u64 | Offset đã áp trong RAM. Dùng cho định tuyến đọc (thay `waitLsn`). |
| `max_rows` | u32 | Số dòng tối đa mỗi response (mục 7). |
| `max_bytes` | u32 | Số byte tối đa mỗi response. |
| `wait_ms` | u32 | Thời gian relay được giữ request khi không có dữ liệu. |
| `flags` | u8 | Bit 0: `need_head`. |
| `epoch` | u16 len + bytes | Epoch node đang giữ. Rỗng nếu chưa có. Dùng để phát hiện relay đổi slot. |

## Response

Response là chuỗi frame theo định dạng `writeFrame` (`kind`, `u32 len`, `payload`). Kết thúc bằng frame `E`. Có lỗi thì trả frame `X` và đóng kết nối.

| Frame | Payload | Ý nghĩa |
|---|---|---|
| `H` | `head_lsn` u64, `oldest_lsn` u64, `epoch` (u16 len + bytes) | Có khi `need_head = 1`. `oldest_lsn` là LSN nhỏ nhất relay còn giữ. |
| `T` | `commit_lsn` u64, `part` u32, `last` u8 | Bắt đầu một đoạn transaction. `part` đánh số đoạn khi bị tách (mục 7). |
| `R` | `schema\0table\0`, `ncols` u16, `kinds[ncols]`, `upsert` u8, `nrows` u32, các cell (`encodeRowsFrame`) | Một khối dòng cho một bảng. Cùng định dạng cell với append hiện tại. |
| `L` | SQL DDL (bytes) | Một câu DDL, node thực thi như hiện nay. |
| `E` | `next_lsn` u64, `more` u8 | Kết thúc response. `next_lsn` là LSN node nên dùng cho pull kế tiếp (không cần tự tính). |
| `X` | `code` u8, msg | Lỗi. Mã: `1` không hợp lệ, `2` gap (`from_lsn < oldest_lsn`), `3` epoch không khớp, `4` nội bộ. |

Quy tắc:
- Frame `T` đứng trước mọi `R` và `L` của cùng transaction. Các frame của một transaction nằm liên tiếp.
- Trong response, các transaction có `commit_lsn` tăng dần.
- `next_lsn` luôn là `commit_lsn` của transaction cuối đã trả đầy đủ, hoặc `from_lsn` nếu không có dữ liệu.

## Relay: phục vụ pull

- Bộ nhớ: danh sách transaction đã commit, mỗi phần tử có `commit_lsn`, các frame đã mã hóa, kích thước byte. Sắp theo `commit_lsn` (khớp với `Sink` hiện có, thêm chỉ mục theo LSN).
- Cursor: mỗi node có `acked = from_lsn` của pull gần nhất. Chỉ cập nhật tăng, không lùi.
- Xóa: khi `min(acked)` tăng, xóa các transaction có `commit_lsn < min(acked)`.
- Slot: `confirmed_flush_lsn = min(acked)` trong các node hoạt động. Node chưa pull lần nào thì dùng LSN bắt đầu slot.
- Không có node nào: slot không được confirm, WAL được giữ. Cần cảnh báo khi backlog vượt ngưỡng.
- Node timeout: nếu một node không pull quá `node_timeout_s` (cấu hình hiện có), relay đánh dấu `removed` như hiện nay và không tính `acked` của node đó nữa. Node đó sẽ phải bootstrap lại nếu quay lại.
- Gap: nếu `from_lsn < oldest_lsn`, trả `X` mã 2. Node không tự sửa được; phải bootstrap lại.

### Đóng gói response

- Relay thêm transaction theo thứ tự cho đến khi đủ `max_rows` hoặc `max_bytes`. Không cắt giữa chừng nếu transaction nhỏ hơn giới hạn.
- Transaction lớn hơn `max_rows × 4` được tách thành nhiều đoạn `T` có `part` tăng dần. `last = 1` ở đoạn cuối.
- Khi tách, node áp các đoạn trong RAM nhưng `applied_lsn` chỉ tăng khi có đoạn `last`. Nếu crash giữa các đoạn, lần replay sau pull lại từ `persisted_lsn` (trước transaction đó) nên các đoạn đã áp bị trùng. Vì vậy đoạn bị tách luôn được coi là thuộc chế độ replay (mục 8).

## Node: áp dữ liệu

- Mỗi frame `R` gọi appender (`duckdb_appender_create`, `begin_row`, `append_varchar`, `end_row`, `flush`, `destroy`) như hiện nay. Không có BEGIN/COMMIT.
- Frame `L` chạy SQL DDL bằng `execNode`.
- Chỉ sau khi xử lý xong `T` cuối đoạn (`last = 1`), node đặt `applied_lsn = commit_lsn`.
- Lỗi appender: dừng vòng pull, không cập nhật `applied_lsn`, thử lại sau `retry_backoff_ms`. Dữ liệu đã áp một phần của lô lỗi sẽ được replay (mục 8).

## Offset file và thứ tự ghi

- Node ghi `persisted_lsn = applied_lsn` mỗi `persist_interval_ms`.
- Thứ tự bắt buộc: dữ liệu được commit (appender flush) rồi mới cập nhật `applied_lsn` rồi mới ghi file. Không ghi `applied_lsn` trước khi dữ liệu bền.
- Ghi file: `tmp` → `write` → `fsync(tmp)` → `rename` → `fsync(thư mục)`.
- File hỏng hoặc thiếu: node không tự suy ra offset. Phải bootstrap lại (không được coi là 0 nếu relay đã xóa dữ liệu).

## Chế độ replay (chống trùng)

- Khi khởi động, `replay_until = head_lsn` nhận từ `H`. Mọi transaction có `commit_lsn ≤ replay_until` có thể đã được áp trước crash.
- Trong chế độ replay, bảng có khóa chính được ghi bằng upsert (`INSERT OR REPLACE` qua bảng stage, như `appendUpsert` hiện có). Frame `R` có cờ `upsert = 1`.
- Thoát chế độ replay khi `applied_lsn ≥ replay_until`.
- Bảng không có khóa chính trong chế độ replay: **chưa quyết định** (xem mục Câu hỏi mở).

## Cấu hình node

```yaml
nodes:
  - { name: b1, uri: "node:host:9530", token_file: ..., appender: true,
      pull: { max_rows: 20000, max_bytes: 8388608, wait_ms: 500,
              persist_interval_ms: 1000, offset_file: /var/lib/duck/b1.offset } }
```

- `max_rows`: 1.000–100.000. Giá trị mặc định 20.000. Chọn theo bộ nhớ máy, không chọn theo thông lượng (ADR này không đo được thông lượng theo kích thước).
- `persist_interval_ms`: tối thiểu 100 ms. Mặc định 1000 ms.
- `offset_file` phải nằm trên ổ không phải tmpfs.

## Kiểm thử

- Unit: encode/decode từng frame; relay trả đúng thứ tự và đúng ranh giới theo `max_rows`; `acked` và xóa bộ nhớ đúng; gap trả mã 2.
- Tích hợp: relay thật + node thật, pull N dòng, checksum khớp (cùng bench hiện có).
- Crash: `kill -9` node giữa chừng một đợt pull, khởi động lại, checksum khớp và không có dòng trùng ở bảng có khóa chính.
- Chậm: một node dừng pull, kiểm tra backlog và cảnh báo; node quay lại, xác nhận vượt qua `node_timeout_s` thì phải bootstrap lại.
- Hồi quy: node không phải appender vẫn đi đường cũ cho đến khi chuyển hết.

## Không làm trong ADR này

- Không thay đổi đường đọc SQL trên node không appender.
- Không đổi cách bootstrap copy (vẫn dùng ADR 0007).
- Không thêm queue bền trên relay: slot đảm nhiệm vai trò đó.

## Câu hỏi mở

1. **Bảng không có khóa chính trong chế độ replay:** (a) từ chối khởi động node cho đến khi bảng có khóa chính, hay (b) chấp nhận trùng và ghi cảnh báo, hay (c) đưa vào danh sách bảng cần bootstrap lại khi crash?
2. **Đoạn transaction bị tách:** có chấp nhận đường này hay đặt giới hạn cứng để không bao giờ tách (từ chối transaction quá lớn)?
3. **Đường push cũ:** giữ song song cho node không phải appender, hay bỏ hẳn sau khi pull ổn định?
4. **Port của relay:** dùng một port cố định trên relay, hay đăng ký theo `node`?
