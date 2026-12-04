# ADR 0001: Đồng bộ dữ liệu DuckDB bằng event log trên Redis

- **Trạng thái:** Superseded bởi [ADR 0002](0002-postgres-source-redis-bus.md) (2026-12-04). Các mục về Redis là nguồn sự thật và Lua optimistic concurrency không còn hiệu lực.
- **Ngày:** 2026-12-04

## Bối cảnh

- Có 5–20 node con, mỗi node có một DuckDB local.
- Mục tiêu: mọi node đều có toàn bộ dữ liệu. Redis là nguồn sự thật, DuckDB là bản chiếu.
- Lưu lượng dự kiến 1k–50k event/giây.
- Cùng một record có thể bị sửa ở nhiều node đồng thời.
- Chấp nhận mất vài giây dữ liệu Redis khi crash, vì producer giữ hàng đợi retry.
- Chưa có WAL shipping hay DuckLake: WAL của DuckDB là cấu trúc nội bộ không ổn định, DuckLake đòi hỏi catalog SQL và storage chung.
- Ngôn ngữ: **Zig**. Redis được gọi qua **hiredis (C)**. DuckDB được gọi qua C API.

## Quyết định

1. **Một node Redis**, bật AOF với `appendfsync everysec`, `maxmemory-policy noeviction`. Không dùng Sentinel, Cluster hay WAIT.
2. **Một stream** (`events`) làm log. Mỗi node con là một consumer group riêng để nhận đủ mọi event.
3. **Hash** `rec:{type}:{id}` lưu trạng thái hiện tại, dùng cho tra cứu tức thời theo id.
4. **Ghi qua Lua script atomic**: kiểm tra `expected_version`, `XADD` event, cập nhật hash và version trong một lần thực thi. Nếu version lệch thì **từ chối và báo lỗi cho người dùng**. Event đó **bị loại khỏi hàng đợi retry**, không thử lại tự động.
5. **Event** gồm: `event_id` (ULID), `entity_type`, `entity_id`, `op` (`upsert` | `delete`), `version`, `ts`, `payload` (JSON).
6. **Consumer** trên mỗi node: đọc batch bằng `XREADGROUP`, áp vào DuckDB trong một transaction, lưu stream ID cuối vào bảng `_sync_offset` cùng transaction, rồi mới `XACK`. Áp dụng `INSERT OR REPLACE` hoặc `MERGE` theo id, và bỏ qua event có version không lớn hơn version đã lưu.
7. **Event hỏng** (không parse được, vi phạm schema) chuyển sang stream `events:dead`, không chặn consumer.
8. **Snapshot mỗi node tự làm, giữ 2 bản.** Snapshot là bản sao file DuckDB của node, kèm `_sync_offset` bên trong. Bản sao được tạo từ **bản sao đọc** (không chặn consumer). Node mới hoặc node lệch nạp snapshot rồi replay từ stream ID trong `_sync_offset`.
   - **Kích hoạt chính theo dung lượng:** khi lượng event kể từ snapshot gần nhất vượt **X MB** (đo bằng `MEMORY USAGE` hoặc tổng payload).
   - **Dự phòng theo thời gian:** nếu quá **N giờ** chưa snapshot, vẫn snapshot. Mục đích là không để một node ngừng consumer ghim stream vô hạn.
   - Giá trị X và N chưa chốt, cần số liệu RAM và tải.
9. **Trim stream theo RAM, nhưng không vượt snapshot cũ nhất còn dùng.** Nếu RAM đầy mà không trim được, Redis **từ chối ghi và báo lỗi** (`noeviction`).
10. **Producer** giữ hàng đợi retry bền vững ở local (DuckDB hoặc file). Event chỉ được xóa khỏi hàng đợi sau khi Lua trả về thành công, hoặc khi bị từ chối vì xung đột version (mục 4). Khi Redis không khả dụng, producer retry với backoff. **Khi hàng đợi đầy, ứng dụng bị chặn và báo lỗi**, không bỏ event nào.

11. **Giao thức truy vấn: Postgres wire protocol, chỉ đọc.** Mỗi node con mở một endpoint PG wire phục vụ BI tool (Metabase, Grafana) và psql/script. Endpoint đọc từ DuckDB local của node đó.
    - **Ghi không đi qua PG.** Producer dùng API Zig gốc (Lua script, mục 4).
    - Endpoint chạy **trong cùng tiến trình** với consumer, dùng connection đọc của DuckDB, vì DuckDB chỉ cho một process ghi.
    - Phải giả lập một phần `pg_catalog` và `information_schema` để BI tool liệt kê bảng và cột.
    - Kết quả đọc có độ trễ bằng lag của consumer trên node đó.

## Hệ quả

**Thuận lợi**
- Thiết kế đơn giản: không failover, không relay, không replication lag.
- Ghi atomic trên một node nên hash và stream luôn khớp nhau.
- DuckDB là bản chiếu có thể dựng lại từ snapshot và log.
- Không mất event đã nhận: hàng đợi đầy thì chặn ứng dụng, không bỏ dữ liệu.

**Đánh đổi**
- **Redis là điểm lỗi duy nhất.** Khi Redis down, mọi ghi dừng. Hàng đợi producer tích lũy, và khi đầy thì ứng dụng bị chặn.
- **Mất tối đa khoảng 1 giây event** khi Redis crash (`everysec`). Event đã được xác nhận nhưng chưa kịp fsync sẽ mất. Cần reconcile nếu có yêu cầu chính xác tuyệt đối.
- **Đĩa Redis hỏng** làm mất AOF. Khi đó phục hồi từ snapshot và từ hàng đợi retry của producer, không đảm bảo đủ.
- **Từ chối ghi khi RAM đầy** làm dừng toàn hệ thống. Cần giám sát bộ nhớ và cảnh báo trước khi chạm ngưỡng.
- **Snapshot theo dung lượng** làm tần suất snapshot phụ thuộc tải: tải cao snapshot nhiều hơn, tải thấp ít hơn. Dự phòng theo N giờ giới hạn việc ghim stream khi một node ngừng consumer.
- **Snapshot cũ nhất còn dùng** quyết định mức trim, nên một node chậm snapshot có thể giữ stream lớn cho cả hệ thống.
- **Tải fan-out:** với 50k event/giây và 20 node, một Redis node phải phục vụ khoảng 1 triệu lần giao mỗi giây.
- **Hiredis qua C trong Zig:** phải quản lý bộ nhớ và liên kết thủ công. Cần kiểm thử kỹ luồng `XREADGROUP`, `XACK` và Lua.

**Ảnh hưởng của yêu cầu PG wire**
- Chỉ phần đọc tương thích Postgres. Nếu "mọi API" có nghĩa là cả đường ghi cũng phải theo giao thức Postgres thì ADR này chưa đáp ứng.
- Tra cứu tức thời theo id qua Redis không còn được phơi ra qua PG. Truy vấn theo id qua PG đi vào DuckDB, nhanh cho phân tích nhưng chậm hơn Redis hash.
- Không có server PG wire sẵn cho DuckDB trong C API. Phải tự viết lớp giao thức trong Zig (startup, xác thực, simple query, và extended query nếu client cần prepared statement). Cần đánh giá khối lượng này trước khi cam kết.
- Metabase và Grafana truy vấn `pg_catalog`, nên cần giả lập catalog đủ để chúng hoạt động. Phạm vi cụ thể phải xác định bằng cách thử với từng tool.

## Việc còn mở

- **Xác nhận:** "mọi API" chỉ áp dụng cho đường đọc, không áp dụng cho đường ghi.
- **Phạm vi pg_catalog** cần giả lập cho từng BI tool.
- **Lớp giao thức PG trong Zig:** tự viết hay có thư viện có thể dùng.

- **Ước lượng tải:** kích thước payload trung bình và tần suất ghi đỉnh điểm. Chưa có số liệu, cần đo trước khi chốt ngưỡng RAM.
- **Ngưỡng X MB** (dung lượng event kích hoạt snapshot) và **N giờ** (dự phòng theo thời gian).
- **Ngưỡng RAM và ngưỡng hàng đợi producer** cụ thể (phần trăm bộ nhớ, số event tối đa).
- **Nơi lưu snapshot** (ổ cục bộ, NFS hay object storage).
- **Quy tắc xóa khỏi hàng đợi khi xung đột:** event bị loại có được ghi log lỗi để người dùng xem lại không.

## Các ADR liên quan
- Chưa có. Nếu sau này cần đổi sang Cluster hoặc Sentinel, viết ADR mới và đánh dấu ADR này là Superseded.
