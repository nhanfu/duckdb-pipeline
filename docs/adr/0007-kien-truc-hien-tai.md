# 0007: Kiến trúc hiện tại

Trạng thái: đang dùng. Thay thế phần triển khai của ADR 0005 và 0006; ADR 0002 vẫn đúng về nguồn sự thật (xem `0004-lich-su-thiet-ke.md`).

## Luồng dữ liệu
1. `relay` (worker của extension) đọc slot `duck_slot` bằng pgoutput, ghép giao dịch (`txbatch`) và gọi `Bus.push`.
2. `Bus` ghi vào hàng đợi file (`queue.path`, xem ADR 0006). Commit khi đủ `commit_bytes` (8 MB) hoặc cuối mỗi lượt pump.
3. Mỗi node có một thread riêng (`pipeline.NodeRunner`): kết nối, bootstrap nếu cần, rồi áp dữ liệu qua `dispatcher.Worker` đọc từ `NodeBus` (một `queue.Reader` riêng).
4. Node báo vị trí và thời điểm sống qua `Bus.report`. Relay tính điểm an toàn là min(applied) và xác nhận LSN cho slot.
5. Trạng thái điều khiển được ghi vào `duck_ctl` bởi `control.Control`, qua `Bus.syncControl`.

## Ranh giới và khóa
- `Bus.mu` bảo vệ danh sách node, điểm an toàn, LSN đã xác nhận và kết nối `duck_ctl`. Thứ tự khóa: `Bus.mu` rồi mới tới `Queue.mu`. `Queue` không bao giờ gọi ngược lại `Bus`.
- Relay chỉ gọi `push`, `flush`, `setRel`, `trim`. Thread node chỉ gọi `report`, `readAfter`, `loadRel`.
- `Node` (`client/node.zig`) có hai implementation: `Local` (DuckDB trong tiến trình) và `Remote` (wire tới `duck-node`). Phần chung là giao thức offset và trình tự áp một transaction.
- Mọi xử lý text Postgres (OID, mảng, dòng COPY) nằm trong `pgtext.zig`.

## Hủy và thất bại
- Node không báo trong `timeout_ms` (30 s mặc định) thì bị đánh dấu `removed`. Khi quay lại, node bootstrap từ snapshot Postgres.
- Bootstrap đang chạy được hủy qua `Heartbeat` (`error.Cancelled`), nên `duck_stop` không chờ hết một bảng lớn.
- Node đang nhận transaction lớn (chunk chưa đóng) trả lời "node đang nhận transaction lớn" cho đọc; đọc chuyển qua Postgres.

## Hệ quả đã biết
- Bootstrap đặt offset về `0-0` (ADR 0002), nên node dựng lại sẽ replay toàn bộ hàng đợi còn giữ. Với một transaction lớn (3M dòng) việc replay tốn thời gian. Đổi phạm vi replicate làm mọi node dựng lại. Chưa có cách giới hạn cửa sổ giữ lại.
- Hàng đợi chỉ dùng file. Không còn chế độ RAM, nên `queue.path` bắt buộc khi có node.
- Reader Parquet chỉ đọc file do chính nó ghi (PLAIN, không nén). File ZSTD của DuckDB bị từ chối có chủ đích.

## Kiểm chứng
- `zig build test`: 130 unit test, gồm đọc đồng thời với ghi và gộp, heartbeat từ thread riêng.
- `test/e2e.sh -n 3`: 148 kiểm tra trên ba node.
- `test/isolation.sh`: n3 bootstrap lại 3M dòng trong lúc n1, n2 vẫn nhận marker, không bị đánh dấu removed.
