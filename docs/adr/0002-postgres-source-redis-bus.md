# ADR 0002: Postgres là nguồn sự thật, Redis là bus sự kiện, relay đưa thay đổi sang các node

- **Trạng thái:** Accepted; phần Redis làm bus được thay bởi [ADR 0005](0005-duckdb-queue.md) (2026-12-05)
- **Ngày:** 2026-12-04
- **Thay thế:** ADR 0001 (Redis là nguồn sự thật, producer ghi qua Lua, hàng đợi retry của producer là đường ghi chính)

## Bối cảnh

- Có 5–20 node con, mỗi node có một DuckDB local, dùng để đọc.
- Mọi node cần có toàn bộ dữ liệu.
- Mọi thao tác thêm, xóa, sửa đi vào Postgres. Không còn producer ghi qua Redis, không còn extension.
- App cũ dùng driver Postgres gốc để ghi. Chúng đọc qua endpoint wire protocol của node DuckDB.
- Tra cứu theo id do client app quyết định, không có lớp tra cứu riêng.
- Sau mỗi ghi, app cần đọc lại được kết quả đó (read-after-write).
- Lưu lượng dự kiến 1k–50k thay đổi/giây.
- Ngôn ngữ: **Zig** cho toàn bộ logic, gồm extension Postgres, relay (gộp trong extension), consumer và snapshot trên node DuckDB. Gọi C qua ABI (libpq, hiredis, DuckDB C API, header Postgres).
- **Ngoại lệ duy nhất:** một file C mỏng (shim, vài chục dòng) cho extension Postgres, chỉ để bọc macro của Postgres (`PG_MODULE_MAGIC`, `PG_FUNCTION_INFO_V1`, `PG_GETARG_*`) và `ereport`/`elog`. Mọi logic vẫn bằng Zig. Shim được biên dịch bằng `zig cc`.

## Quyết định

1. **Postgres là nguồn sự thật duy nhất.** Mọi ghi đi vào Postgres bằng driver Postgres thông thường. Optimistic concurrency dùng `UPDATE ... WHERE version = $expected` trong Postgres.

2. **Relay đưa thay đổi từ Postgres sang Redis, gộp vào extension Zig.** Relay chạy như background worker của Postgres, cùng extension định tuyến đọc (quyết định 10). Không còn tiến trình relay riêng. Relay:
   - Kết nối vào **một** logical replication slot (plugin `pgoutput`) và nhận thay đổi theo đúng thứ tự commit.
   - Đóng gói mỗi thay đổi thành event gồm bảng, khóa, loại thao tác (insert, update, delete), dữ liệu, version và LSN.
   - `XADD` vào stream `events` trên Redis, theo đúng thứ tự LSN.
   - Relay chỉ xác nhận LSN về Postgres (feedback) khi dispatcher đã đẩy xong event tới **mọi node đang hoạt động** đến LSN đó. Đây là điều kiện để Postgres được phép xóa WAL. Vì vậy slot là nguồn phục hồi cuối cùng, không chỉ Redis.
   - Sau khi restart, relay tiếp tục từ vị trí của slot. Event có thể được ghi hai lần, nên consumer phải khử trùng lặp theo LSN.

3. **Redis là bus phân phối và chỉ mục, không phải nguồn sự thật:**
   - Stream `events`: bộ đệm giữa relay và dispatcher. Dispatcher giữ vị trí riêng cho từng node, không dùng consumer group.
   - Hash `rec:{type}:{id}`: trạng thái mới nhất theo id, do relay cập nhật cùng LSN. Dùng cho tra cứu nhanh nếu client app chọn đường này.
   - Redis chạy một node, bật AOF `appendfsync everysec`, `maxmemory-policy noeviction`. Không Sentinel, không Cluster.

4. **Extension đẩy event tới node, không có consumer trên node.** Dispatcher trong extension đọc stream `events` theo vị trí riêng của từng node, sinh câu lệnh áp dụng (MERGE, DDL) và gửi tới node qua Quack (libduckdb). Mỗi lô được áp trong một transaction trên node, cùng lúc cập nhật `_sync_offset`. Dispatcher chỉ tiến vị trí của node sau khi transaction đó được commit trên node. Event có LSN không lớn hơn `_sync_offset` của node bị bỏ qua. Node không cần mã riêng, chỉ cần schema và `_sync_offset`.

5. **Mất dữ liệu trong Redis được phục hồi từ WAL, không bootstrap lại.** Vì slot chỉ tiến sau khi mọi node đã nhận, mọi event Redis làm mất chưa được xác nhận bởi tất cả node, nên vẫn nằm trong WAL. Khi Redis mất vài giây do crash, relay đọc lại slot từ vị trí đã xác nhận và `XADD` lại. Dispatcher bỏ qua event mà node đã có (theo LSN trong `_sync_offset`). Không còn trường hợp node bị lệch do gap.

5b. **Node không nhận được push trong thời gian dài bị loại khỏi nhóm.** Dispatcher bỏ vị trí của node đó, Redis được phép trim theo các node còn lại. Khi node quay lại, nó bootstrap từ snapshot Postgres rồi nối vào stream từ LSN của snapshot.

6. **Node DuckDB phục vụ đọc bằng Quack (`quack_serve`), chạy chung tiến trình với consumer.** Không tự viết endpoint PG wire. Ghi không đi qua Quack. Consumer và Quack server cùng giữ một instance DuckDB, nên không cần đồng bộ giữa hai tiến trình.

7. **Read-after-write bằng token LSN.**
   - Sau mỗi commit, app nhận LSN commit từ Postgres.
   - Khi đọc từ node DuckDB, app gửi LSN này qua tham số phiên (đề xuất: `SET app.min_lsn = '...'`).
   - Extension đọc `_sync_offset` của node qua Quack và chờ đến khi đạt LSN, hoặc trả lỗi sau timeout. Không cần hàm phía node.

8. **Khi Postgres không khả dụng, hệ thống tạm dừng ghi.** Postgres là cửa ngõ của mọi ghi, nên không có hàng đợi tạm ở client hay producer. Client app nhận lỗi kết nối và xử lý như với bất kỳ ứng dụng Postgres nào. Không có event nào được ghi ra ngoài Postgres khi nó không khả dụng.

9. **Snapshot mỗi node theo dung lượng event chưa snapshot, dự phòng theo N giờ, giữ 2 bản.** Snapshot là bản sao file DuckDB, copy từ bản sao đọc, mang theo LSN trong `_sync_offset`. Trim stream không vượt snapshot cũ nhất còn dùng. Khi RAM Redis đầy, Redis từ chối ghi, relay dừng và không xác nhận LSN, nên Postgres giữ WAL.

10. **Extension Postgres (C, PGXS) định tuyến đọc tới node DuckDB bằng hook.**
   - App luôn kết nối tới Postgres, cho cả ghi và đọc. Extension chặn các truy vấn đọc (SELECT) trên bảng đã replicate và chuyển SQL tới node được chọn qua Quack (client của giao thức Quack, không phải libpq). Client này là libduckdb nhúng trong extension. Kết quả trả về app như thể đến từ Postgres.
   - **Ghi không bị chặn**, đi thẳng vào bảng thật của Postgres.
   - **Read-after-write:** extension ghi nhận LSN commit gần nhất của mỗi session (qua callback sau commit). Trước khi gửi một SELECT tới node, extension đặt `SET app.min_lsn` cùng session với node, node chờ đến khi đã áp đủ LSN.
   - **Quy tắc không định tuyến** (đọc từ Postgres thay vì node):
     - Trong transaction đang có ghi chưa commit.
     - Truy vấn có `FOR UPDATE`, hàm volatile, hoặc tham chiếu bảng không được replicate.
   - **pg_catalog cho BI:** BI kết nối tới Postgres, nên `pg_catalog` là của Postgres thật. Không cần giả lập catalog trên node.
   - Node chỉ cần nhận SELECT, lệnh `SET`, và chờ LSN. Phạm vi giao thức wire trên node thu hẹp đáng kể.

11. **Dialect:** mọi truy vấn đọc đều định tuyến tới node. Nếu node trả lỗi "không hỗ trợ" (lỗi cú pháp hoặc hàm không có), extension tự động chạy lại truy vấn trên Postgres. Chỉ rơi về Postgres khi chưa trả dòng nào cho app. Lỗi dữ liệu thật (ví dụ vi phạm ràng buộc khi đọc) không rơi về, mà trả lỗi.

12. **DDL được replicate.** Logical replication không truyền DDL, nên dùng event trigger `ddl_command_end` ghi một dòng vào bảng `_ddl_log` trong cùng transaction với DDL. `_ddl_log` nằm trong publication, nên DDL đi cùng luồng thay đổi và giữ đúng thứ tự commit. Node áp DDL vào DuckDB trước khi áp các thay đổi sau nó.

13. **Phạm vi: toàn bộ cơ sở dữ liệu.** Bootstrap không đi qua Redis, vì khối lượng dữ liệu ban đầu có thể lớn hơn RAM. Node mới (hoặc node lệch) lấy snapshot nhất quán trực tiếp từ Postgres (export snapshot của replication slot hoặc `pg_dump` cùng snapshot), rồi nối vào stream từ đúng LSN của snapshot đó.

## Hệ quả

**Thuận lợi**
- Postgres chỉ có một slot và một WAL sender, không phụ thuộc số lượng node. Thêm hoặc bớt node không cần cấu hình trên Postgres.
- Redis mất dữ liệu không dẫn đến bootstrap lại: WAL trên Postgres là nguồn phục hồi.
- Node mới hoặc node lệch catch up từ stream trong khoảng RAM cho phép, không cần kết nối lại slot.
- Không còn hai nguồn sự thật. Xung đột do Postgres xử lý.
- App cũ ghi bằng driver Postgres gốc, không đổi nhiều.
- Event được suy ra từ thay đổi hàng, không do producer tự định nghĩa.

**Đánh đổi**
- **Postgres là điểm quan trọng nhất.** Cần sao lưu, replica và giám sát. Mất Postgres là mất nguồn sự thật.
- **Relay là thành phần trung tâm của đường đồng bộ.** Khi relay dừng, dữ liệu ngừng lan tỏa tới node, và WAL trên Postgres tăng.
- **Redis mất vài giây được bù từ WAL.** Với `everysec`, phần mất được replay từ slot. Đổi lại, slot phải giữ WAL cho đến khi node chậm nhất nhận xong, nên node chậm làm WAL tăng trên Postgres. `appendfsync always` không còn cần thiết cho tính đúng đắn, chỉ để giảm lượng replay.
- **Replication slot giữ WAL.** Nếu relay dừng lâu, WAL tăng và có thể đầy đĩa. Cần `max_slot_wal_keep_size` và cảnh báo lag.
- **Độ trễ:** Postgres → relay → Redis → node. Thường vài trăm mili-giây đến vài giây. Read-after-write dựa vào token LSN.
- **Relay phải viết và kiểm thử kỹ:** giữ thứ tự, không xác nhận trước khi Redis ghi, phục hồi sau restart.
- **Relay trong tiến trình Postgres (gộp extension):**
  - **Cập nhật extension cần restart Postgres** (nạp `.so` khi khởi động), nên mỗi lần sửa relay là gián đoạn ghi toàn hệ thống. Cần lên lịch bảo trì.
  - **Lỗi trong relay có thể làm sập Postgres.** Bộ nhớ hỏng trong worker kéo theo cả postmaster. Cần kiểm thử bằng sanitizer và cô lập lỗi.
  - **Relay phải tự viết parser cho `pgoutput`** (nhị phân), hoặc dùng `wal2json` để có JSON (cần cài thêm plugin).
  - **Gọi Redis từ C** bằng hiredis. Cần xử lý timeout và kết nối lại trong background worker để không chặn vòng lặp đọc WAL.
  - **Background worker không chạy được nếu Postgres chưa khởi động xong**, và mất vòng đời cùng Postgres.
- **Schema thay đổi phải đi qua CDC.** Thay đổi cột hoặc kiểu dữ liệu cần kế hoạch để không làm vỡ consumer DuckDB.
- **Dựng lại Redis từ Postgres** cần một đường đọc toàn bộ bảng, chưa được thiết kế.

**Rủi ro của Quack**
- **Quack đang ở trạng thái beta.** Tài liệu chính thức nói giao thức, tên hàm, cài đặt và mặc định còn có thể thay đổi. Các nguồn mô tả lịch sử phiên bản không thống nhất, nên phải ghim phiên bản cụ thể.
- **Quack không phải giao thức Postgres.** Client của nó là DuckDB, không phải psql hay driver Postgres. Vì vậy extension trong Postgres phải là một client Quack. Chưa xác minh được có client Zig độc lập không. Phương án khả thi là nhúng libduckdb vào extension và dùng remote qua Quack, nhưng điều này làm tăng kích thước và độ phức tạp của tiến trình Postgres.
- **Token LSN cần hàm phía node.** Việc chờ LSN nằm trên node, nên consumer phải đăng ký một hàm (ví dụ `wait_for_lsn`) để extension gọi trước truy vấn đọc.
- **Quack phơi bày toàn bộ SQL** của session. Cần giới hạn quyền bằng hàm xác thực tùy chỉnh và token.

**Rủi ro của extension đọc**
- **Khác biệt SQL giữa Postgres và DuckDB:** truy vấn được chuyển nguyên văn tới node, nên hàm hoặc cú pháp chỉ có ở Postgres sẽ lỗi. Cần danh sách tương thích hoặc cơ chế từ chối rõ ràng.
- **Extension C nằm trong tiến trình Postgres:** lỗi trong hook có thể làm sập backend. Phải kiểm thử kỹ và có chế độ tắt định tuyến để đọc thẳng từ Postgres.
- **Đọc phụ thuộc Postgres:** khi Postgres không khả dụng, đọc cũng dừng. Phù hợp với quyết định tạm dừng ở trên.
- **Node chậm:** nếu node không đạt LSN trong timeout, cần quyết định trả lỗi hay rơi về đọc từ Postgres.

## Việc còn mở

- **Phân loại lỗi của node** để quyết định rơi về Postgres: cần danh sách mã lỗi DuckDB tương ứng với "không hỗ trợ".
- **Ánh xạ kiểu dữ liệu** Postgres sang DuckDB: array, jsonb, enum, numeric, timestamptz, và các kiểu khác đang dùng.
- **Bảng không có khóa chính:** cần `REPLICA IDENTITY FULL` để update và delete có đủ dữ liệu cũ. Chi phí là WAL lớn hơn.
- **Sequence:** giá trị sequence không được replicate qua logical replication, nên cần quyết định cách node biết giá trị tiếp theo (thường không cần, vì ghi luôn qua Postgres).
- **Thời gian bootstrap** cho dữ liệu lớn, và việc có cần giới hạn băng thông khi nạp snapshot.
- **Cảnh báo DDL:** DDL không tương thích giữa Postgres và DuckDB (ví dụ kiểu đặc thù) cần xử lý, có thể dừng node và báo lỗi.
- **Chính sách chọn node:** round-robin, theo lag, hay ghim theo bảng.
- **Timeout LSN** và hành vi khi quá hạn (lỗi hay rơi về Postgres).

- **Phạm vi bảng** được replicate, và cách bootstrap ban đầu (snapshot từ Postgres hay từ node khác).
- **Thư viện:** libpq và logical replication từ Zig qua C, cần kiểm chứng.
- **Ngưỡng `max_slot_wal_keep_size`** và ngưỡng cảnh báo lag.
- **Sự kiện xóa** qua CDC: có cần tombstone cho node đọc chậm không.
- **Extension Postgres bằng Zig + shim C:** cần prototype để xác minh: build `.so` đúng phiên bản Postgres, hook và background worker hoạt động, `ereport(ERROR)` không làm hỏng trạng thái Zig.
- **Ngưỡng X MB, N giờ** của snapshot, và ngưỡng RAM Redis.
