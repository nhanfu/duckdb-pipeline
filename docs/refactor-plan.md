# Kế hoạch refactor duck

Ngày: 2026-12-06. Nhánh: `feat/duckdb-queue`.

Tài liệu này là kế hoạch làm việc. Mục tiêu: giảm code thừa, chốt một đường xử lý cho mỗi việc, và tách vòng lặp relay khỏi các thao tác chặn (bootstrap, áp chunk) để một node không làm các node khác hết hạn heartbeat.

## Nguyên tắc

- Mỗi bước là một commit riêng, có test (`zig build test`, 124 test hiện tại) và, khi đụng replication, có kiểm chứng đầu-cuối: số dòng và md5 khớp Postgres trên cả 3 node, cờ `removed` đều `false`.
- Mọi thao tác thay đổi publication hoặc cài lại extension làm trên hệ thống đang chạy phải kiểm tra trước: không có walsender đang dùng, và đã có sẵn đường khôi phục. Đã có một lần `DROP PUBLICATION` làm `duck_pub` biến mất trong vài giây khi relay đang chạy.
- Không thêm comment vào code (quy tắc của dự án).
- Không dùng `EXCEPT` trong `CREATE PUBLICATION ... FOR ALL TABLES`: PostgreSQL 18 ở máy này không hỗ trợ.
- Phụ thuộc hệ thống: `libyaml-dev` (build), `libpq`, `libduckdb`. Ghi rõ khi triển khai máy mới.

## Trạng thái hiện tại

| Bước | Nội dung | Trạng thái |
|---|---|---|
| 1 | Loại `duck_ctl` khỏi luồng replicate | Xong, commit `1c5900c`, lọc ở relay (không đổi publication) |
| 2 | Chốt một nguồn cấu hình, bỏ đường bootstrap thừa | Đã làm: YAML là nguồn duy nhất (GUC `duck.nodes`, `duck.queue_path` đã bỏ), bootstrap còn `copy_sql` và `copy_append`, parser YAML dùng libyaml. e2e `-n 3`: 149 kiểm tra đạt, 0 lỗi |
| 3 | Gộp hàng đợi về một đường file | Đã làm (`8ba659b`): không còn chế độ RAM; ghi theo ngưỡng 8 MB và cuối mỗi lượt pump; compaction gộp 16 segment cũ nhất khi vượt 64; `queue.zig` đọc/ghi bằng `parquet.zig`, không DuckDB. e2e 3 node: 148 kiểm tra đạt. Queue cũ (ZSTD) không đọc được, cần xóa khi nâng cấp |
| 4 | Worker theo node, heartbeat không phụ thuộc vòng lặp | Đã làm (`5adca01`): mỗi node một thread với `Reader` riêng; `Bus` có mutex và cờ wake; `touchAll` đã xóa. Unit 130/130, e2e 3 node 148 kiểm tra đạt, `test/isolation.sh` 10/10 |
| 5 | Refactor `client/node.zig`, `nodesrv.zig`, gom bộ xử lý text | Đã làm, năm mục, mỗi mục một commit (`20b4af2`, `591c9aa`, `594deae`, `d06dec5`, `7dacc3a`). Chi tiết ở phần bước 5 |

Ghi chú về bước 1: kế hoạch ban đầu là bỏ `node_flag` và `scope` khỏi `duck_pub`. Không làm được vì PG 18 không có `EXCEPT`. Lọc ở relay đạt cùng kết quả cho hàng đợi (message `U` của `duck_ctl` về 0), nhưng WAL của các bảng này vẫn được sinh ra. Nếu muốn bỏ hẳn, cần đổi publication sang danh sách bảng tường minh, và phải làm trong một bước riêng có kế hoạch rollout.

## Bước 2: một nguồn cấu hình, một đường bootstrap

**Vấn đề**
- Danh sách node đến từ ba nơi: GUC `duck.nodes`, file YAML qua `duck.config_file` (`appconfig.zig`, 804 dòng, kèm `yaml.zig`, 313 dòng), và bảng `duck_ctl.scope`.
- `bootstrap.zig` có ba chế độ: `fetch_sql`, `copy_sql`, `copy_append`. Chỉ `copy_append` là đường chuẩn cho node từ xa. `fetch_sql` và `copy_sql` còn dùng cho node cục bộ và benchmark.

**Việc cần làm**
1. Chốt nguồn sự thật: đề xuất YAML là nguồn duy nhất; GUC `duck.nodes` và `duck.queue_path` chỉ còn là giá trị dự phòng hoặc bị bỏ. Ghi rõ quyết định vào một ADR mới.
2. Xác định ai còn đọc GUC `duck.nodes` (ext.zig, e2e.sh) và chuyển sang YAML.
3. Bootstrap: giữ `copy_append` cho node từ xa, `copy_sql` cho node cục bộ (node cục bộ không có appender). `fetch_sql` đã bỏ: bench không cần để so sánh.

**Rủi ro**
- Bootstrap bọc transaction cho node từ xa đã từng làm hỏng bootstrap (commit `9ec83e9`, đã revert ở `8b8704e`). Mọi thay đổi bootstrap phải có test trên node từ xa, không chỉ node cục bộ.

**Kiểm chứng**
- Test bootstrap pass cả hai đường còn lại.
- Reset đầy đủ, bootstrap 3 node, số dòng và md5 của `rw.big1`, `rw.big2` khớp Postgres.

## Bước 3: hàng đợi một đường file

**Vấn đề**
- `queue.zig` có 6 chỗ rẽ theo `mem` (RAM), `bus.zig` và `relay.zig` cũng phải biết hai chế độ. Mỗi chế độ có test riêng.
- Chế độ RAM chỉ dùng khi có một node. Chế độ file đã đủ nhanh để dùng luôn cho một node (đo trong ADR 0006).
- Số file segment lớn: mỗi commit (256 message) tạo một file. Compaction (`mergeWindow`) phải gánh việc này.

**Việc cần làm**
1. Bỏ chế độ RAM khỏi production. Giữ một đường file duy nhất; test dùng thư mục tạm.
2. Đổi trigger ghi từ số message sang kích thước (ví dụ 8 MB hoặc 64k message), để giảm số file mà không cần compaction thường xuyên.
3. Đơn giản hóa compaction: một ngưỡng theo số file, một cửa sổ, không cần chọn cửa sổ theo số dòng nếu không đo được lợi ích.
4. **Bộ ghi và bộ đọc Parquet tự viết** thay cho DuckDB (`COPY ... TO`, `read_parquet`). DuckDB vẫn dùng cho DB của node, chỉ bỏ khỏi đường I/O của queue. Phạm vi tối thiểu:
   - Ghi: một row group, ba cột bắt buộc (`seq` INT64, `lsn` INT64, `msg` BYTE_ARRAY), mã hóa PLAIN, không có definition level (cột `REQUIRED`), footer thrift compact theo đặc tả Parquet.
   - Đọc: chỉ đọc đúng định dạng trên (file do chính ta ghi) và kiểm tra magic `PAR1`, số dòng, kiểu cột; từ chối mọi thứ khác bằng lỗi rõ ràng.
   - Nén: bắt đầu không nén. Quyết định ZSTD sau khi đo kích thước file và thời gian ghi. Nếu cần ZSTD, dùng thư viện hệ thống như libyaml (liên kết qua `c.h`).
   - Module đề xuất: `src/parquet.zig` (ghi, đọc, thrift), tách khỏi `queue.zig` (chính sách segment, trim, compaction).
   - Kiểm chứng: DuckDB đọc được file do bộ ghi của ta sinh ra (đã kiểm với `rels.parquet` của e2e: 31 dòng, đúng `oid` và `raw`). Bộ đọc chỉ nhận file không nén, PLAIN, do chính ta ghi; file DuckDB ghi với ZSTD bị từ chối có chủ đích (lỗi `BadParquet`), không cố đọc.
   - `rels.parquet` và các `read_parquet` trong `compact()` và `readAfter()` đổi sang bộ đọc mới.

**Rủi ro**
- Một node sẽ ghi file Parquet, tốn I/O hơn RAM. Đo trước khi bỏ: thời gian từ commit tới node có dữ liệu, một node và ba node.
- Queue có trạng thái trên đĩa (`meta`, `rels.parquet`). Khi đổi định dạng trigger, cần reset queue, không đọc tiếp file cũ.

**Kiểm chứng**
- Test queue (`queue.test`, `pipeline.test` các trường hợp hàng đợi file) pass.
- Đo lại 3M dòng một transaction: thời gian và số file tạo ra, so với trước. **Đã đo** (xem Kết quả đo bên dưới).

## Bước 4: worker theo node, heartbeat không phụ thuộc vòng lặp

Đây là bước quan trọng nhất và có rủi ro cao nhất.

**Vấn đề đã thấy trong thực tế**
- Bootstrap và áp chunk chạy đồng bộ trong vòng lặp `relayLoop` (`ext.zig`). Khi một node bootstrap ~3M dòng, các node khác không được phục vụ và có thể hết hạn `node_timeout_ms` (30 s), bị đánh dấu `removed`, rồi bootstrap lại.
- Đã vá bằng `Bus.touchAll` (commit `9c72227`). Đây là vá triệu chứng: node không được phục vụ vẫn được coi là còn sống, nên một node chết thật trong lúc các node khác bootstrap sẽ không bị phát hiện cho tới khi bootstrap xong.
- Đường áp chunk (không phải bootstrap) có cùng vấn đề và chưa được sửa.

**Việc cần làm**
1. Tách mỗi node thành một thread (hoặc một vòng lặp riêng) với hàng đợi lệnh. Relay chỉ đọc slot và đẩy vào queue; thread của node đọc queue và áp dụng.
2. Heartbeat được gửi từ thread của node, độc lập với các node khác. Expire chỉ đánh dấu node không gửi heartbeat trong `node_timeout_ms`, không phải node đang bị vòng lặp chung chặn.
3. Chốt cách chia sẻ trạng thái giữa thread: bus hiện không thread-safe. Đề xuất: mutex (pthread, theo quy ước đã dùng trong `src/client/`) cho `bus` và `nodes`; queue chỉ có một ghi viên (relay).
4. **Mỗi node có một bộ đọc queue riêng** (con trỏ, bộ đệm đọc 8192 dòng, arena scratch). Các thread đọc chung các file segment bất biến, nên không cần khóa khi đọc. Trạng thái dùng chung hiện nằm trong struct `Queue` (`cache`, `scratch`) phải chuyển sang `Reader`. Chỉ `Queue` (relay) được ghi và thay đổi danh sách segment; khi đó thread đọc phải lấy snapshot danh sách segment dưới mutex ngắn.
5. Tắt `touchAll`. **Đã làm** cùng bước 4: hàm và lời gọi đã xóa, không còn test phụ thuộc.

**Kết quả đã đo (bước 4)**
- Mỗi node chạy trên thread riêng (`pipeline.NodeRunner`), `relay` chỉ pump slot, commit queue, sync trạng thái và cắt hàng đợi. `duck_stop` dừng thread (kể cả khi đang bootstrap, nhờ `Heartbeat` trả `error.Cancelled`) rồi mới giải phóng bus.
- `Bus` có mutex (`src/sync.zig`, pthread như `nodesrv.zig`). `Queue` có khóa riêng cho danh sách segment và rels; bộ đọc chụp snapshot dưới khóa và đọc file bất biến ngoài khóa, thử lại khi compaction vừa xóa file.
- Đã kiểm: `test/isolation.sh` (n3 bị đánh dấu bootstrap lại, dữ liệu đã xóa trên n3 được khôi phục đủ 3M dòng trong ~6 s; n1, n2 không bị removed và marker trên n1, n2 không trễ quá 5 giây).
- Phát hiện: sau bootstrap `_sync_offset` về `0-0` (ADR 0002), nên node replay toàn bộ queue còn giữ. Khi có transaction lớn trong cửa sổ giữ lại, replay mất nhiều phút. Đổi phạm vi replicate (DROP/CREATE bảng) làm **mọi** node dựng lại và replay, nên node khác cũng chậm. Chưa xử lý; cần quyết định: giới hạn cửa sổ giữ lại theo thời gian, hoặc ghi LSN snapshot vào `_sync_offset`.

**Rủi ro**
- Thread hóa dễ gây race trên `Bus`, `Queue` (DuckDB và Parquet chỉ một ghi viên), và trạng thái `duck_ctl`.
- Trạng thái DuckDB của relay (`queue.zig`) không được truy cập từ nhiều thread.
- Postgres bgworker (`ext.zig`) là một tiến trình; thread phải được tạo và dừng đúng cách khi `duck_stop`.

**Kiểm chứng**
- Test trường hợp: một node bootstrap 3M dòng trong khi hai node khác vẫn nhận dữ liệu; không node nào bị `removed`.
- Test trường hợp: một node dừng thật; node đó bị đánh dấu `removed` trong `node_timeout_ms`, các node khác không bị ảnh hưởng.
- Đo độ trễ từ commit tới node cho 3M dòng. **Đã đo**: commit 2,4 s; n1, n2, n3 đủ sau 172, 175, 179 s.

## Bước 5: refactor module lớn

Chỉ làm sau khi bước 2–4 ổn định, để tránh thay đổi hai việc cùng lúc.

1. `client/node.zig` (718 dòng, 12 nhánh remote/local): tách interface transport (DuckDB cục bộ, wire tới node từ xa). Mỗi nhánh `if (self.remote)` được chuyển thành một implementation.
2. `nodesrv.zig` (645 dòng): tách handler append (parse block, list value, staging upsert) khỏi dispatch request.
3. Ba bộ xử lý text Postgres (`typemap.zig` escape và mảng, `pgarray.zig`, `copy_text.zig`): gom thành một module (ví dụ `pgtext.zig`), giữ nguyên test.
4. `dispatcher.zig`: hàm `step` (khoảng 100 dòng) trộn đường chunk và đường final. Tách thành hai hàm.
5. `bus.zig` (338 dòng): tách trạng thái điều khiển (`duck_ctl`) khỏi facade của queue.

Mỗi mục là một commit riêng. Không gộp.

**Trạng thái bước 5 (đã làm, mỗi mục một commit, e2e 3 node 148/0 sau từng mục)**
1. `client/node.zig`: `Local` và `Remote` sau `Transport` (`d06dec5`). Mười hai nhánh `remote` còn là các `switch` theo capability; phần offset và trình tự áp dùng chung ở `Node`. Các chỗ gọi dùng `isRemote()`.
2. `nodesrv.zig`: `append` tách thành `appendDirect`, `appendUpsert`, `fillAndFlush`, `writeRows` (`7dacc3a`). Sửa một lỗi rò rỉ: mảng lỗi không còn bỏ qua việc hủy appender.
3. Text Postgres gom vào `pgtext.zig` (`20b4af2`).
4. `dispatcher.step` tách thành `idle`, `applyChunk`, `absorbFinal` (`591c9aa`).
5. Trạng thái `duck_ctl` tách khỏi `Bus` vào `control.zig` (`594deae`). `Bus` giữ nguyên API.

Chưa làm và cần bạn quyết định: xóa ADR 0001/0002 và `docs/duck-architecture.*.json`, `.archify/` (L12). Chưa xóa gì.

## Mục loại bỏ (over-engineering)

Mỗi mục ghi hành động, điều kiện để làm, và rủi ro. Mục có "quyết định" thì chưa xóa cho tới khi bạn chốt.

| # | Đối tượng | Hành động | Điều kiện | Rủi ro / ghi chú |
|---|---|---|---|---|
| L1 | Hàng đợi RAM (`queue.zig`, 6 nhánh `mem`) | **Đã xóa** (bước 3), kèm `canAccept` và backpressure RAM | Đo một node chế độ file: thời gian từ commit tới node có dữ liệu không kém quá mức chấp nhận được | Test cần thư mục tạm. ADR 0005 đặt RAM cho một node, cần đổi ADR |
| L2 | Bootstrap `fetch_sql` | **Đã xóa** (bootstrap.zig, bench) | — | Test bootstrap chạy hai chế độ còn lại |
| L3 | Bootstrap `copy_sql` | **Giữ.** Mặc định đã chọn: node cục bộ không có appender, nên `copy_sql` là đường duy nhất cho nó | — | Nếu sau này bỏ node cục bộ khỏi test thì xem lại |
| L4 | GUC `duck.nodes`, `duck.queue_path` | **Đã xóa** khỏi `ext/duck.c` và `ext.zig`. `duck.config_file` là đường duy nhất | `duckctl load` bắt buộc trước khi relay chạy | Server cũ còn giá trị trong `postgresql.auto.conf` cần `ALTER SYSTEM RESET` (đã làm trên máy này) |
| L5 | Parser YAML tự viết (`yaml.zig`, 313 dòng) | **Đã làm** (commit `f50df55`): giữ YAML, dùng libyaml. `yaml.zig` còn ~160 dòng, API không đổi | Cần `libyaml-dev` trên máy build (đã cài) | Anchor và block scalar nay được đọc; alias vẫn bị từ chối |
| L6 | `duck.tunnel` (stream DataRow, `ext.zig`, `appconfig.zig`, e2e mục 13) | **Giữ (mặc định đã chọn).** Xóa nếu không có workload dùng | Bạn xác nhận không dùng; có số đo chứng minh lợi ích thì giữ | Hiện chỉ e2e kiểm tra. Xóa thì đổi e2e mục 13 |
| L7 | Bộ đệm đọc 8192 (`cache_window`, `queue.zig`) | **Giữ.** Không xóa | — | ADR 0006: không có bộ đệm, đọc theo lô chậm gấp 4 lần |
| L8 | `flush_every`, `safePoint` (`relay.zig`) | **Giữ** `safePoint`. `flush_every` đã thay bằng ngưỡng 8 MB (`commit_bytes`) và commit cuối mỗi lượt pump | Bước 3 đổi trigger ghi | Là phần của đường bền, không phải nhánh thừa |
| L9 | Chọn cửa sổ compaction theo số dòng (`mergeWindow`) | **Đã thay** (bước 3) bằng 16 segment cũ nhất; chưa đo backlog lớn | Đo backlog lớn: số lần ghi lại dữ liệu cũ | Chính `mergeWindow` đã sửa lỗi ghi lại cùng dữ liệu (commit `c17c56e`). Chỉ bỏ khi có số đo thay thế |
| L10 | `Bus.touchAll` | **Đã xóa** (bước 4). Test node chết thật (e2e mục 10) và cách ly bootstrap (`test/isolation.sh`) đạt | — | Là vá triệu chứng cũ (commit `9c72227`) |
| L11 | Control plane trong publication (`duck_ctl` vẫn có WAL) | Giữ phần lọc ở relay. Chỉ đổi publication khi có kế hoạch rollout | Bạn chấp nhận WAL của bảng điều khiển; hoặc chuyển publication sang danh sách tường minh | PG 18 không có `EXCEPT` cho `FOR ALL TABLES` |
| L12 | Tài liệu cũ: ADR 0001, 0002, `docs/duck-architecture.*.json`, `.archify/` | Gom ADR, xóa file sinh ra | Bạn xác nhận không cần giữ | Chưa theo dõi bởi git, không ảnh hưởng code |

Thứ tự xử lý: L4 và L5 cùng bước 2, sau khi chốt L3 và L5 là quyết định của bạn. L1 cùng bước 3. L10 sau bước 4. L6, L11, L12 là quyết định độc lập, làm bất cứ lúc nào sau khi có câu trả lời.

## Tài liệu

- Gom ADR 0001 (Redis) và 0002 vào một ghi chú lịch sử; ghi rõ trạng thái hiện hành trong một ADR mới (kiến trúc hiện tại sau bước 2–4).
- Cập nhật README: danh sách module, lệnh build/test.
- Xóa `.archify/` và các file `docs/duck-architecture.*.json` nếu không cần giữ (hiện là file chưa theo dõi, không phải code).

## Việc chưa biết

- Đã đo độ trễ 3M dòng trên code hiện tại (xem Kết quả đo bên dưới): khoảng 3 phút từ commit tới cả ba node, cao hơn nhiều so với 30 giây đo trước đó. Chưa phân tích thời gian tiêu ở relay, queue, dispatcher hay node; đây là việc tiếp theo nếu cần tăng tốc.

**Kết quả đo (bước 4–5, 3M dòng một transaction)**
- Script: `iso_big` đã có 3M dòng, ghi thêm 3M dòng trong một transaction, poll `count(*)` trên từng node tới 6M.
- Commit trên Postgres: 2,4 s. Node đủ dữ liệu: n1 172 s, n2 175 s, n3 179 s. Lưu ý: vòng poll đếm 6M dòng mỗi 0,2 s có thể cộng thêm thời gian đáng kể vào số này.
- Dựng lại một node từ snapshot 3M dòng (kịch bản cách ly): khoảng 6 s.
- Chi phí replay khi dựng lại (offset `0-0`, replay hàng đợi giữ lại) chưa đo riêng; số trên là luồng bình thường.
- **Nguyên nhân độ trễ đã xác định (log Postgres):** khi một transaction 3M dòng (xóa hàng loạt) đến, một lần gọi `RelayDriver.pump` xử lý tối đa `max_msgs` message và `flushBus` rồi mới gọi `sync`. `sync` là nơi duy nhất gửi standby status cho Postgres. Khoảng đó vượt `wal_sender_timeout` (1 phút), Postgres báo `terminating walsender process due to replication timeout`, relay kết nối lại và nhận lại transaction. Hệ quả: n1 chỉ tiến được vài trăm nghìn dòng mỗi lần kết nối, n2 và n3 chưa bắt đầu.
- **Chưa sửa.** Hướng sửa: gửi `sendStatus` trong vòng xử lý message và sau `flushBus` khi đã quá vài giây kể từ lần gửi trước, không chờ `sync`. Cần thêm test cho đường này.
- Chưa rõ `duck.tunnel` (stream DataRow) có được dùng thật không. Nếu không, bỏ nó trong bước 2.
- Chưa rõ bench có cần `fetch_sql` không.

## Thứ tự đề xuất

Bước 2 → đo lại → bước 3 → đo lại → bước 4 (trước khi làm, viết test trường hợp node chết thật) → bước 5.
