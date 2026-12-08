# ADR 0009: Viết lại từ đầu, đường nóng cột từ Postgres tới DuckDB và duck log cho node con

- **Trạng thái:** Đề xuất
- **Ngày:** 2026-12-07
- **Thay thế:** ADR 0007 (kiến trúc hiện tại) và ADR 0008 (giao thức pull) khi được chấp nhận. ADR 0002 về nguồn sự thật vẫn đúng với bảng ở chế độ Postgres.

## Bối cảnh

Mục tiêu:
1. Replicate Postgres -> DuckDB thật nhanh cho dữ liệu IoT, dùng appender của DuckDB C API.
2. Replicate vào một DuckDB gốc trước, rồi stream thay đổi của DuckDB đó tới các node con.
3. Hai cơ chế: pull cho node mới join, push cho dữ liệu mới.
4. Option `only_write_to_node`: dữ liệu đi tới node mà không được lưu trong Postgres chính.

Số đo hiện tại (100k dòng, batch 10k, cùng máy 12 CPU):

| Đường | Dòng/s |
|---|---|
| Appender native trong tiến trình (người dùng đo) | ~10M |
| Ghi trực tiếp vào node qua wire bằng appender | ~300k |
| Replicate end-to-end, chỉ appender, không BEGIN/COMMIT | ~93–97k |
| Đường SQL (INSERT văn bản) | ~32k |

Nguyên nhân khoảng cách khoảng 100 lần, theo code hiện có:
- **Mọi giá trị đi qua dạng text.** pgoutput chạy `proto_version '1'`, không bật binary (`relay.zig`). Node gọi `duckdb_append_varchar_length` cho từng ô (`nodesrv.writeRows`), nên DuckDB phải cast từ chuỗi cho mọi giá trị.
- **Copy và cấp phát qua nhiều lớp.** Đường đi là pgoutput, `Sink.push` (dupe), `readAfter` (dupe lần nữa vào arena), `txbatch`, cell, `encodeRowsFrame`, socket, `decodeRowsFrame` rồi tới appender theo từng dòng.
- **Mỗi lô là một request.** Mỗi lô phải chờ một vòng request/response, appender được tạo rồi hủy cho từng lô, và offset được ghi bằng một lệnh riêng.
- **Mỗi node có slot riêng** (`walfeed`). Postgres giải mã WAL N lần cho N node, và độ bền của mỗi node bị buộc vào slot.
- **Không có transaction trên node.** Vì vậy khi crash có thể bị trùng dòng, và ADR 0008 phải thêm chế độ replay upsert để vá.

DuckDB không có logical replication. File `.wal` của DuckDB là định dạng nội bộ, thay đổi theo phiên bản và bị cắt khi checkpoint, nên không dùng được làm nguồn stream.

## Quyết định

1. **Tách relay ra khỏi Postgres** thành daemon `duckd` (node gốc). Extension `duck` chỉ còn làm định tuyến đọc (tùy chọn). Đường ghi không cần `shared_preload_libraries`, nên đổi code ở đường ghi không phải restart Postgres.
2. **Một slot duy nhất** cho toàn hệ thống, chạy `proto_version '2'`, `binary 'true'`, `messages 'true'`. Tạm thời `streaming 'off'` (xem Rủi ro).
3. **Đường nóng là cột từ đầu tới cuối.** Bộ giải mã chuyển tuple binary thành lô cột theo đúng layout vector của DuckDB. Root và node con ghi bằng `duckdb_append_data_chunk`. Không còn cell text và không sinh SQL theo từng dòng.
4. **Duck log là change stream của DuckDB gốc.** Log gồm các segment file chứa frame cột đánh số `seq`. Định dạng frame trong log trùng với định dạng gửi qua mạng, nên root gửi đi mà không cần mã hóa lại (có thể dùng `sendfile`).
5. **Log ghi trước, áp sau, đúng một lần nhờ meta.** Thứ tự là ghi log, fsync, rồi áp vào DuckDB trong một transaction gồm dữ liệu và `UPDATE _duck_meta SET seq, pg_lsn`. Node con làm giống hệt. Không cần chế độ replay upsert.
6. **Slot được confirm theo log đã fsync**, không theo trạng thái trong RAM và không phụ thuộc node con.
7. **Pull và push là một giao thức:** `SUBSCRIBE from_seq`, phần cũ đọc từ đĩa, phần mới gửi ngay khi xuất hiện. Node mới join lấy snapshot kèm `seq` rồi subscribe từ `seq` đó.
8. **`only_write_to_node` là cờ theo bảng.** Bảng có cờ này có nguồn sự thật là duck log của root.

## Kiến trúc

### Thành phần

| Thành phần | Vai trò |
|---|---|
| `duckd` (root) | Đọc slot, giải mã, ghi duck log, áp vào DuckDB gốc, phục vụ subscribe, snapshot và ingest trực tiếp. |
| `duck-node` (con) | Subscribe từ root, áp frame vào DuckDB cục bộ, phục vụ đọc. |
| `duckctl` | Cấu hình (YAML), quản lý publication, slot và trạng thái. |
| Extension `duck` (tùy chọn) | Định tuyến đọc (ExecutorRun hook), `duck_wait_seq`. Không tham gia đường ghi. |

### Luồng trong `duckd`

Mỗi khâu là một thread, nối với nhau bằng ring SPSC có giới hạn để tạo áp lực ngược.

1. **reader**: `PQgetCopyData` đọc vào bộ đệm tái sử dụng, không dupe.
2. **decoder**: phân tích pgoutput binary và ghi trực tiếp vào `ColBatch` của từng bảng (arena reset theo lô). Mỗi bảng giữ một lô mở, đóng lô khi đủ `batch_rows` (mặc định 64k), khi gặp commit, hoặc khi chuyển sang (bảng, loại thao tác) khác để giữ thứ tự.
3. **logger**: ghi frame vào segment và fsync theo group commit (`log_flush_ms` mặc định 10 ms hoặc khi đủ `log_flush_bytes`). Sau fsync, cập nhật `durable_seq` và `durable_pg_lsn`, rồi đánh thức các subscriber.
4. **applier**: đọc frame (từ RAM nếu còn, nếu không thì từ đĩa). Mở transaction DuckDB, gọi `append_data_chunk` theo từng khối 2048 dòng, cập nhật `_duck_meta`, rồi COMMIT. Một transaction DuckDB gom nhiều transaction Postgres theo `apply_group_ms` (mặc định 100 ms).
5. **acker**: gửi standby status với `flush = durable_pg_lsn`. Khi không có dữ liệu, đẩy `pg_lsn` lên theo `wal_end` của keepalive, để WAL của các database khác không bị giữ (bài học "safe point" trong ADR 0003).
6. **server**: phục vụ subscribe, snapshot và ingest.

Có tách decode và apply thành hai luồng: decode thuần CPU, còn apply bị giới hạn bởi DuckDB và I/O. Nếu P0 cho thấy decode là nút cổ chai, có thể giải mã song song theo bảng.

### Frame (dùng chung cho log và mạng)

- Header: `magic`, `ver`, `kind`, `seq` u64, `pg_lsn` u64, `table_id` u32, `nrows` u32, `ncols` u16, `crc32c`.
- `kind`:
  - `C`: catalog, ánh xạ `table_id` tới schema, tên và kiểu cột. Thay cho Relation message.
  - `I`: insert.
  - `U`: update, gồm khóa và giá trị mới.
  - `D`: delete, chỉ gồm khóa.
  - `L`: DDL.
  - `B`/`K`: đầu và cuối transaction.
- Cột: kiểu, validity bitmap (u64 như DuckDB), mảng giá trị cố định độ rộng, và với chuỗi thì `offsets u32[n+1]` cộng vùng bytes.
- Bên nhận làm như sau: `duckdb_create_data_chunk`, copy mảng giá trị cố định vào `duckdb_vector_get_data`, copy validity, còn chuỗi thì gán bằng `duckdb_vector_assign_string_element_len`.

### Ánh xạ kiểu (từ binary Postgres sang vector DuckDB)

- `int2/4/8`, `float4/8`, `bool`: đổi thứ tự byte (Postgres dùng big-endian).
- `timestamp(tz)`: cộng 946684800·10^6 µs. `date`: cộng 10957 ngày.
- `numeric`: từ base 10000 sang DECIMAL (int64 hoặc hugeint) theo typmod. Numeric không giới hạn giữ DECIMAL(38,12) như hiện nay.
- `uuid`: sang hugeint với bit dấu được đảo.
- `text`/`varchar`/`jsonb`: giữ nguyên bytes (jsonb bỏ byte phiên bản đầu).
- Mảng, `bytea` và kiểu lạ: đi đường dự phòng qua `pgtext`, ghi VARCHAR để DuckDB cast. Đường này được đo riêng và không tính vào mục tiêu.

### UPDATE và DELETE

Dùng `duckdb_appender_create_query`, mẫu câu lệnh sinh một lần cho mỗi bảng:
- Delete: `DELETE FROM t USING appended_data a WHERE t.pk = a.pk`.
- Update: `INSERT OR REPLACE INTO t SELECT * FROM appended_data`, hoặc `UPDATE ... FROM appended_data`.

Bảng không có khóa chính hoặc REPLICA IDENTITY: chỉ cho phép INSERT. Gặp UPDATE/DELETE thì báo lỗi rõ ràng (xem Câu hỏi mở).

### Duck log, push và pull

- Segment `log/<seq_đầu>.dlog`, mỗi segment tối đa 256 MB. Khi khởi động, root cắt phần đuôi sau frame `K` cuối cùng còn nguyên vẹn (kiểm tra bằng CRC).
- **Khôi phục root:** đọc `_duck_meta.seq`, áp lại log từ `seq` đó tới cuối log, rồi `START_REPLICATION` từ `durable_pg_lsn`. Transaction có `commit_lsn ≤ durable_pg_lsn` bị bỏ qua.
- **Subscribe:** node con gửi `SUBSCRIBE(from_seq = _duck_meta.seq, epoch)`.
  - Nếu `from_seq < log_start` hoặc epoch lệch, root trả `NEED_SNAPSHOT`.
  - Nếu không, root gửi frame từ đĩa. Khi đã tới `durable_seq`, root chờ trên condvar và gửi tiếp ngay khi có frame mới.
  - Catch-up và live là cùng một con trỏ trên cùng một log, nên không có ranh giới chuyển chế độ và không có khe hở hay trùng lặp.
- **Ack của node con:** node con gửi `ACK(seq đã commit)` theo chu kỳ trên cùng kết nối. Root dùng giá trị này để quyết định giữ log (theo chính sách đã chọn) và để định tuyến đọc.
- **Root chỉ gửi frame đã fsync**, nên node con không bao giờ đi trước root.
- **Snapshot (pull):**
  1. Root mở một read transaction DuckDB.
  2. Đọc `_duck_meta.seq` và chạy `COPY (SELECT * FROM t) TO 'snap/<seq>/t.parquet' (FORMAT parquet, COMPRESSION zstd)` cho từng bảng.
  3. MVCC đảm bảo snapshot nhất quán trong khi root vẫn tiếp tục ghi.
  4. Snapshot được cache theo `snapshot_interval` để nhiều node join dùng lại.
  5. Node con tải file về, nạp bằng `INSERT INTO t SELECT * FROM read_parquet(...)` trong một transaction cùng với `_duck_meta.seq = snap_seq`, rồi subscribe từ `snap_seq`.
  6. Log được giữ ít nhất từ `seq` của snapshot mới nhất.
- **Node con không bao giờ bootstrap từ Postgres.** Chỉ root bootstrap từ Postgres.

### Bootstrap root từ Postgres

Dùng lại logic `bootstrap.zig`:
- `CREATE_REPLICATION_SLOT ... EXPORT_SNAPSHOT`, sau đó nhiều kết nối `SET TRANSACTION SNAPSHOT` đọc song song.
- Đọc bằng `COPY (SELECT ...) TO STDOUT (FORMAT binary)`, chia mỗi bảng lớn theo dải `ctid`.
- Giải mã binary COPY bằng cùng bộ chuyển kiểu, ghi thẳng bằng `append_data_chunk`.
- Ghi `_duck_meta.pg_lsn` bằng LSN nhất quán của slot.

### `only_write_to_node`

```yaml
replicate:
  schemas:
    - name: iot
      tables:
        - { name: readings, only_write_to_node: true, ingest: direct }   # direct | pg_message
```

**Ngữ nghĩa**
- Bảng không có dữ liệu trong heap Postgres. Nguồn sự thật là duck log và DuckDB gốc.
- Không bao giờ ghi ngược từ node về Postgres. Hệ thống chỉ chạy một chiều.

**Cách nạp `ingest: direct`**
- Client gửi frame `I` dạng cột tới `duckd` qua lệnh `INGEST`.
- Root gán `seq`, ghi log, fsync, rồi ack cho client với `seq` đó.
- Tùy chọn `ack_replicas: k`: root chỉ ack client khi đã có k node con ack `seq` đó.

**Cách nạp `ingest: pg_message`**
- Postgres có bảng giả cùng tên với trigger BEFORE INSERT (plpgsql). Trigger gọi `pg_logical_emit_message(true, 'duck:<oid>', <tuple binary>)` và trả `NULL`, nên dòng không được lưu.
- Thông điệp đi theo transaction và slot giữ nó cho tới khi root confirm. Postgres đóng vai bộ đệm bền khi root chết.

**Ảnh hưởng tới các phần khác**

| Phần | Ảnh hưởng |
|---|---|
| Đọc | Bắt buộc định tuyến tới node, không rơi về Postgres. Không có node khỏe thì báo lỗi. Đọc theo kiểu read-your-writes dùng `duck_wait_seq`. |
| Ghi | Chỉ INSERT. UPDATE/DELETE bị từ chối, trừ khi chọn upsert theo khóa (Câu hỏi mở). |
| Bootstrap | Root không bootstrap bảng này từ Postgres. Node con lấy từ snapshot như mọi bảng khác. |
| Sao lưu | Mất root đồng nghĩa mất bảng này, trừ khi có `ack_replicas ≥ 1`, sao lưu segment log ra kho ngoài, hoặc nâng một node con lên làm root. |
| Root chết | Với `direct`: client nhận lỗi và phải tự đệm rồi thử lại. Với `pg_message`: dữ liệu chờ trong slot (theo dõi `max_slot_wal_keep_size`). |

**Nguồn sự thật theo từng chế độ**
- Bảng thường: Postgres là nguồn sự thật. Root dựng lại được từ Postgres, node con dựng lại được từ root.
- Bảng `only_write_to_node`: duck log của root là nguồn sự thật. Node con là bản sao.

## Giữ và bỏ

| Giữ, có viết lại | Bỏ |
|---|---|
| `lsn`, `pgoutput` (thêm binary, Message, proto 2), `relay.Session` (libpq replication) | `bus`, `dispatcher`, `pipeline`, `control` (Bus) |
| `pgtext` cho đường dự phòng và COPY text | `walfeed` (slot riêng mỗi node), `ack` hiện tại |
| `ddl`, `_ddl_log`, event trigger trong `duck_objects.sql` | `txbatch`, `sqlgen` trên đường nóng (chỉ giữ phần sinh DDL và mẫu câu cho `appender_create_query`) |
| `yaml`, `appconfig`, `scope` (publication), `ctl` | `parquet.zig` tự viết (dùng Parquet của DuckDB), hàng đợi file, Quack |
| Snapshot REPEATABLE READ trong `bootstrap` (chuyển sang binary COPY song song) | Op wire 3–7, chế độ replay upsert của ADR 0008, `append.zig` dạng varchar |
| `route` cho định tuyến đọc (P5), `test/odoo` | bgworker relay trong `ext/duck.c` |

## Giai đoạn

Tiêu chí số dùng máy hiện tại (12 CPU, Postgres 18.7 local, NVMe). Các ngưỡng có dấu * được hiệu chỉnh lại sau P0.

**P0: Spike đo trần (không phải code sản phẩm)**
- Appender trong tiến trình, bảng IoT 6 cột, 10M dòng, so sánh ba cách: `append_varchar`, `append_int64/double` có kiểu, và `append_data_chunk`.
- Appender trong transaction DuckDB tường minh, với nhóm 10k, 100k và 1M dòng.
- `appender_create_query` cho DELETE và UPSERT.
- Trần walsender: một client chỉ đọc slot rồi bỏ dữ liệu (cả text và binary), 10M dòng đã có trong WAL.
- Chấp nhận: có bảng số trong `bench/results.log`. Xác nhận append trong transaction không chậm hơn autocommit quá 10% ở nhóm ≥100k dòng. Nếu không đạt, xem lại quyết định 5.

**P1: Postgres -> root**
- Gồm reader, decoder binary, applier có meta, acker, bootstrap binary COPY song song và DDL cơ bản.
- Chấp nhận:
  - Thông lượng streaming ≥ 85% trần walsender đo ở P0 (mục tiêu sơ bộ ≥ 500k dòng/s*).
  - Bootstrap ≥ 2M dòng/s*.
  - Checksum khớp trên 10M dòng IoT.
  - 50 lần `kill -9` root ở thời điểm ngẫu nhiên (cả failpoint giữa fsync và commit): không mất, không trùng (`count(*) = count(DISTINCT pk)`).
  - Kiểm tra liên tục `confirmed_flush_lsn ≤ durable_pg_lsn`.

**P2: Duck log và push**
- Gồm segment, subscribe, `duck-node` mới và ack.
- Chấp nhận:
  - Node con cùng máy áp ≥ 3M dòng/s* (mục tiêu kéo dài 10M).
  - Ở tải ổn định 100k dòng/s, độ trễ từ commit Postgres tới khi node con thấy dữ liệu có p99 < 200 ms.
  - Crash test cho node con và root đều đạt checksum.

**P3: Pull, snapshot và giữ log**
- Chấp nhận:
  - Node mới join trong lúc tải 100k dòng/s, bắt kịp và checksum khớp.
  - Node join vào 100M dòng trong thời gian dưới 2 phút* trên cùng máy.
  - Node đứng sau `log_start` nhận `NEED_SNAPSHOT` và tự dựng lại.

**P4: `only_write_to_node`**
- Chấp nhận:
  - Ingest `direct` cùng máy ≥ 2M dòng/s*.
  - Bảng Postgres luôn rỗng.
  - Node con khớp checksum.
  - `pg_message` được đo và ghi số (không có ngưỡng cứng).
  - Kill root khi đang ingest: client chỉ được ack những `seq` đã bền.

**P5: Đọc và vận hành**
- Gồm extension rút gọn chỉ còn định tuyến đọc, `duck_wait_seq`, metric (lag theo seq và LSN, kích thước log), `duckctl status`, chuyển đổi khỏi hệ cũ và xóa code cũ.
- Chấp nhận: `test/e2e.sh` (viết lại) và `test/odoo-e2e.sh` đều xanh.

## Kiểm thử và benchmark

- **Unit:**
  - Mã hóa và giải mã frame (round-trip, CRC hỏng).
  - Từng bộ chuyển kiểu binary sang vector, so với kết quả DuckDB cast từ text.
  - Giải mã pgoutput binary từ bản ghi mẫu.
  - Cắt đuôi log.
  - Con trỏ subscribe.
- **Benchmark chuẩn `duck-bench`, kịch bản IoT:**
  - Bảng `readings(device_id int4, sensor_id int2, ts timestamptz, value float8, quality int2, note text NULL)`, khóa chính `(device_id, sensor_id, ts)`.
  - 10k thiết bị.
  - Transaction 1k, 10k và 100k dòng, với 1, 4 và 16 writer.
  - Thêm một kịch bản 5% UPDATE.
  - Bộ sinh dữ liệu cố định seed.
- **Đo từng khâu, chung đồng hồ, xuất JSON:**
  - S0: Postgres tự ghi.
  - S1: trần walsender.
  - S2: giải mã.
  - S3: fsync log.
  - S4: áp vào root.
  - S5: node con cùng máy.
  - S6: node con qua mạng.
  - Độ trễ p50 và p99.
  - Kích thước log, RSS.
- **Checksum:** `count`, `sum(device_id)`, `sum(epoch_us(ts))`, `sum(round(value*1000))` và số khóa phân biệt, so giữa Postgres, root và mọi node con.
- **Crash:** bật failpoint qua biến môi trường tại các vị trí: trước fsync, sau fsync và trước commit, sau commit và trước ack, giữa các frame của một transaction lớn. Kết hợp `kill -9` ngẫu nhiên.
- **Về mục tiêu 10M dòng/s:**
  - Postgres -> DuckDB không đạt được. Walsender giải mã đơn luồng trên một slot, thực tế khoảng vài trăm nghìn tới khoảng 1M dòng/s với dòng nhỏ, và bản thân Postgres ghi cũng ở mức đó. Mục tiêu đúng là bám sát trần walsender.
  - Các đường có thể tiệm cận: bootstrap binary COPY song song (vài triệu dòng/s), root -> node con cùng máy (`append_data_chunk` với bộ nhớ copy thẳng), và ingest trực tiếp.
  - Qua mạng: 10M dòng/s × 40 byte = 400 MB/s, cần ≥ 10GbE. Trên 1GbE trần khoảng 3M dòng/s; nén zstd (tùy chọn theo kết nối) có thể tăng 2–4 lần.

## Rủi ro

| Rủi ro | Giảm thiểu |
|---|---|
| Append trong transaction DuckDB chậm, hoặc không cùng transaction với `UPDATE _duck_meta` | Kiểm chứng ở P0. Phương án B: ghi `seq` vào chính frame và lấy `max(seq)` khi khởi động, chấp nhận replay upsert cho bảng có khóa |
| Transaction Postgres rất lớn (hàng triệu dòng) tốn RAM và tăng độ trễ | Decoder ghi frame xuống log ngay mà không chờ commit. Applier giữ một transaction DuckDB mở tới frame `K`. Nếu cần hơn nữa, bật `streaming 'on'` ở giai đoạn sau |
| Root là điểm lỗi duy nhất với bảng `only_write_to_node` | `ack_replicas`, sao lưu segment, quy trình nâng node con thành root (epoch mới) |
| Slot giữ WAL quá nhiều khi root dừng | `max_slot_wal_keep_size`, cảnh báo theo `pg_replication_slots`, dựng lại root bằng bootstrap |
| Kiểu Postgres chưa được hỗ trợ ở dạng binary | Đường dự phòng bằng `pgtext`, có test so sánh từng kiểu |
| Định dạng frame thay đổi giữa các phiên bản | Có trường `ver`. Root từ chối node con khác phiên bản. Snapshot dùng Parquet nên độc lập phiên bản |
| DDL khác nhau giữa Postgres và DuckDB | Giữ `_ddl_log` và `ddl.zig`, frame `L` được áp ở root rồi lan tới node con |
| Đọc snapshot làm root chậm | Read transaction của DuckDB không chặn ghi. Giới hạn số thread cho COPY, cache snapshot |
| Root chuyển ra khỏi Postgres, cần thêm một dịch vụ để vận hành | Unit systemd mẫu, `duckctl status` |

## Câu hỏi mở (cần người dùng chốt)

1. **Đặt relay ở đâu:** chuyển sang `duckd` ngoài Postgres (đề xuất), hay giữ bgworker? Nếu chuyển, extension chỉ còn định tuyến đọc. Có cần giữ cả phần định tuyến đọc không?
2. **`only_write_to_node`:** cách nạp chính là `direct` hay `pg_message`? Có cần `ack_replicas` (ghi đồng bộ tới k node con) ngay từ P4 không?
3. **Phạm vi thao tác cho IoT:** chỉ thêm dòng (append-only), hay cần UPDATE/DELETE/upsert? Với bảng không có khóa chính: từ chối, hay chấp nhận rủi ro?
4. **Giữ log:** theo dung lượng/thời gian (node chậm phải lấy snapshot lại), hay giữ chờ `min(ack)` của node con (giống slot, có thể đầy đĩa)?
5. **Snapshot và mạng:** Parquet theo bảng (đề xuất) hay copy file DuckDB? Có cần nén zstd trên đường mạng, và có cần TLS?
6. **Chuyển đổi:** chạy song song hệ cũ và hệ mới trong P1–P2 hay thay thẳng? Có cần di chuyển dữ liệu node hiện có, hay dựng lại từ đầu?
