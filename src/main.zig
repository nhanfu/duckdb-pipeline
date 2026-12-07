const std = @import("std");
const c = @import("c");
const pgo = @import("pgoutput.zig");

const gpa = std.heap.page_allocator;
const vec_rows: usize = 2048;
const pg_epoch_us: i64 = 946684800 * 1_000_000;

fn nowMs() i64 {
    var ts: c.struct_timespec = undefined;
    _ = c.clock_gettime(c.CLOCK_MONOTONIC, &ts);
    return @as(i64, ts.tv_sec) * 1000 + @divTrunc(ts.tv_nsec, 1_000_000);
}

fn zstr(s: []const u8) [:0]u8 {
    return std.fmt.allocPrintSentinel(gpa, "{s}", .{s}, 0) catch @panic("hết bộ nhớ");
}

const Kind = enum { i16v, i32v, i64v, f64v, boolv, tstz, text };

fn kindOf(oid: u32) ?Kind {
    return switch (oid) {
        21 => .i16v,
        23 => .i32v,
        20 => .i64v,
        701 => .f64v,
        16 => .boolv,
        1184 => .tstz,
        25, 1043 => .text,
        else => null,
    };
}

fn sqlType(k: Kind) []const u8 {
    return switch (k) {
        .i16v => "SMALLINT",
        .i32v => "INTEGER",
        .i64v => "BIGINT",
        .f64v => "DOUBLE",
        .boolv => "BOOLEAN",
        .tstz => "TIMESTAMPTZ",
        .text => "VARCHAR",
    };
}

fn duckId(k: Kind) c.duckdb_type {
    return switch (k) {
        .i16v => c.DUCKDB_TYPE_SMALLINT,
        .i32v => c.DUCKDB_TYPE_INTEGER,
        .i64v => c.DUCKDB_TYPE_BIGINT,
        .f64v => c.DUCKDB_TYPE_DOUBLE,
        .boolv => c.DUCKDB_TYPE_BOOLEAN,
        .tstz => c.DUCKDB_TYPE_TIMESTAMP_TZ,
        .text => c.DUCKDB_TYPE_VARCHAR,
    };
}

const Target = struct {
    oid: u32,
    name: []u8,
    kinds: []Kind,
    types: []c.duckdb_logical_type,
    chunk: c.duckdb_data_chunk,
    vecs: []c.duckdb_vector,
    rows: usize = 0,
};

const Repl = struct {
    pg: *c.PGconn,
    db: c.duckdb_connection,
    filter: []const u8,
    group_max: u64,
    endpos: u64,
    target: ?Target = null,
    app: c.duckdb_appender = null,
    group_open: bool = false,
    group_rows: u64 = 0,
    in_txn: bool = false,
    last_end: u64 = 0,
    durable: u64 = 0,
    total_rows: u64 = 0,
    done: bool = false,

    fn fail(msg: []const u8) noreturn {
        std.debug.print("lỗi: {s}\n", .{msg});
        std.process.exit(1);
    }

    fn exec(self: *Repl, sql: []const u8) void {
        const z = zstr(sql);
        defer gpa.free(z);
        var r: c.duckdb_result = undefined;
        defer c.duckdb_destroy_result(&r);
        if (c.duckdb_query(self.db, z.ptr, &r) != c.DuckDBSuccess) {
            std.debug.print("lỗi SQL [{s}]: {s}\n", .{ sql, std.mem.span(c.duckdb_result_error(&r)) });
            std.process.exit(1);
        }
    }

    fn onRelation(self: *Repl, oid: u32, ns: []const u8, name: []const u8, cols: []pgo.Column) void {
        _ = ns;
        if (!std.mem.eql(u8, name, self.filter)) fail("bảng không thuộc phạm vi publication được chọn");
        if (self.target != null) return;
        const kinds = gpa.alloc(Kind, cols.len) catch fail("hết bộ nhớ");
        var ddl: std.ArrayList(u8) = .empty;
        defer ddl.deinit(gpa);
        ddl.print(gpa, "CREATE TABLE IF NOT EXISTS \"{s}\"(", .{name}) catch fail("hết bộ nhớ");
        for (cols, 0..) |col, i| {
            kinds[i] = kindOf(col.type_oid) orelse {
                std.debug.print("kiểu oid {d} của cột {s} chưa hỗ trợ\n", .{ col.type_oid, col.name });
                std.process.exit(1);
            };
            if (i > 0) ddl.appendSlice(gpa, ", ") catch fail("hết bộ nhớ");
            ddl.print(gpa, "\"{s}\" {s}", .{ col.name, sqlType(kinds[i]) }) catch fail("hết bộ nhớ");
        }
        ddl.appendSlice(gpa, ")") catch fail("hết bộ nhớ");
        self.exec(ddl.items);
        const types = gpa.alloc(c.duckdb_logical_type, cols.len) catch fail("hết bộ nhớ");
        for (kinds, types) |k, *t| t.* = c.duckdb_create_logical_type(duckId(k));
        const chunk = c.duckdb_create_data_chunk(types.ptr, @intCast(cols.len));
        const vecs = gpa.alloc(c.duckdb_vector, cols.len) catch fail("hết bộ nhớ");
        for (vecs, 0..) |*v, i| v.* = c.duckdb_data_chunk_get_vector(chunk, @intCast(i));
        for (vecs) |v| c.duckdb_vector_ensure_validity_writable(v);
        self.target = .{
            .oid = oid,
            .name = gpa.dupe(u8, name) catch fail("hết bộ nhớ"),
            .kinds = kinds,
            .types = types,
            .chunk = chunk,
            .vecs = vecs,
        };
    }

    fn openGroup(self: *Repl) void {
        self.exec("BEGIN");
        const t = &self.target.?;
        const zname = zstr(t.name);
        defer gpa.free(zname);
        if (c.duckdb_appender_create(self.db, null, zname.ptr, &self.app) != c.DuckDBSuccess) {
            fail("không mở được appender");
        }
        self.group_open = true;
    }

    fn flushChunk(self: *Repl) void {
        const t = &self.target.?;
        if (t.rows == 0) return;
        c.duckdb_data_chunk_set_size(t.chunk, @intCast(t.rows));
        if (c.duckdb_append_data_chunk(self.app, t.chunk) != c.DuckDBSuccess) {
            std.debug.print("lỗi append: {s}\n", .{std.mem.span(c.duckdb_appender_error(self.app))});
            std.process.exit(1);
        }
        c.duckdb_data_chunk_reset(t.chunk);
        t.rows = 0;
        self.ensureValidity();
    }

    fn ensureValidity(self: *Repl) void {
        for (self.target.?.vecs) |v| c.duckdb_vector_ensure_validity_writable(v);
    }

    fn writeValue(self: *Repl, col: usize, row: usize, v: pgo.Value) void {
        const t = &self.target.?;
        const vec = t.vecs[col];
        const validity = c.duckdb_vector_get_validity(vec);
        switch (v) {
            .null => c.duckdb_validity_set_row_invalid(validity, @intCast(row)),
            .binary => |b| {
                c.duckdb_validity_set_row_valid(validity, @intCast(row));
                switch (t.kinds[col]) {
                    .i16v => dataAt(i16, vec)[row] = std.mem.readInt(i16, b[0..2], .big),
                    .i32v => dataAt(i32, vec)[row] = std.mem.readInt(i32, b[0..4], .big),
                    .i64v => dataAt(i64, vec)[row] = std.mem.readInt(i64, b[0..8], .big),
                    .f64v => dataAt(f64, vec)[row] = @bitCast(std.mem.readInt(u64, b[0..8], .big)),
                    .boolv => dataAt(u8, vec)[row] = b[0],
                    .tstz => dataAt(i64, vec)[row] = std.mem.readInt(i64, b[0..8], .big) + pg_epoch_us,
                    .text => c.duckdb_vector_assign_string_element_len(vec, @intCast(row), b.ptr, b.len),
                }
            },
        }
    }

    fn dataAt(comptime T: type, vec: c.duckdb_vector) [*]T {
        return @ptrCast(@alignCast(c.duckdb_vector_get_data(vec)));
    }

    fn onInsert(self: *Repl, rel_oid: u32, tuple: *pgo.Tuple) void {
        const t = &self.target.?;
        if (rel_oid != t.oid) fail("insert của bảng không thuộc phạm vi");
        if (!self.group_open) self.openGroup();
        if (tuple.ncols != t.kinds.len) fail("số cột không khớp relation");
        var col: usize = 0;
        while (col < t.kinds.len) : (col += 1) {
            const v = pgo.nextValue(tuple) catch fail("tuple lỗi");
            self.writeValue(col, t.rows, v);
        }
        t.rows += 1;
        self.group_rows += 1;
        self.total_rows += 1;
        if (t.rows == vec_rows) self.flushChunk();
    }

    fn commitGroup(self: *Repl, end: u64) void {
        if (!self.group_open) return;
        self.flushChunk();
        if (c.duckdb_appender_flush(self.app) != c.DuckDBSuccess) {
            std.debug.print("lỗi flush: {s}\n", .{std.mem.span(c.duckdb_appender_error(self.app))});
            std.process.exit(1);
        }
        _ = c.duckdb_appender_destroy(&self.app);
        var b: [96]u8 = undefined;
        const meta = std.fmt.bufPrint(&b, "UPDATE _meta SET lsn = {d}", .{end}) catch fail("sql");
        self.exec(meta);
        self.exec("COMMIT");
        self.durable = end;
        self.group_open = false;
        self.group_rows = 0;
        self.sendStatus(end, false);
    }

    fn sendStatus(self: *Repl, lsn: u64, reply: bool) void {
        var msg: [34]u8 = undefined;
        msg[0] = 'r';
        std.mem.writeInt(u64, msg[1..9], lsn, .big);
        std.mem.writeInt(u64, msg[9..17], lsn, .big);
        std.mem.writeInt(u64, msg[17..25], lsn, .big);
        var ts: c.struct_timespec = undefined;
        _ = c.clock_gettime(c.CLOCK_REALTIME, &ts);
        const now_us: i64 = @as(i64, ts.tv_sec) * 1_000_000 + @divTrunc(ts.tv_nsec, 1000);
        std.mem.writeInt(u64, msg[25..33], @bitCast(now_us - pg_epoch_us), .big);
        msg[33] = if (reply) 1 else 0;
        if (c.PQputCopyData(self.pg, &msg, msg.len) != 1) fail("không gửi được feedback");
        if (c.PQflush(self.pg) != 0) fail("không flush được feedback");
    }

    fn handle(self: *Repl, raw: []const u8) void {
        if (raw.len == 0) return;
        if (raw[0] == 'k') {
            if (raw.len >= 18 and raw[17] == 1) self.sendStatus(self.durable, false);
            return;
        }
        if (raw[0] != 'w' or raw.len < 25) fail("gói WAL không hợp lệ");
        const body = raw[25..];
        const msg = pgo.parse(gpa, body) catch fail("không giải mã được pgoutput");
        switch (msg) {
            .begin => self.in_txn = true,
            .commit => |cm| {
                self.in_txn = false;
                self.last_end = cm.end_lsn;
                if (self.group_rows >= self.group_max or cm.end_lsn >= self.endpos) self.commitGroup(cm.end_lsn);
                if (cm.end_lsn >= self.endpos) self.done = true;
            },
            .relation => |r| self.onRelation(r.oid, r.namespace, r.name, r.cols),
            .insert => |ins| {
                var tuple = ins.tuple;
                self.onInsert(ins.rel_oid, &tuple);
            },
            .other => |k| {
                std.debug.print("thông điệp {c} chưa hỗ trợ (chỉ nhận INSERT)\n", .{k});
                std.process.exit(1);
            },
        }
    }
};

fn parseLsn(s: []const u8) u64 {
    const i = std.mem.indexOfScalar(u8, s, '/') orelse Repl.fail("lsn sai định dạng");
    const hi = std.fmt.parseInt(u64, s[0..i], 16) catch Repl.fail("lsn sai");
    const lo = std.fmt.parseInt(u64, s[i + 1 ..], 16) catch Repl.fail("lsn sai");
    return (hi << 32) | lo;
}

fn lsnText(buf: []u8, lsn: u64) []const u8 {
    return std.fmt.bufPrint(buf, "{X}/{X}", .{ lsn >> 32, lsn & 0xffffffff }) catch unreachable;
}

fn pqExec(conn: *c.PGconn, sql: [:0]const u8) *c.PGresult {
    return c.PQexec(conn, sql.ptr) orelse Repl.fail("PQexec trả null");
}

pub fn main(init: std.process.Init) !void {
    var it = try init.minimal.args.iterateAllocator(gpa);
    defer it.deinit();
    _ = it.next();
    var conn_s: []const u8 = "host=/var/run/postgresql dbname=p0_bench";
    var slot: []const u8 = "duckd_slot";
    var pub_name: []const u8 = "p0_pub";
    var table: []const u8 = "readings";
    var db_path: []const u8 = "/tmp/duckd_p0.duckdb";
    var group_max: u64 = 1_000_000;
    var endpos: u64 = std.math.maxInt(u64);
    while (it.next()) |arg| {
        const eq = std.mem.indexOfScalar(u8, arg, '=') orelse Repl.fail("tham số phải có dạng khóa=giá_trị");
        const k = arg[0..eq];
        const v = arg[eq + 1 ..];
        if (std.mem.eql(u8, k, "conn")) conn_s = v else if (std.mem.eql(u8, k, "slot")) slot = v else if (std.mem.eql(u8, k, "pub")) pub_name = v else if (std.mem.eql(u8, k, "table")) table = v else if (std.mem.eql(u8, k, "db")) db_path = v else if (std.mem.eql(u8, k, "group")) group_max = try std.fmt.parseInt(u64, v, 10) else if (std.mem.eql(u8, k, "endpos")) endpos = parseLsn(v) else Repl.fail("tham số không biết");
    }

    var db: c.duckdb_database = undefined;
    const zpath = zstr(db_path);
    if (c.duckdb_open(zpath.ptr, &db) != c.DuckDBSuccess) Repl.fail("không mở được file duckdb");
    var dbc: c.duckdb_connection = undefined;
    if (c.duckdb_connect(db, &dbc) != c.DuckDBSuccess) Repl.fail("không kết nối được duckdb");
    var repl = Repl{ .pg = undefined, .db = dbc, .filter = table, .group_max = group_max, .endpos = endpos };
    repl.exec("CREATE TABLE IF NOT EXISTS _meta(lsn BIGINT)");
    repl.exec("INSERT INTO _meta SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM _meta)");
    var meta_res: c.duckdb_result = undefined;
    if (c.duckdb_query(dbc, "SELECT lsn FROM _meta", &meta_res) != c.DuckDBSuccess) Repl.fail("không đọc được _meta");
    const start_lsn: u64 = @intCast(c.duckdb_value_int64(&meta_res, 0, 0));
    c.duckdb_destroy_result(&meta_res);

    const repl_conn = try std.fmt.allocPrint(gpa, "{s} replication=database", .{conn_s});
    const zconn = zstr(repl_conn);
    const pg = c.PQconnectdb(zconn.ptr) orelse Repl.fail("PQconnectdb trả null");
    if (c.PQstatus(pg) != c.CONNECTION_OK) {
        std.debug.print("lỗi kết nối: {s}\n", .{std.mem.span(c.PQerrorMessage(pg))});
        std.process.exit(1);
    }
    repl.pg = pg;

    const zslot = zstr(slot);
    const create_sql = try std.fmt.allocPrintSentinel(gpa, "CREATE_REPLICATION_SLOT {s} LOGICAL pgoutput", .{slot}, 0);
    const cres = pqExec(pg, create_sql);
    if (c.PQresultStatus(cres) != c.PGRES_TUPLES_OK) {
        const msg = std.mem.span(c.PQresultErrorMessage(cres));
        if (std.mem.indexOf(u8, msg, "already exists") == null) Repl.fail(msg);
    }
    c.PQclear(cres);
    _ = zslot;

    var lb: [32]u8 = undefined;
    const start_sql = try std.fmt.allocPrintSentinel(gpa, "START_REPLICATION SLOT {s} LOGICAL {s} (proto_version '1', publication_names '{s}', binary 'true')", .{ slot, lsnText(&lb, start_lsn), pub_name }, 0);
    const sres = pqExec(pg, start_sql);
    if (c.PQresultStatus(sres) != c.PGRES_COPY_BOTH) Repl.fail(std.mem.span(c.PQresultErrorMessage(sres)));
    c.PQclear(sres);
    repl.durable = start_lsn;

    const t0 = nowMs();
    while (!repl.done) {
        var buf: [*c]u8 = null;
        const n = c.PQgetCopyData(pg, &buf, 1);
        if (n == 0) {
            if (repl.group_open and !repl.in_txn) repl.commitGroup(repl.last_end);
            if (c.PQconsumeInput(pg) == 0) Repl.fail(std.mem.span(c.PQerrorMessage(pg)));
            var pfd = c.struct_pollfd{ .fd = c.PQsocket(pg), .events = c.POLLIN, .revents = 0 };
            _ = c.poll(&pfd, 1, 50);
            continue;
        }
        if (n == -1) break;
        if (n < 0) Repl.fail("kết nối replication bị lỗi");
        defer c.PQfreemem(buf);
        repl.handle(buf[0..@intCast(n)]);
    }
    if (repl.group_open) repl.commitGroup(repl.last_end);
    const secs = @as(f64, @floatFromInt(nowMs() - t0)) / 1000.0;
    std.debug.print("xong: {d} dòng, {d:.3}s, {d:.0} dòng/s, lsn bền={X}/{X}\n", .{
        repl.total_rows, secs, @as(f64, @floatFromInt(repl.total_rows)) / secs, repl.durable >> 32, repl.durable & 0xffffffff,
    });
}
