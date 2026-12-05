//! Bootstrap node từ snapshot nhất quán của Postgres (ADR 0002 mục 13), không đi qua Redis.
//! Dùng một transaction REPEATABLE READ: dựng lại từng bảng trên node rồi đổ dữ liệu.
//! Node sau đó đọc stream từ đầu phần còn giữ lại; các event cũ hơn snapshot được replay idempotent
//! (upsert/delete theo khóa) nên trạng thái hội tụ.
//! Ba cách đổ dữ liệu: `fetch_sql` (FETCH con trỏ + INSERT nhiều dòng), `copy_sql` (COPY TO STDOUT + INSERT),
//! `copy_append` (COPY TO STDOUT + appender của node từ xa, lô lớn). Node cục bộ không có appender nên dùng `copy_sql`.
const std = @import("std");
const c = @import("c");
const ddl = @import("ddl.zig");
const sqlgen = @import("sqlgen.zig");
const typemap = @import("typemap.zig");
const copy_text = @import("copy_text.zig");
const append_mod = @import("append.zig");
const node_mod = @import("client/node.zig");
const Allocator = std.mem.Allocator;

pub const Error = error{ PgConnectFailed, PgQueryFailed, BadRow } || node_mod.Error || ddl.Error || typemap.LiteralError || std.Io.Writer.Error;

pub const Heartbeat = struct {
    ctx: ?*anyopaque = null,
    beat: *const fn (ctx: ?*anyopaque) void,
    fn call(self: Heartbeat) void {
        self.beat(self.ctx);
    }
};

pub const Mode = enum { fetch_sql, copy_sql, copy_append };

pub const Table = struct { schema: []const u8, name: []const u8 };

pub const Options = struct {
    mode: Mode = .copy_append,
    /// Số dòng mỗi lô gửi tới appender (`copy_append`).
    append_rows: usize = 20_000,
    /// Số dòng mỗi câu INSERT (`fetch_sql`, `copy_sql`) và mỗi lần FETCH.
    sql_rows: usize = 1000,
    /// Danh sách bảng cần dựng. Mặc định (null) lấy từ `duck_replicated_tables()`.
    tables: ?[]const Table = null,
};

const Pg = struct {
    conn: *c.PGconn,

    fn exec(self: Pg, sql: []const u8) Error!void {
        const z = std.heap.c_allocator.dupeSentinel(u8, sql, 0) catch return error.OutOfMemory;
        defer std.heap.c_allocator.free(z);
        const r = c.PQexec(self.conn, z.ptr) orelse return error.PgQueryFailed;
        defer c.PQclear(r);
        switch (c.PQresultStatus(r)) {
            c.PGRES_COMMAND_OK, c.PGRES_TUPLES_OK => {},
            else => return error.PgQueryFailed,
        }
    }

    fn query(self: Pg, sql: []const u8) Error!*c.PGresult {
        const z = std.heap.c_allocator.dupeSentinel(u8, sql, 0) catch return error.OutOfMemory;
        defer std.heap.c_allocator.free(z);
        const r = c.PQexec(self.conn, z.ptr) orelse return error.PgQueryFailed;
        if (c.PQresultStatus(r) != c.PGRES_TUPLES_OK) {
            c.PQclear(r);
            return error.PgQueryFailed;
        }
        return r;
    }
};

fn cell(r: *c.PGresult, row: usize, col: usize) []const u8 {
    return std.mem.span(c.PQgetvalue(r, @intCast(row), @intCast(col)));
}

fn writeTarget(w: *std.Io.Writer, nd: *node_mod.Node, spec: ddl.Spec) Error!void {
    try sqlgen.catalogPrefix(w, .{ .catalog = nd.sqlCatalog() });
    try sqlgen.ident(w, spec.schema);
    try w.writeByte('.');
    try sqlgen.ident(w, spec.name);
}

fn writeColumns(w: *std.Io.Writer, spec: ddl.Spec) Error!void {
    try w.writeByte('(');
    for (spec.columns, 0..) |col, i| {
        if (i > 0) try w.writeAll(", ");
        try sqlgen.ident(w, col.name);
    }
    try w.writeByte(')');
}

/// `INSERT [OR REPLACE] INTO <bảng> (<cột>) VALUES ` dùng cho mọi câu INSERT nhiều dòng.
fn writeInsertHead(w: *std.Io.Writer, nd: *node_mod.Node, spec: ddl.Spec) Error!void {
    try w.writeAll(if (spec.pk.len > 0) "INSERT OR REPLACE INTO " else "INSERT INTO ");
    try writeTarget(w, nd, spec);
    try w.writeByte(' ');
    try writeColumns(w, spec);
    try w.writeAll(" VALUES ");
}

fn dumpFetch(a: Allocator, pg: Pg, nd: *node_mod.Node, spec: ddl.Spec, opts: Options, hb: Heartbeat) Error!void {
    var qw = std.Io.Writer.Allocating.init(a);
    defer qw.deinit();
    try qw.writer.writeAll("DECLARE duck_bs NO SCROLL CURSOR FOR SELECT ");
    for (spec.columns, 0..) |col, i| {
        if (i > 0) try qw.writer.writeAll(", ");
        try sqlgen.ident(&qw.writer, col.name);
    }
    try qw.writer.writeAll(" FROM ");
    try sqlgen.ident(&qw.writer, spec.schema);
    try qw.writer.writeByte('.');
    try sqlgen.ident(&qw.writer, spec.name);
    try pg.exec(qw.written());
    defer pg.exec("CLOSE duck_bs") catch {};

    var head = std.Io.Writer.Allocating.init(a);
    defer head.deinit();
    try writeInsertHead(&head.writer, nd, spec);
    var fetch_buf: [64]u8 = undefined;
    const fetch_sql = std.fmt.bufPrint(&fetch_buf, "FETCH {d} FROM duck_bs", .{opts.sql_rows}) catch unreachable;

    while (true) {
        const r = try pg.query(fetch_sql);
        defer c.PQclear(r);
        const n: usize = @intCast(c.PQntuples(r));
        if (n == 0) break;
        var aw = std.Io.Writer.Allocating.init(a);
        defer aw.deinit();
        try aw.writer.writeAll(head.written());
        for (0..n) |row| {
            if (row > 0) try aw.writer.writeAll(", ");
            try aw.writer.writeByte('(');
            for (0..spec.columns.len) |col| {
                if (col > 0) try aw.writer.writeAll(", ");
                if (c.PQgetisnull(r, @intCast(row), @intCast(col)) != 0) {
                    try aw.writer.writeAll("NULL");
                } else {
                    try typemap.writeLiteral(&aw.writer, c.PQftype(r, @intCast(col)), cell(r, row, col));
                }
            }
            try aw.writer.writeByte(')');
        }
        try nd.execNode(aw.written());
        hb.call();
    }
}

/// Vị trí một ô trong `bytes` của lô; `is_null` thì không đọc `bytes`.
const Span = struct { start: usize, end: usize, is_null: bool };

/// Lô dòng cho appender: giá trị ô nằm nối tiếp trong `bytes`, `flat` và `views` dựng lại khi gửi.
const AppendBatch = struct {
    a: Allocator,
    ncols: usize,
    max_rows: usize,
    rows: usize = 0,
    bytes: std.Io.Writer.Allocating,
    spans: std.ArrayList(Span) = .empty,
    flat: []?[]const u8,
    views: [][]const ?[]const u8,
    kinds: []u8,

    fn init(a: Allocator, oids: []const u32, max_rows: usize) Allocator.Error!AppendBatch {
        const ncols = oids.len;
        const flat = try a.alloc(?[]const u8, ncols * max_rows);
        const views = try a.alloc([]const ?[]const u8, max_rows);
        const kinds = try a.alloc(u8, ncols);
        for (oids, kinds) |oid, *k| k.* = if (isTextArray(oid)) append_mod.kind_text_array else append_mod.kind_scalar;
        return .{ .a = a, .ncols = ncols, .max_rows = max_rows, .bytes = std.Io.Writer.Allocating.init(a), .flat = flat, .views = views, .kinds = kinds };
    }

    fn deinit(self: *AppendBatch) void {
        self.bytes.deinit();
        self.spans.deinit(self.a);
        self.a.free(self.flat);
        self.a.free(self.views);
        self.a.free(self.kinds);
    }

    fn flush(self: *AppendBatch, nd: *node_mod.Node, spec: ddl.Spec, hb: Heartbeat) Error!void {
        if (self.rows == 0) return;
        const bytes = self.bytes.written();
        for (self.spans.items, 0..) |sp, i| self.flat[i] = if (sp.is_null) null else bytes[sp.start..sp.end];
        for (0..self.rows) |r| self.views[r] = self.flat[r * self.ncols .. (r + 1) * self.ncols];
        _ = try nd.appendRows(spec.schema, spec.name, self.ncols, self.views[0..self.rows], false, self.kinds);
        hb.call();
        self.bytes.clearRetainingCapacity();
        self.spans.clearRetainingCapacity();
        self.rows = 0;
    }
};

fn isTextArray(oid: u32) bool {
    return oid == 1009 or oid == 1015;
}

/// Đọc từng dòng COPY text (đã bỏ `\n`), giải mã và đưa vào lô appender hoặc câu INSERT.
const CopySink = struct {
    a: Allocator,
    mode: Mode,
    spec: ddl.Spec,
    oids: []const u32,
    opts: Options,
    nd: *node_mod.Node,
    hb: Heartbeat,
    scratch: std.Io.Writer.Allocating,
    batch: AppendBatch,
    head: std.Io.Writer.Allocating,
    sql: std.Io.Writer.Allocating,
    sql_rows: usize = 0,

    fn init(a: Allocator, mode: Mode, spec: ddl.Spec, oids: []const u32, opts: Options, nd: *node_mod.Node, hb: Heartbeat) Error!CopySink {
        var s = CopySink{
            .a = a,
            .mode = mode,
            .spec = spec,
            .oids = oids,
            .opts = opts,
            .nd = nd,
            .hb = hb,
            .scratch = std.Io.Writer.Allocating.init(a),
            .batch = undefined,
            .head = std.Io.Writer.Allocating.init(a),
            .sql = std.Io.Writer.Allocating.init(a),
        };
        if (mode == .copy_append) s.batch = try AppendBatch.init(a, oids, opts.append_rows);
        if (mode == .copy_sql) try writeInsertHead(&s.head.writer, nd, spec);
        return s;
    }

    fn deinit(self: *CopySink) void {
        self.scratch.deinit();
        self.head.deinit();
        self.sql.deinit();
        if (self.mode == .copy_append) self.batch.deinit();
    }

    fn flushSql(self: *CopySink) Error!void {
        if (self.sql_rows == 0) return;
        try self.nd.execNode(self.sql.written());
        self.hb.call();
        self.sql.clearRetainingCapacity();
        self.sql_rows = 0;
    }

    fn row(self: *CopySink, body: []const u8) Error!void {
        const ncols = self.spec.columns.len;
        var sp = copy_text.Splitter{ .line = body };
        var col: usize = 0;
        if (self.mode == .copy_sql and self.sql_rows == 0) {
            self.sql.clearRetainingCapacity();
            try self.sql.writer.writeAll(self.head.written());
        } else if (self.mode == .copy_sql) {
            try self.sql.writer.writeAll(", ");
        }
        if (self.mode == .copy_sql) try self.sql.writer.writeByte('(');
        while (sp.next()) |raw| : (col += 1) {
            if (col >= ncols) return error.BadRow;
            if (col > 0 and self.mode == .copy_sql) try self.sql.writer.writeAll(", ");
            const oid = self.oids[col];
            if (copy_text.isNull(raw)) {
                switch (self.mode) {
                    .copy_sql => try self.sql.writer.writeAll("NULL"),
                    .copy_append => try self.batch.spans.append(self.a, .{ .start = 0, .end = 0, .is_null = true }),
                    .fetch_sql => unreachable,
                }
                continue;
            }
            switch (self.mode) {
                .copy_sql => {
                    self.scratch.clearRetainingCapacity();
                    try copy_text.unescapeTo(&self.scratch.writer, raw);
                    try typemap.writeLiteral(&self.sql.writer, oid, self.scratch.written());
                },
                .copy_append => {
                    const start = self.batch.bytes.written().len;
                    const plain = std.mem.indexOfScalar(u8, raw, '\\') == null;
                    const kind = typemap.kindOf(oid);
                    if (isTextArray(oid)) {
                        if (plain) {
                            try self.batch.bytes.writer.writeAll(raw);
                        } else {
                            self.scratch.clearRetainingCapacity();
                            try copy_text.unescapeTo(&self.scratch.writer, raw);
                            try self.batch.bytes.writer.writeAll(self.scratch.written());
                        }
                    } else if (plain and (kind == .text or kind == .boolean)) {
                        try self.batch.bytes.writer.writeAll(raw);
                    } else {
                        self.scratch.clearRetainingCapacity();
                        try copy_text.unescapeTo(&self.scratch.writer, raw);
                        try typemap.writeCell(&self.batch.bytes.writer, oid, self.scratch.written());
                    }
                    try self.batch.spans.append(self.a, .{ .start = start, .end = self.batch.bytes.written().len, .is_null = false });
                },
                .fetch_sql => unreachable,
            }
        }
        if (col != ncols) return error.BadRow;
        switch (self.mode) {
            .copy_sql => {
                try self.sql.writer.writeByte(')');
                self.sql_rows += 1;
                if (self.sql_rows == self.opts.sql_rows) try self.flushSql();
            },
            .copy_append => {
                self.batch.rows += 1;
                if (self.batch.rows == self.batch.max_rows) try self.batch.flush(self.nd, self.spec, self.hb);
            },
            .fetch_sql => unreachable,
        }
    }

    fn finish(self: *CopySink) Error!void {
        switch (self.mode) {
            .copy_sql => try self.flushSql(),
            .copy_append => try self.batch.flush(self.nd, self.spec, self.hb),
            .fetch_sql => unreachable,
        }
    }
};

fn dumpCopy(a: Allocator, pg: Pg, nd: *node_mod.Node, spec: ddl.Spec, mode: Mode, opts: Options, hb: Heartbeat) Error!void {
    const ncols = spec.columns.len;
    var cols = std.Io.Writer.Allocating.init(a);
    defer cols.deinit();
    try writeColumns(&cols.writer, spec);

    // OID từng cột để biết cách biểu diễn ô (bytea, mảng, boolean); truy vấn rỗng nên không đọc dữ liệu.
    var probe = std.Io.Writer.Allocating.init(a);
    defer probe.deinit();
    try probe.writer.print("SELECT {s}", .{cols.written()[1 .. cols.written().len - 1]});
    try probe.writer.writeAll(" FROM ");
    try sqlgen.ident(&probe.writer, spec.schema);
    try probe.writer.writeByte('.');
    try sqlgen.ident(&probe.writer, spec.name);
    try probe.writer.writeAll(" LIMIT 0");
    const pr = try pg.query(probe.written());
    defer c.PQclear(pr);
    const oids = try a.alloc(u32, ncols);
    defer a.free(oids);
    for (oids, 0..) |*o, i| o.* = c.PQftype(pr, @intCast(i));

    var qc = std.Io.Writer.Allocating.init(a);
    defer qc.deinit();
    try qc.writer.writeAll("COPY ");
    try sqlgen.ident(&qc.writer, spec.schema);
    try qc.writer.writeByte('.');
    try sqlgen.ident(&qc.writer, spec.name);
    try qc.writer.writeByte(' ');
    try qc.writer.writeAll(cols.written());
    try qc.writer.writeAll(" TO STDOUT");
    const zc = try a.dupeSentinel(u8, qc.written(), 0);
    defer a.free(zc);
    const cr = c.PQexec(pg.conn, zc.ptr) orelse return error.PgQueryFailed;
    const copy_ok = c.PQresultStatus(cr) == c.PGRES_COPY_OUT;
    c.PQclear(cr);
    if (!copy_ok) return error.PgQueryFailed;

    var sink = try CopySink.init(a, mode, spec, oids, opts, nd, hb);
    defer sink.deinit();
    while (true) {
        var line: [*c]u8 = null;
        const n = c.PQgetCopyData(pg.conn, &line, 0);
        if (n == -1) break;
        if (n < 0) return error.PgQueryFailed;
        defer c.PQfreemem(line);
        var body: []const u8 = line[0..@intCast(n)];
        if (body.len > 0 and body[body.len - 1] == '\n') body = body[0 .. body.len - 1];
        try sink.row(body);
    }
    const fin = c.PQgetResult(pg.conn) orelse return error.PgQueryFailed;
    defer c.PQclear(fin);
    if (c.PQresultStatus(fin) != c.PGRES_COMMAND_OK) return error.PgQueryFailed;
    try sink.finish();
}

fn dumpTable(a: Allocator, pg: Pg, nd: *node_mod.Node, spec: ddl.Spec, mode: Mode, opts: Options, hb: Heartbeat) Error!void {
    switch (mode) {
        .fetch_sql => try dumpFetch(a, pg, nd, spec, opts, hb),
        .copy_sql, .copy_append => try dumpCopy(a, pg, nd, spec, mode, opts, hb),
    }
}

/// Dựng lại toàn bộ dữ liệu của node từ Postgres. Cuối cùng đặt `_sync_offset` về đầu stream.
pub fn run(a: Allocator, pg_conninfo: [:0]const u8, nd: *node_mod.Node, hb: Heartbeat) Error!void {
    return runWith(a, pg_conninfo, nd, hb, .{});
}

/// Như `run` nhưng chọn cách đổ dữ liệu. Node cục bộ không có appender nên `copy_append` rơi về `copy_sql`.
pub fn runWith(a: Allocator, pg_conninfo: [:0]const u8, nd: *node_mod.Node, hb: Heartbeat, opts: Options) Error!void {
    const conn = c.PQconnectdb(pg_conninfo.ptr) orelse return error.PgConnectFailed;
    defer c.PQfinish(conn);
    if (c.PQstatus(conn) != c.CONNECTION_OK) return error.PgConnectFailed;
    const pg = Pg{ .conn = conn };
    const mode: Mode = if (opts.mode == .copy_append and !nd.remote) .copy_sql else opts.mode;

    try pg.exec("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
    defer pg.exec("ROLLBACK") catch {};
    try pg.exec("SET LOCAL TIME ZONE 'UTC'");
    var list: ?*c.PGresult = null;
    defer if (list) |l| c.PQclear(l);
    var tables: []const Table = undefined;
    if (opts.tables) |given| {
        tables = given;
    } else {
        list = try pg.query("SELECT schemaname, tablename FROM duck_replicated_tables()");
        const n: usize = @intCast(c.PQntuples(list.?));
        const built = try a.alloc(Table, n);
        for (built, 0..) |*t, i| t.* = .{ .schema = cell(list.?, i, 0), .name = cell(list.?, i, 1) };
        tables = built;
    }
    defer if (opts.tables == null) a.free(@constCast(tables));
    try nd.ensureOffsetTable();
    for (tables) |tb| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const aa = arena.allocator();
        var qb = std.Io.Writer.Allocating.init(aa);
        try qb.writer.writeAll("SELECT duck_table_spec((quote_ident(");
        try typemap.writeLiteral(&qb.writer, 25, tb.schema);
        try qb.writer.writeAll(") || '.' || quote_ident(");
        try typemap.writeLiteral(&qb.writer, 25, tb.name);
        try qb.writer.writeAll("))::regclass)::text");
        const sr = try pg.query(qb.written());
        defer c.PQclear(sr);
        const spec_p = ddl.parseSpec(aa, cell(sr, 0, 0)) catch return error.BadSpec;
        const spec = spec_p.value;

        // Node từ xa: mỗi lời gọi là một phiên riêng nên không bọc transaction; `_sync_offset` chỉ được đặt
        // khi xong (stream_id rỗng = chưa sẵn sàng), nên bootstrap dở dang sẽ được làm lại từ đầu.
        const txn = nd.canSpanTxn();
        if (txn) try nd.exec("BEGIN");
        errdefer if (txn) nd.exec("ROLLBACK") catch {};
        const cat: sqlgen.Ctx = .{ .catalog = nd.sqlCatalog() };
        var drop = std.Io.Writer.Allocating.init(aa);
        try drop.writer.writeAll("DROP TABLE IF EXISTS ");
        try sqlgen.catalogPrefix(&drop.writer, cat);
        try sqlgen.ident(&drop.writer, spec.schema);
        try drop.writer.writeByte('.');
        try sqlgen.ident(&drop.writer, spec.name);
        // DROP trước CREATE SCHEMA sẽ lỗi nếu schema chưa có, nên tạo schema trước.
        var stmts: sqlgen.StmtList = .empty;
        try ddl.translate(aa, cat, spec, &stmts);
        try nd.execNode(stmts.items[0]); // CREATE SCHEMA IF NOT EXISTS
        try nd.execNode(drop.written());
        try nd.execNode(stmts.items[1]);
        try dumpTable(aa, pg, nd, spec, mode, opts, hb);
        if (txn) try nd.exec("COMMIT");
        hb.call();
    }
    try nd.setOffset(0, "0-0");
}

// ---------------- tests (Postgres thật `duck_test` + DuckDB trong bộ nhớ) ----------------
const objects_sql = @embedFile("duck_objects.sql");

fn pgExec(conn: *c.PGconn, sql: [:0]const u8) !void {
    const r = c.PQexec(conn, sql.ptr) orelse return error.PgQueryFailed;
    defer c.PQclear(r);
    if (c.PQresultStatus(r) != c.PGRES_COMMAND_OK and c.PQresultStatus(r) != c.PGRES_TUPLES_OK) {
        std.debug.print("PG: {s}\n", .{c.PQerrorMessage(conn)});
        return error.PgQueryFailed;
    }
}

fn noBeat(_: ?*anyopaque) void {}

fn scalar(nd: *node_mod.Node, sql: []const u8, buf: []u8) ![]const u8 {
    var r: node_mod.Node.Result = undefined;
    try nd.run(sql, &r);
    defer r.deinit();
    const t = r.text(0, 0) orelse return "NULL";
    defer r.freeText(t);
    @memcpy(buf[0..t.len], t);
    return buf[0..t.len];
}

test "bootstrap dựng bảng và đổ dữ liệu đủ kiểu từ Postgres thật" {
    const a = std.testing.allocator;
    const conn = c.PQconnectdb("dbname=duck_test") orelse return error.SkipZigTest;
    defer c.PQfinish(conn);
    if (c.PQstatus(conn) != c.CONNECTION_OK) return error.SkipZigTest;
    try pgExec(conn, "SET client_min_messages = warning");
    try pgExec(conn, objects_sql);
    try pgExec(conn, "DROP TABLE IF EXISTS bs_a, bs_nopk; CREATE SCHEMA IF NOT EXISTS bs_s");
    try pgExec(conn, "DROP TABLE IF EXISTS bs_s.t2");
    try pgExec(conn,
        \\CREATE TABLE bs_a(id int PRIMARY KEY, name text, ok boolean, tags text[], meta jsonb,
        \\                  raw bytea, price numeric(10,2), at timestamptz);
        \\INSERT INTO bs_a VALUES
        \\ (1,'O''Brien',true,'{a,"b c"}','{"k":1}','\x0aff',12.50,'2026-01-02 03:04:05+00'),
        \\ (2,NULL,false,'{}',NULL,NULL,NULL,NULL);
        \\CREATE TABLE bs_nopk(a int, b text);
        \\INSERT INTO bs_nopk VALUES (1,'x'),(1,'x'),(2,NULL);
        \\CREATE TABLE bs_s.t2(k text PRIMARY KEY, n bigint);
        \\INSERT INTO bs_s.t2 SELECT 'k'||g, g FROM generate_series(1,2500) g;
    );
    defer pgExec(conn, "DROP TABLE IF EXISTS bs_a, bs_nopk, bs_s.t2; DROP SCHEMA IF EXISTS bs_s") catch {};

    var nd = try node_mod.Node.open(.{ .name = "t", .uri = ":memory:", .token = null });
    defer nd.close();
    try run(a, "dbname=duck_test", &nd, .{ .beat = noBeat });

    var b: [64]u8 = undefined;
    try std.testing.expectEqualStrings("2", try scalar(&nd, "SELECT count(*) FROM node.public.bs_a", &b));
    try std.testing.expectEqualStrings("O'Brien", try scalar(&nd, "SELECT name FROM node.public.bs_a WHERE id=1", &b));
    try std.testing.expectEqualStrings("true", try scalar(&nd, "SELECT ok FROM node.public.bs_a WHERE id=1", &b));
    try std.testing.expectEqualStrings("[a, b c]", try scalar(&nd, "SELECT tags::VARCHAR FROM node.public.bs_a WHERE id=1", &b));
    try std.testing.expectEqualStrings("[]", try scalar(&nd, "SELECT tags::VARCHAR FROM node.public.bs_a WHERE id=2", &b));
    try std.testing.expectEqualStrings("1", try scalar(&nd, "SELECT (meta->>'k') FROM node.public.bs_a WHERE id=1", &b));
    try std.testing.expectEqualStrings("\\x0A\\xFF", try scalar(&nd, "SELECT raw::VARCHAR FROM node.public.bs_a WHERE id=1", &b));
    try std.testing.expectEqualStrings("12.50", try scalar(&nd, "SELECT price FROM node.public.bs_a WHERE id=1", &b));
    try std.testing.expectEqualStrings("NULL", try scalar(&nd, "SELECT price FROM node.public.bs_a WHERE id=2", &b));
    try std.testing.expectEqualStrings("3", try scalar(&nd, "SELECT count(*) FROM node.public.bs_nopk", &b)); // trùng giữ nguyên
    try std.testing.expectEqualStrings("2500", try scalar(&nd, "SELECT count(*) FROM node.bs_s.t2", &b)); // nhiều lô FETCH
    const off = try nd.readOffset();
    try std.testing.expectEqualStrings("0-0", off.streamId());

    // chạy lại: dựng lại sạch, không nhân đôi
    try run(a, "dbname=duck_test", &nd, .{ .beat = noBeat });
    try std.testing.expectEqualStrings("3", try scalar(&nd, "SELECT count(*) FROM node.public.bs_nopk", &b));
    try std.testing.expectEqualStrings("2500", try scalar(&nd, "SELECT count(*) FROM node.bs_s.t2", &b));
}

test "bootstrap lỗi khi không kết nối được Postgres" {
    const a = std.testing.allocator;
    var nd = try node_mod.Node.open(.{ .name = "t", .uri = ":memory:", .token = null });
    defer nd.close();
    try std.testing.expectError(error.PgConnectFailed, run(a, "host=127.0.0.1 port=1 connect_timeout=1 dbname=x", &nd, .{ .beat = noBeat }));
}

fn pgDigest(conn: *c.PGconn, sql: [:0]const u8, buf: []u8) ![]const u8 {
    const r = c.PQexec(conn, sql.ptr) orelse return error.PgQueryFailed;
    defer c.PQclear(r);
    if (c.PQresultStatus(r) != c.PGRES_TUPLES_OK) return error.PgQueryFailed;
    const v = std.mem.span(c.PQgetvalue(r, 0, 0));
    @memcpy(buf[0..v.len], v);
    return buf[0..v.len];
}

const cmp_digest_pg =
    \\SELECT md5(string_agg(x, chr(10) ORDER BY id)) FROM (
    \\  SELECT id, concat_ws(chr(31), id::text, coalesce(partner::text, '<N>'), coalesce(name, '<N>'),
    \\    coalesce(note, '<N>'), CASE WHEN ok THEN 'T' ELSE 'F' END, coalesce(price::text, '<N>'),
    \\    coalesce(at::text, '<N>'), coalesce(extract(epoch FROM tz)::bigint::text, '<N>'),
    \\    coalesce(array_to_string(tags, '|', '<NULL>'), '<N>'), coalesce(encode(raw, 'hex'), '<N>'), uni) AS x
    \\  FROM bs_cp) t
;

const cmp_digest_node =
    \\SELECT md5(string_agg(x, chr(10) ORDER BY id)) FROM (
    \\  SELECT id, concat_ws(chr(31), id::VARCHAR, coalesce(partner::VARCHAR, '<N>'), coalesce(name, '<N>'),
    \\    coalesce(note, '<N>'), CASE WHEN ok THEN 'T' ELSE 'F' END, coalesce(price::VARCHAR, '<N>'),
    \\    coalesce(CAST("at" AS VARCHAR), '<N>'), coalesce(CAST(CAST(epoch(tz) AS BIGINT) AS VARCHAR), '<N>'),
    \\    coalesce(array_to_string(list_transform(tags, lambda x: coalesce(x, '<NULL>')), '|'), '<N>'),
    \\    coalesce(lower(hex(raw)), '<N>'), uni) AS x
    \\  FROM public.bs_cp) t
;

var copy_srv: ?@import("nodesrv.zig").Server = null;

fn serveForever(srv: *@import("nodesrv.zig").Server, lfd: c_int) void {
    srv.serve(lfd, null) catch {};
}

test "COPY: giải mã text, NULL, mảng, bytea, Unicode khớp SELECT trực tiếp trên Postgres" {
    const nodesrv = @import("nodesrv.zig");
    const a = std.testing.allocator;
    const conn = c.PQconnectdb("dbname=duck_test") orelse return error.SkipZigTest;
    defer c.PQfinish(conn);
    if (c.PQstatus(conn) != c.CONNECTION_OK) return error.SkipZigTest;
    try pgExec(conn, "SET client_min_messages = warning");
    try pgExec(conn, objects_sql);
    try pgExec(conn, "DROP TABLE IF EXISTS bs_cp");
    try pgExec(conn,
        \\CREATE TABLE bs_cp(id bigint PRIMARY KEY, partner int, name text, note text, ok boolean NOT NULL,
        \\  price numeric(16,2), at timestamp, tz timestamptz, tags text[], raw bytea, uni varchar(64));
        \\INSERT INTO bs_cp SELECT g,
        \\  CASE WHEN g % 7 = 0 THEN NULL ELSE g END,
        \\  CASE WHEN g % 5 = 0 THEN NULL ELSE 'n' || g || E'\t\\x\n\r' END,
        \\  CASE WHEN g % 3 = 0 THEN NULL WHEN g % 4 = 0 THEN '\N' ELSE E'q"s\'\\N ' || g END,
        \\  g % 2 = 0,
        \\  CASE WHEN g % 6 = 0 THEN NULL ELSE (g * 0.01)::numeric(16,2) END,
        \\  timestamp '2020-02-29 10:00:00' + (g || ' minutes')::interval,
        \\  timestamptz '2020-02-29 10:00:00+00' + (g || ' seconds')::interval,
        \\  CASE WHEN g % 8 = 0 THEN NULL WHEN g % 9 = 0 THEN '{}'::text[]
        \\       ELSE ARRAY['a' || g, 'b c', CASE WHEN g % 4 = 1 THEN NULL ELSE E'x"y\\z' END] END,
        \\  CASE WHEN g % 10 = 0 THEN NULL ELSE ('\x' || lpad(to_hex(g % 256), 2, '0') || '00ff')::bytea END,
        \\  'Dòng Ünï ' || g
        \\FROM generate_series(1, 2600) g;
    );
    defer pgExec(conn, "DROP TABLE IF EXISTS bs_cp") catch {};

    var pgbuf: [64]u8 = undefined;
    const want = try pgDigest(conn, cmp_digest_pg, &pgbuf);
    var want_copy: [64]u8 = undefined;
    @memcpy(want_copy[0..want.len], want);
    const want_s = want_copy[0..want.len];

    if (copy_srv == null) {
        copy_srv = try nodesrv.Server.open(std.heap.c_allocator, ":memory:", "tokc");
        const lfd = try nodesrv.listen(19531);
        const th = try std.Thread.spawn(.{}, serveForever, .{ &copy_srv.?, lfd });
        th.detach();
    }
    var nd = try node_mod.Node.open(.{ .name = "c", .uri = "node:127.0.0.1:19531", .token = "tokc", .appender = true });
    defer nd.close();

    const tables = [_]Table{.{ .schema = "public", .name = "bs_cp" }};
    const modes = [_]Mode{ .fetch_sql, .copy_sql, .copy_append };
    for (modes) |m| {
        try runWith(a, "dbname=duck_test", &nd, .{ .beat = noBeat }, .{ .mode = m, .append_rows = 700, .sql_rows = 1000, .tables = &tables });
        var b: [64]u8 = undefined;
        const got = try scalar(&nd, cmp_digest_node, &b);
        try std.testing.expectEqualStrings(want_s, got);
        try std.testing.expectEqualStrings("2600", try scalar(&nd, "SELECT count(*) FROM public.bs_cp", &b));
        try std.testing.expectEqualStrings("434", try scalar(&nd, "SELECT count(*) FROM public.bs_cp WHERE note = '\\N'", &b));
        try std.testing.expectEqualStrings("NULL", try scalar(&nd, "SELECT note FROM public.bs_cp WHERE id = 3", &b));
    }
}
