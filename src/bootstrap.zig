//! Bootstrap node từ snapshot nhất quán của Postgres (ADR 0002 mục 13), không đi qua Redis.
//! Dùng một transaction REPEATABLE READ: dựng lại từng bảng trên node rồi đổ dữ liệu theo con trỏ.
//! Node sau đó đọc stream từ đầu phần còn giữ lại; các event cũ hơn snapshot được replay idempotent
//! (upsert/delete theo khóa) nên trạng thái hội tụ.
const std = @import("std");
const c = @import("c");
const ddl = @import("ddl.zig");
const sqlgen = @import("sqlgen.zig");
const typemap = @import("typemap.zig");
const node_mod = @import("node.zig");
const Allocator = std.mem.Allocator;

pub const Error = error{ PgConnectFailed, PgQueryFailed } || node_mod.Error || ddl.Error || typemap.LiteralError;

pub const Heartbeat = struct {
    ctx: ?*anyopaque = null,
    beat: *const fn (ctx: ?*anyopaque) void,
    fn call(self: Heartbeat) void {
        self.beat(self.ctx);
    }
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

fn dumpTable(a: Allocator, pg: Pg, nd: *node_mod.Node, spec: ddl.Spec, hb: Heartbeat) Error!void {
    // SELECT "c1","c2" FROM "s"."t"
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
    try head.writer.writeAll(if (spec.pk.len > 0) "INSERT OR REPLACE INTO " else "INSERT INTO ");
    try sqlgen.catalogPrefix(&head.writer, .{ .catalog = nd.sqlCatalog() });
    try sqlgen.ident(&head.writer, spec.schema);
    try head.writer.writeByte('.');
    try sqlgen.ident(&head.writer, spec.name);
    try head.writer.writeAll(" (");
    for (spec.columns, 0..) |col, i| {
        if (i > 0) try head.writer.writeAll(", ");
        try sqlgen.ident(&head.writer, col.name);
    }
    try head.writer.writeAll(") VALUES ");

    while (true) {
        const r = try pg.query("FETCH 1000 FROM duck_bs");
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

/// Dựng lại toàn bộ dữ liệu của node từ Postgres. Cuối cùng đặt `_sync_offset` về đầu stream.
pub fn run(a: Allocator, pg_conninfo: [:0]const u8, nd: *node_mod.Node, hb: Heartbeat) Error!void {
    const conn = c.PQconnectdb(pg_conninfo.ptr) orelse return error.PgConnectFailed;
    defer c.PQfinish(conn);
    if (c.PQstatus(conn) != c.CONNECTION_OK) return error.PgConnectFailed;
    const pg = Pg{ .conn = conn };

    try pg.exec("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
    defer pg.exec("ROLLBACK") catch {};
    const list = try pg.query("SELECT schemaname, tablename FROM duck_replicated_tables()");
    defer c.PQclear(list);
    try nd.ensureOffsetTable();
    const ntables: usize = @intCast(c.PQntuples(list));
    for (0..ntables) |i| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const aa = arena.allocator();
        const schema = cell(list, i, 0);
        const name = cell(list, i, 1);
        var qb = std.Io.Writer.Allocating.init(aa);
        try qb.writer.writeAll("SELECT duck_table_spec((quote_ident(");
        try typemap.writeLiteral(&qb.writer, 25, schema);
        try qb.writer.writeAll(") || '.' || quote_ident(");
        try typemap.writeLiteral(&qb.writer, 25, name);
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
        try dumpTable(aa, pg, nd, spec, hb);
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

    var nd = try node_mod.Node.open(.{ .name = "t", .uri = ":memory:", .token = null }, null);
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
    var nd = try node_mod.Node.open(.{ .name = "t", .uri = ":memory:", .token = null }, null);
    defer nd.close();
    try std.testing.expectError(error.PgConnectFailed, run(a, "host=127.0.0.1 port=1 connect_timeout=1 dbname=x", &nd, .{ .beat = noBeat }));
}
