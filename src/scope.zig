//! Áp phạm vi replicate (database/schema/bảng trong YAML) lên Postgres và Redis.
//! - Postgres: tạo lại publication theo cấu hình (chỉ khi băm phạm vi đổi, lưu trong COMMENT của publication).
//! - Redis: phạm vi đổi nghĩa là node đang giữ tập bảng khác, nên đánh dấu mọi node cần dựng lại từ snapshot.
const std = @import("std");
const c = @import("c");
const appconfig = @import("appconfig.zig");
const event = @import("event.zig");
const redis_mod = @import("redis.zig");
const Allocator = std.mem.Allocator;

pub const Error = error{ PgConnectFailed, PgQueryFailed, RedisFailed } || Allocator.Error;

pub const Result = struct {
    /// Publication đã được tạo lại.
    publication_changed: bool = false,
    /// Các node bị đánh dấu dựng lại (phạm vi khác lần trước).
    nodes_marked: bool = false,
};

pub const prefix = "duck-scope:";

/// Lỗi cuối cùng từ Postgres (để hiển thị cho người dùng).
pub const Pg = struct {
    conn: *c.PGconn,

    pub fn connect(conninfo: [:0]const u8) Error!Pg {
        const conn = c.PQconnectdb(conninfo.ptr) orelse return error.PgConnectFailed;
        if (c.PQstatus(conn) != c.CONNECTION_OK) {
            c.PQfinish(conn);
            return error.PgConnectFailed;
        }
        return .{ .conn = conn };
    }

    pub fn close(self: Pg) void {
        c.PQfinish(self.conn);
    }

    pub fn errorMessage(self: Pg) []const u8 {
        return std.mem.trim(u8, std.mem.span(c.PQerrorMessage(self.conn)), " \n");
    }

    pub fn exec(self: Pg, sql: [:0]const u8) Error!void {
        const r = c.PQexec(self.conn, sql.ptr) orelse return error.PgQueryFailed;
        defer c.PQclear(r);
        switch (c.PQresultStatus(r)) {
            c.PGRES_COMMAND_OK, c.PGRES_TUPLES_OK => {},
            else => return error.PgQueryFailed,
        }
    }

    /// Giá trị ô đầu tiên (dạng text) hoặc null.
    pub fn scalar(self: Pg, a: Allocator, sql: [:0]const u8) Error!?[]u8 {
        const r = c.PQexec(self.conn, sql.ptr) orelse return error.PgQueryFailed;
        defer c.PQclear(r);
        if (c.PQresultStatus(r) != c.PGRES_TUPLES_OK) return error.PgQueryFailed;
        if (c.PQntuples(r) == 0 or c.PQgetisnull(r, 0, 0) != 0) return null;
        return try a.dupe(u8, std.mem.span(c.PQgetvalue(r, 0, 0)));
    }
};

/// Thử SQL publication trong một transaction rồi ROLLBACK: bắt lỗi schema/bảng không tồn tại, thiếu quyền.
pub fn dryRun(a: Allocator, pg: Pg, app: *const appconfig.App, publication: []const u8) Error!void {
    const sql = try app.publicationSql(a, publication);
    defer a.free(sql);
    const full = try std.fmt.allocPrintSentinel(a, "BEGIN; {s}; ROLLBACK", .{sql}, 0);
    defer a.free(full);
    pg.exec(full) catch |e| {
        pg.exec("ROLLBACK") catch {};
        return e;
    };
}

/// Đưa publication về đúng phạm vi cấu hình. Trả true nếu đã đổi.
pub fn applyPublication(a: Allocator, pg: Pg, app: *const appconfig.App, publication: []const u8) Error!bool {
    var hash: [16]u8 = undefined;
    try app.scopeHash(a, &hash);
    const q = try std.fmt.allocPrintSentinel(a, "SELECT coalesce(obj_description(oid, 'pg_publication'), '') FROM pg_publication WHERE pubname = '{s}'", .{publication}, 0);
    defer a.free(q);
    if (try pg.scalar(a, q)) |cur| {
        defer a.free(cur);
        if (std.mem.startsWith(u8, cur, prefix) and std.mem.eql(u8, cur[prefix.len..], &hash)) return false;
    }
    const sql = try app.publicationSql(a, publication);
    defer a.free(sql);
    const z = try a.dupeSentinel(u8, sql, 0);
    defer a.free(z);
    try pg.exec(z); // một câu Query nhiều lệnh: chạy trong một transaction ngầm
    // bảng mới vào phạm vi mà chưa có khóa chính cần REPLICA IDENTITY FULL
    const fix = try std.fmt.allocPrintSentinel(a,
        \\DO $$ BEGIN IF to_regproc('duck_fix_replica_identity') IS NOT NULL THEN
        \\  PERFORM duck_fix_replica_identity(c.oid) FROM pg_publication_tables p
        \\    JOIN pg_namespace n ON n.nspname = p.schemaname JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = p.tablename
        \\    WHERE p.pubname = '{s}' AND c.relkind IN ('r', 'p');
        \\END IF; END $$
    , .{publication}, 0);
    defer a.free(fix);
    try pg.exec(fix);
    return true;
}

/// So băm phạm vi với Redis. Chưa có: ghi nhận. Khác: đánh dấu mọi node dựng lại rồi ghi băm mới.
pub fn syncRedis(a: Allocator, app: *const appconfig.App) Error!bool {
    var hash: [16]u8 = undefined;
    try app.scopeHash(a, &hash);
    const host = try a.dupeSentinel(u8, app.redis_host, 0);
    defer a.free(host);
    var r = redis_mod.Redis.connectDb(a, host, app.redis_port, 5000, app.redis_db) catch return error.RedisFailed;
    defer r.close();
    const cur = r.command(&.{ "GET", event.scope_key }) catch return error.RedisFailed;
    const prev: ?[]const u8 = switch (cur) {
        .bulk => |b| b,
        else => null,
    };
    if (prev) |p| if (std.mem.eql(u8, p, &hash)) return false;
    var marked = false;
    if (prev != null) {
        for (app.nodes) |n| {
            _ = r.command(&.{ "SADD", event.removed_set, n.name }) catch return error.RedisFailed;
            marked = true;
        }
    }
    _ = r.command(&.{ "SET", event.scope_key, &hash }) catch return error.RedisFailed;
    return marked;
}

/// Một lần áp đầy đủ: Postgres rồi Redis (thứ tự này để node dựng lại luôn thấy publication mới).
pub fn sync(a: Allocator, app: *const appconfig.App, publication: []const u8) Error!Result {
    const ci = try app.conninfo(a);
    defer a.free(ci);
    const pg = try Pg.connect(ci);
    defer pg.close();
    var res: Result = .{};
    res.publication_changed = try applyPublication(a, pg, app, publication);
    res.nodes_marked = try syncRedis(a, app);
    return res;
}

// ---------------- tests (Postgres `duck_test` + Redis db 15) ----------------
fn testApp(a: Allocator, text: []const u8) !appconfig.App {
    var d: appconfig.Diag = .{};
    return appconfig.parse(a, text, &d);
}

fn pubTables(a: Allocator, pg: Pg, pubname: []const u8) ![]u8 {
    const q = try std.fmt.allocPrintSentinel(a, "SELECT coalesce(string_agg(schemaname || '.' || tablename, ',' ORDER BY schemaname, tablename), '') FROM pg_publication_tables WHERE pubname = '{s}'", .{pubname}, 0);
    defer a.free(q);
    return (try pg.scalar(a, q)) orelse error.PgQueryFailed;
}

test "áp phạm vi: publication đúng, idempotent, đổi phạm vi thì dựng lại node" {
    const a = std.testing.allocator;
    const pg = Pg.connect("dbname=duck_test") catch return error.SkipZigTest;
    defer pg.close();
    var rr = redis_mod.Redis.connectDb(a, "127.0.0.1", 6379, 2000, 15) catch return error.SkipZigTest;
    defer rr.close();
    try pg.exec("SET client_min_messages = warning; CREATE SCHEMA IF NOT EXISTS sc_a; CREATE SCHEMA IF NOT EXISTS sc_b; " ++
        "CREATE TABLE IF NOT EXISTS public._ddl_log(id bigserial PRIMARY KEY, ts timestamptz DEFAULT now(), spec jsonb NOT NULL); " ++
        "CREATE TABLE IF NOT EXISTS sc_a.t1(id int PRIMARY KEY); CREATE TABLE IF NOT EXISTS sc_a.t2(id int PRIMARY KEY); " ++
        "CREATE TABLE IF NOT EXISTS sc_b.u1(id int PRIMARY KEY); CREATE TABLE IF NOT EXISTS sc_b.u2(id int PRIMARY KEY)");
    defer pg.exec("DROP PUBLICATION IF EXISTS duck_scope_test; DROP SCHEMA sc_a CASCADE; DROP SCHEMA sc_b CASCADE") catch {};
    _ = try rr.command(&.{ "DEL", event.scope_key, event.removed_set });
    defer _ = rr.command(&.{ "DEL", event.scope_key, event.removed_set }) catch {};

    const head = "redis: { db: 15 }\nnodes:\n  - { name: tn1, uri: \":memory:\" }\n  - { name: tn2, uri: \":memory:\" }\nreplicate:\n  database: duck_test\n  schemas:\n";
    var app1 = try testApp(a, head ++ "    - sc_a\n    - name: sc_b\n      tables: [u1]\n");
    defer app1.deinit();

    const r1 = try sync(a, &app1, "duck_scope_test");
    try std.testing.expect(r1.publication_changed);
    try std.testing.expect(!r1.nodes_marked); // lần đầu: chưa có băm cũ, chỉ ghi nhận
    const t1 = try pubTables(a, pg, "duck_scope_test");
    defer a.free(t1);
    try std.testing.expectEqualStrings("public._ddl_log,sc_a.t1,sc_a.t2,sc_b.u1", t1);

    const r2 = try sync(a, &app1, "duck_scope_test");
    try std.testing.expect(!r2.publication_changed and !r2.nodes_marked); // không đổi: không làm gì

    // đổi phạm vi: thêm u2, bỏ schema sc_a
    var app2 = try testApp(a, head ++ "    - name: sc_b\n      tables: [u1, u2]\n");
    defer app2.deinit();
    const r3 = try sync(a, &app2, "duck_scope_test");
    try std.testing.expect(r3.publication_changed and r3.nodes_marked);
    const t2 = try pubTables(a, pg, "duck_scope_test");
    defer a.free(t2);
    try std.testing.expectEqualStrings("public._ddl_log,sc_b.u1,sc_b.u2", t2);
    const rm = try rr.command(&.{ "SCARD", event.removed_set });
    try std.testing.expectEqual(@as(i64, 2), rm.int);
}

test "dryRun bắt bảng không tồn tại và không để lại gì" {
    const a = std.testing.allocator;
    const pg = Pg.connect("dbname=duck_test") catch return error.SkipZigTest;
    defer pg.close();
    var app = try testApp(a, "replicate:\n  database: duck_test\n  schemas:\n    - name: public\n      tables: [khong_ton_tai_xyz]\n");
    defer app.deinit();
    try std.testing.expectError(error.PgQueryFailed, dryRun(a, pg, &app, "duck_scope_dry"));
    const left = try pg.scalar(a, "SELECT 1 FROM pg_publication WHERE pubname = 'duck_scope_dry'");
    try std.testing.expect(left == null);
}
