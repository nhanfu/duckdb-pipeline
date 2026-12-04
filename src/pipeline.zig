//! Ghép relay và dispatcher thành các "vòng bơm" không chặn, dùng chung cho background worker và test.
const std = @import("std");
const c = @import("c");
const ack = @import("ack.zig");
const config = @import("config.zig");
const relay = @import("relay.zig");
const dispatcher = @import("dispatcher.zig");
const bootstrap = @import("bootstrap.zig");
const node_mod = @import("node.zig");
const Allocator = std.mem.Allocator;

pub const Config = struct {
    redis_host: [:0]const u8 = "127.0.0.1",
    redis_port: u16 = 6379,
    redis_db: u8 = 0,
    /// conninfo thường tới database cần đồng bộ (không có `replication`).
    pg_conninfo: [:0]const u8 = "dbname=postgres",
    slot: []const u8 = "duck_slot",
    publication: []const u8 = "duck_pub",
    ext_dir: ?[]const u8 = null,
    /// Node không báo cáo quá thời gian này bị loại khỏi nhóm.
    node_timeout_ms: i64 = 30_000,
    io_timeout_ms: u32 = 5_000,
};

// =================== RelayDriver ===================
pub const RelayDriver = struct {
    gpa: Allocator,
    cfg: Config,
    bus: relay.RedisRelayBus,
    sess: relay.Session,
    r: relay.Relay(relay.RedisRelayBus),
    last_sync_ms: i64 = 0,
    last_safe_ms: i64 = 0,
    last_safe: u64 = 0,
    sync_every_ms: i64 = 1000,
    /// Đặt khi server yêu cầu phản hồi (keepalive).
    want_reply: bool = false,

    pub fn open(gpa: Allocator, cfg: Config, repl_conninfo: [:0]const u8) !*RelayDriver {
        const self = try gpa.create(RelayDriver);
        errdefer gpa.destroy(self);
        self.gpa = gpa;
        self.cfg = cfg;
        self.bus = try relay.RedisRelayBus.init(gpa, cfg.redis_host, cfg.redis_port, cfg.io_timeout_ms, cfg.redis_db);
        errdefer self.bus.deinit();
        // Điểm an toàn cũ không còn đáng tin sau khi relay khởi động lại (stream có thể đã mất): đặt về 0.
        try self.bus.setSafe(0);
        self.sess = try relay.Session.connect(repl_conninfo);
        errdefer self.sess.close();
        try self.sess.ensureSlot(cfg.slot);
        try self.sess.start(cfg.slot, cfg.publication);
        self.r = relay.Relay(relay.RedisRelayBus).init(&self.bus);
        self.last_sync_ms = 0;
        self.last_safe_ms = 0;
        self.last_safe = 0;
        self.sync_every_ms = 1000;
        self.want_reply = false;
        return self;
    }

    pub fn close(self: *RelayDriver) void {
        self.sess.close();
        self.bus.deinit();
        self.gpa.destroy(self);
    }

    pub fn socket(self: *const RelayDriver) c_int {
        return self.sess.socket();
    }

    /// Một vòng: đọc tối đa `max_msgs` thông điệp, flush khi rảnh, đồng bộ trạng thái node định kỳ.
    /// Trả về true nếu có dữ liệu mới.
    pub fn pump(self: *RelayDriver, now_ms: i64, max_msgs: usize) !bool {
        var got = false;
        var i: usize = 0;
        while (i < max_msgs) : (i += 1) {
            switch (try self.sess.next()) {
                .data => |d| {
                    got = true;
                    if (try self.r.handle(d)) self.want_reply = true;
                },
                .none => break,
                .ended => return error.StreamEnded,
            }
        }
        try self.r.flushBus();
        // công bố điểm an toàn (giới hạn tần suất)
        if (self.r.safePoint()) |sp| {
            if (sp > self.last_safe and now_ms - self.last_safe_ms >= 50) {
                try self.bus.setSafe(sp);
                self.last_safe = sp;
                self.last_safe_ms = now_ms;
            }
        }
        if (self.want_reply or now_ms - self.last_sync_ms >= self.sync_every_ms) {
            try self.sync(now_ms);
            self.want_reply = false;
        }
        return got;
    }

    /// Đọc trạng thái node, loại node quá hạn, xác nhận slot, cắt stream.
    pub fn sync(self: *RelayDriver, now_ms: i64) !void {
        self.last_sync_ms = now_ms;
        const a = self.gpa;
        const nodes = try self.bus.readNodes(a);
        defer {
            relay.RedisRelayBus.freeNodes(a, nodes);
            a.free(nodes);
        }
        var exp: [64]usize = undefined;
        const n = ack.expired(nodes, now_ms, self.cfg.node_timeout_ms, &exp);
        for (exp[0..n]) |idx| {
            try self.bus.markRemoved(nodes[idx].name);
            nodes[idx].removed = true;
        }
        const before = self.r.confirmed;
        const lsn = self.r.confirmable(nodes, now_ms, self.cfg.node_timeout_ms);
        if (lsn != before) try self.bus.setConfirmed(lsn);
        try self.sess.sendStatus(lsn, false);
        try self.bus.trim(a, nodes, now_ms, self.cfg.node_timeout_ms);
    }
};

// =================== NodeRunner ===================
pub const Report = struct { bus: *dispatcher.RedisBus, name: []const u8, now: *const fn () i64 };

fn beat(ctx: ?*anyopaque) void {
    const rp: *Report = @ptrCast(@alignCast(ctx.?));
    rp.bus.report(rp.name, 0, "0-0", rp.now()) catch {};
}

pub const NodeRunner = struct {
    const W = dispatcher.Worker(dispatcher.RedisBus, node_mod.Node);

    gpa: Allocator,
    cfg: Config,
    spec: config.Node,
    nd: ?*node_mod.Node = null,
    worker: ?W = null,
    failures: u32 = 0,
    retry_at_ms: i64 = 0,
    last_removed_check_ms: i64 = 0,
    /// Lỗi gần nhất, để ghi log.
    last_error: [200]u8 = undefined,
    last_error_len: usize = 0,
    bootstraps: u32 = 0,
    /// Lỗi gần nhất đến từ Redis: bus cần kết nối lại, runner không tự sửa được.
    redis_down: bool = false,
    /// Lỗi của node ở lần connect thất bại gần nhất (copy trước khi đóng node).
    node_err: [200]u8 = undefined,
    node_err_len: usize = 0,

    pub fn init(gpa: Allocator, cfg: Config, spec: config.Node) NodeRunner {
        return .{ .gpa = gpa, .cfg = cfg, .spec = spec };
    }

    pub fn deinit(self: *NodeRunner) void {
        self.teardown();
    }

    pub fn lastError(self: *const NodeRunner) []const u8 {
        return self.last_error[0..self.last_error_len];
    }

    fn teardown(self: *NodeRunner) void {
        if (self.worker) |*w| w.deinit();
        self.worker = null;
        if (self.nd) |n| {
            n.close();
            self.gpa.destroy(n);
        }
        self.nd = null;
    }

    pub fn isRedisError(e: anyerror) bool {
        return switch (e) {
            error.Closed, error.IoError, error.Timeout, error.ConnectFailed, error.RedisError => true,
            else => false,
        };
    }

    fn fail(self: *NodeRunner, now_ms: i64, e: anyerror, what: []const u8, detail: []const u8) void {
        self.redis_down = isRedisError(e);
        const msg = std.fmt.bufPrint(&self.last_error, "{s}: {s}", .{ what, detail }) catch self.last_error[0..0];
        self.last_error_len = msg.len;
        self.teardown();
        self.failures +|= 1;
        const shift: u5 = @intCast(@min(self.failures, 6));
        self.retry_at_ms = now_ms + @min(@as(i64, 30_000), @as(i64, 500) << shift);
    }

    fn connect(self: *NodeRunner, bus: *dispatcher.RedisBus, now_ms: i64) !void {
        self.node_err_len = 0;
        const nd = try self.gpa.create(node_mod.Node);
        errdefer self.gpa.destroy(nd);
        nd.* = node_mod.Node.open(self.spec, self.cfg.ext_dir) catch |e| {
            self.node_err_len = 0;
            return e;
        };
        errdefer {
            const m = nd.lastError();
            const k = @min(m.len, self.node_err.len);
            @memcpy(self.node_err[0..k], m[0..k]);
            self.node_err_len = k;
            nd.close();
        }
        try nd.ensureOffsetTable();
        const off = try nd.readOffset();
        const removed = bus.isRemoved(self.spec.name);
        if (off.streamId().len == 0 or removed) {
            // Giữ chỗ trước (slot và stream không tiến qua node này), rồi dựng lại từ snapshot.
            try bus.report(self.spec.name, 0, "0-0", now_ms);
            if (removed) try bus.clearRemoved(self.spec.name);
            var rp = Report{ .bus = bus, .name = self.spec.name, .now = relay.nowMs };
            try bootstrap.run(self.gpa, self.cfg.pg_conninfo, nd, .{ .ctx = &rp, .beat = beat });
            self.bootstraps += 1;
        }
        self.nd = nd;
        self.worker = W.init(self.gpa, self.spec.name, bus, nd, nd.sqlCatalog());
        try self.worker.?.resync();
    }

    /// Một vòng cho node này. Trả về true nếu đã xử lý event.
    pub fn tick(self: *NodeRunner, bus: *dispatcher.RedisBus, now_ms: i64) bool {
        if (now_ms < self.retry_at_ms) return false;
        if (self.nd == null) {
            self.connect(bus, now_ms) catch |e| {
                var buf: [260]u8 = undefined;
                const detail = if (self.node_err_len > 0)
                    (std.fmt.bufPrint(&buf, "{s}: {s}", .{ @errorName(e), self.node_err[0..self.node_err_len] }) catch @errorName(e))
                else
                    @errorName(e);
                self.fail(now_ms, e, "kết nối/bootstrap", detail);
                return false;
            };
            self.failures = 0;
            self.redis_down = false;
        }
        // Bị loại khỏi nhóm trong lúc chạy: bootstrap lại.
        if (now_ms - self.last_removed_check_ms >= 2000) {
            self.last_removed_check_ms = now_ms;
            if (bus.isRemoved(self.spec.name)) {
                self.teardown();
                self.retry_at_ms = 0;
                return false; // lần tick sau connect() sẽ thấy cờ removed và bootstrap
            }
        }
        const n = self.worker.?.step(now_ms) catch |e| {
            const nd = self.nd.?;
            self.fail(now_ms, e, "áp dụng", if (e == error.QueryFailed) nd.lastError() else @errorName(e));
            return false;
        };
        return n > 0;
    }
};

test "isRedisError phân biệt lỗi Redis với lỗi node" {
    try std.testing.expect(NodeRunner.isRedisError(error.Closed));
    try std.testing.expect(NodeRunner.isRedisError(error.Timeout));
    try std.testing.expect(!NodeRunner.isRedisError(error.QueryFailed));
    try std.testing.expect(!NodeRunner.isRedisError(error.PgConnectFailed));
}

// =================== test end-to-end: Postgres -> slot -> Redis -> DuckDB ===================
const event = @import("event.zig");
const redis_mod = @import("redis.zig");
const objects_sql = @embedFile("duck_objects.sql");

fn pgx(conn: *c.PGconn, sql: [:0]const u8) !void {
    const r = c.PQexec(conn, sql.ptr) orelse return error.PgQueryFailed;
    defer c.PQclear(r);
    const st = c.PQresultStatus(r);
    if (st != c.PGRES_COMMAND_OK and st != c.PGRES_TUPLES_OK) {
        std.debug.print("PG: {s}\n", .{c.PQerrorMessage(conn)});
        return error.PgQueryFailed;
    }
}

fn nodeScalar(nd: *node_mod.Node, sql: []const u8, buf: []u8) ![]const u8 {
    var r: node_mod.Node.Result = undefined;
    try nd.run(sql, &r);
    defer r.deinit();
    const t = r.text(0, 0) orelse return "NULL";
    defer r.freeText(t);
    @memcpy(buf[0..t.len], t);
    return buf[0..t.len];
}

const E2E = struct {
    rd: *RelayDriver,
    runner: NodeRunner,
    bus: dispatcher.RedisBus,
    t: i64 = 1_000_000,

    /// Bơm cả hai phía đến khi yên (hoặc tối đa `rounds`).
    fn settle(self: *E2E, rounds: usize) !void {
        var idle: usize = 0;
        var i: usize = 0;
        while (i < rounds and idle < 6) : (i += 1) {
            self.t += 1100; // mỗi vòng cách nhau đủ để heartbeat và sync chạy
            const a = try self.rd.pump(self.t, 1000);
            const b = self.runner.tick(&self.bus, self.t);
            var pfd = c.struct_pollfd{ .fd = self.rd.socket(), .events = c.POLLIN, .revents = 0 };
            _ = c.poll(&pfd, 1, 20);
            if (a or b) idle = 0 else idle += 1;
        }
    }
};

const Env = struct {
    a: Allocator,
    conn: *c.PGconn,
    rc: redis_mod.Redis,
    admin: relay.Session,
    cfg: Config,
    e: E2E,

    const keys = [_][]const u8{ event.stream_key, event.rel_hash, event.applied_hash, event.seen_hash, event.removed_set, event.pos_hash, event.confirmed_key, event.safe_key };

    fn init(a: Allocator, node_uri: []const u8, node_timeout_ms: i64) !*Env {
        const self = try a.create(Env);
        errdefer a.destroy(self);
        self.a = a;
        self.conn = c.PQconnectdb("dbname=duck_test") orelse return error.SkipZigTest;
        errdefer c.PQfinish(self.conn);
        if (c.PQstatus(self.conn) != c.CONNECTION_OK) return error.SkipZigTest;
        self.rc = redis_mod.Redis.connectDb(a, "127.0.0.1", 6379, 2000, 15) catch return error.SkipZigTest;
        errdefer self.rc.close();
        for (keys) |k| _ = try self.rc.command(&.{ "DEL", k });
        try pgx(self.conn, "SET client_min_messages = warning");
        try pgx(self.conn, objects_sql);
        try pgx(self.conn, "DROP TABLE IF EXISTS e2e_users, e2e_log");
        // dữ liệu có sẵn TRƯỚC khi có slot: node phải nhận qua bootstrap
        try pgx(self.conn, "CREATE TABLE e2e_users(id int PRIMARY KEY, name text, tags text[]); INSERT INTO e2e_users VALUES (1,'cu','{x}'),(2,'cu2',NULL)");
        self.admin = relay.Session.connect("dbname=duck_test replication=database") catch return error.SkipZigTest;
        errdefer self.admin.close();
        if (try self.admin.slotExists("duck_e2e")) try self.admin.dropSlot("duck_e2e");
        self.cfg = .{ .pg_conninfo = "dbname=duck_test", .slot = "duck_e2e", .node_timeout_ms = node_timeout_ms, .redis_db = 15 };
        self.e = .{
            .rd = try RelayDriver.open(a, self.cfg, "dbname=duck_test replication=database"),
            .runner = NodeRunner.init(a, self.cfg, .{ .name = "e2e", .uri = node_uri, .token = null }),
            .bus = try dispatcher.RedisBus.init(a, "127.0.0.1", 6379, 2000, 15),
        };
        return self;
    }

    fn deinit(self: *Env) void {
        self.e.runner.deinit();
        self.e.bus.deinit();
        self.e.rd.close();
        self.admin.dropSlot("duck_e2e") catch {};
        self.admin.close();
        pgx(self.conn, "DROP TABLE IF EXISTS e2e_users, e2e_log") catch {};
        c.PQfinish(self.conn);
        for (keys) |k| {
            _ = self.rc.command(&.{ "DEL", k }) catch {};
        }
        self.rc.close();
        self.a.destroy(self);
    }

    fn pg(self: *Env, sql: [:0]const u8) !void {
        try pgx(self.conn, sql);
    }

    fn nodeVal(self: *Env, sql: []const u8, buf: []u8) ![]const u8 {
        return nodeScalar(self.e.runner.nd.?, sql, buf);
    }

    /// LSN slot đã được xác nhận (số nguyên).
    fn slotConfirmed(self: *Env) !u64 {
        _ = self;
        const chk = c.PQconnectdb("dbname=duck_test").?;
        defer c.PQfinish(chk);
        const sr = c.PQexec(chk, "SELECT (confirmed_flush_lsn - '0/0'::pg_lsn)::bigint FROM pg_replication_slots WHERE slot_name='duck_e2e'");
        defer c.PQclear(sr);
        return std.fmt.parseInt(u64, std.mem.span(c.PQgetvalue(sr, 0, 0)), 10);
    }
};

test "end-to-end: bootstrap, DML, DDL, xác nhận slot" {
    const env = try Env.init(std.testing.allocator, ":memory:", 60_000);
    defer env.deinit();
    const e = &env.e;
    var b: [64]u8 = undefined;

    try e.settle(60);
    try std.testing.expectEqual(@as(u32, 1), e.runner.bootstraps);
    try std.testing.expectEqualStrings("2", try env.nodeVal("SELECT count(*) FROM node.public.e2e_users", &b));

    try env.pg("INSERT INTO e2e_users VALUES (3,'moi','{a,b}')");
    try env.pg("UPDATE e2e_users SET name='cu_sua' WHERE id=1");
    try env.pg("DELETE FROM e2e_users WHERE id=2");
    try e.settle(60);
    try std.testing.expectEqualStrings("2", try env.nodeVal("SELECT count(*) FROM node.public.e2e_users", &b));
    try std.testing.expectEqualStrings("cu_sua", try env.nodeVal("SELECT name FROM node.public.e2e_users WHERE id=1", &b));
    try std.testing.expectEqualStrings("[a, b]", try env.nodeVal("SELECT tags::VARCHAR FROM node.public.e2e_users WHERE id=3", &b));

    // DDL: bảng mới + DML cùng giao dịch; cột mới + DML cùng query nhiều câu
    try env.pg("BEGIN; CREATE TABLE e2e_log(id int PRIMARY KEY, msg text); INSERT INTO e2e_log VALUES (1,'ddl+dml'); COMMIT");
    try env.pg("ALTER TABLE e2e_users ADD COLUMN age int; UPDATE e2e_users SET age = 30 WHERE id = 3");
    try e.settle(60);
    try std.testing.expectEqual(@as(u32, 0), e.runner.failures);
    try std.testing.expectEqual(@as(u32, 1), e.runner.bootstraps);
    try std.testing.expectEqualStrings("ddl+dml", try env.nodeVal("SELECT msg FROM node.public.e2e_log WHERE id=1", &b));
    try std.testing.expectEqualStrings("30", try env.nodeVal("SELECT age FROM node.public.e2e_users WHERE id=3", &b));

    // slot được xác nhận, và không vượt quá LSN node đã áp
    const applied = try std.fmt.parseInt(u64, try env.nodeVal("SELECT lsn::VARCHAR FROM node.main._sync_offset", &b), 10);
    const confirmed = try env.slotConfirmed();
    try std.testing.expect(confirmed > 0);
    try std.testing.expect(confirmed <= applied or confirmed <= e.rd.r.wal_end);
    try std.testing.expect(applied > 0);
}

test "Redis mất dữ liệu: relay đọc lại từ slot, dispatcher không mất và không trùng" {
    const env = try Env.init(std.testing.allocator, ":memory:", 60_000);
    defer env.deinit();
    const e = &env.e;
    var b: [64]u8 = undefined;
    try e.settle(60);
    try std.testing.expectEqualStrings("2", try env.nodeVal("SELECT count(*) FROM node.public.e2e_users", &b));

    // thay đổi mới chỉ đi qua relay vào Redis, node CHƯA áp
    try env.pg("INSERT INTO e2e_users VALUES (10,'chua_ap','{}')");
    try env.pg("UPDATE e2e_users SET name='doi' WHERE id=1");
    var i: usize = 0;
    while (i < 20) : (i += 1) {
        e.t += 1100;
        _ = try e.rd.pump(e.t, 1000);
        var pfd = c.struct_pollfd{ .fd = e.rd.socket(), .events = c.POLLIN, .revents = 0 };
        _ = c.poll(&pfd, 1, 20);
    }
    const len = try env.rc.command(&.{ "XLEN", event.stream_key });
    try std.testing.expect(len.int > 0);
    const confirmed_before = try env.slotConfirmed();

    // Redis "crash": mất phần đuôi AOF gồm stream, relation và điểm an toàn; relay khởi động lại
    _ = try env.rc.command(&.{ "DEL", event.stream_key, event.rel_hash, event.safe_key });
    e.rd.close();
    e.rd = try RelayDriver.open(env.a, env.cfg, "dbname=duck_test replication=database");

    try e.settle(80);
    try std.testing.expectEqualStrings("3", try env.nodeVal("SELECT count(*) FROM node.public.e2e_users", &b));
    try std.testing.expectEqualStrings("chua_ap", try env.nodeVal("SELECT name FROM node.public.e2e_users WHERE id=10", &b));
    try std.testing.expectEqualStrings("doi", try env.nodeVal("SELECT name FROM node.public.e2e_users WHERE id=1", &b));
    try std.testing.expectEqual(@as(u32, 1), e.runner.bootstraps); // phục hồi từ WAL, không bootstrap lại
    try std.testing.expect((try env.slotConfirmed()) >= confirmed_before);
}

test "slot không tiến quá node chậm" {
    const env = try Env.init(std.testing.allocator, ":memory:", 600_000);
    defer env.deinit();
    const e = &env.e;
    try e.settle(60); // node bắt kịp
    const caught = try env.slotConfirmed();
    // node ngừng chạy; Postgres tiếp tục ghi, relay vẫn nhận
    var n: usize = 0;
    while (n < 5) : (n += 1) {
        var q: [96]u8 = @splat(0);
        _ = std.fmt.bufPrint(q[0..95], "INSERT INTO e2e_users VALUES ({d}, 'x', NULL)", .{100 + n}) catch unreachable;
        try env.pg(@ptrCast(&q));
    }
    var i: usize = 0;
    while (i < 30) : (i += 1) {
        e.t += 1100;
        _ = try e.rd.pump(e.t, 1000);
        var pfd = c.struct_pollfd{ .fd = e.rd.socket(), .events = c.POLLIN, .revents = 0 };
        _ = c.poll(&pfd, 1, 20);
    }
    // slot chỉ có thể đứng ở mức node đã áp (hoặc nhích nhẹ do WAL không thuộc publication), không tới các INSERT mới
    const stuck = try env.slotConfirmed();
    try std.testing.expect(stuck < e.rd.r.last_commit);
    try std.testing.expect(stuck >= caught);
    // node chạy lại: slot đuổi kịp
    try e.settle(60);
    try std.testing.expect((try env.slotConfirmed()) >= e.rd.r.last_commit);
}

test "node bị loại khỏi nhóm thì bootstrap lại; slot không bị giữ bởi node đã loại" {
    const path = "/tmp/duck_e2e_node.duckdb";
    _ = c.unlink(path);
    _ = c.unlink(path ++ ".wal");
    defer _ = c.unlink(path);
    const env = try Env.init(std.testing.allocator, path, 60_000);
    defer env.deinit();
    const e = &env.e;
    var b: [64]u8 = undefined;
    try e.settle(60);
    try std.testing.expectEqual(@as(u32, 1), e.runner.bootstraps);

    // node im lặng quá hạn: relay loại nó khỏi nhóm
    e.t += 120_000;
    try e.rd.sync(e.t);
    const rm = try env.rc.command(&.{ "SISMEMBER", event.removed_set, "e2e" });
    try std.testing.expectEqual(@as(i64, 1), rm.int);

    // trong lúc bị loại, dữ liệu thay đổi mà node không nhận
    try env.pg("INSERT INTO e2e_users VALUES (50,'khi_bi_loai','{}')");
    try env.pg("DELETE FROM e2e_users WHERE id=2");

    // node quay lại: thấy cờ removed, bootstrap lại từ snapshot Postgres
    try e.settle(80);
    try std.testing.expectEqual(@as(u32, 2), e.runner.bootstraps);
    try std.testing.expectEqualStrings("2", try env.nodeVal("SELECT count(*) FROM node.public.e2e_users", &b));
    try std.testing.expectEqualStrings("khi_bi_loai", try env.nodeVal("SELECT name FROM node.public.e2e_users WHERE id=50", &b));
    const rm2 = try env.rc.command(&.{ "SISMEMBER", event.removed_set, "e2e" });
    try std.testing.expectEqual(@as(i64, 0), rm2.int);
}
