const std = @import("std");
const c = @import("c");
const ack = @import("ack.zig");
const config = @import("config.zig");
const relay = @import("relay.zig");
const dispatcher = @import("dispatcher.zig");
const bootstrap = @import("bootstrap.zig");
const sync = @import("sync.zig");
const node_mod = @import("client/node.zig");
const bus_mod = @import("bus.zig");
const walfeed = @import("walfeed.zig");
const Allocator = std.mem.Allocator;

pub const Config = struct {
    pg_conninfo: [:0]const u8 = "dbname=postgres",
    slot: []const u8 = "duck_slot",
    publication: []const u8 = "duck_pub",
    node_timeout_ms: i64 = 30_000,
    io_timeout_ms: u32 = 5_000,
};

/// Đánh dấu removed cho node không báo tiến độ quá `timeout_ms`, rồi ghi trạng thái ra control.
pub fn expireNodes(a: Allocator, bus: *bus_mod.Bus, now_ms: i64, timeout_ms: i64) !void {
    const nodes = try bus.readNodes(a);
    defer {
        bus_mod.Bus.freeNodes(a, nodes);
        a.free(nodes);
    }
    var exp: [64]usize = undefined;
    const n = ack.expired(nodes, now_ms, timeout_ms, &exp);
    for (exp[0..n]) |idx| try bus.markRemoved(nodes[idx].name);
    try bus.syncControl();
}

pub const Report = struct {
    bus: ?*bus_mod.Bus,
    name: []const u8,
    now: *const fn () i64,
    stop: ?*const std.atomic.Value(bool) = null,
};

fn beat(ctx: ?*anyopaque) error{Cancelled}!void {
    const rp: *Report = @ptrCast(@alignCast(ctx.?));
    if (rp.stop) |s| if (s.load(.acquire)) return error.Cancelled;
    if (rp.bus) |b| b.report(rp.name, 0, "0-0", rp.now()) catch {};
}

pub const Failure = struct { msg: [200]u8, len: usize, bus_down: bool };

/// Một node chạy trên thread riêng: bootstrap, áp dụng thay đổi từ WAL, heartbeat.
/// Thread relay không gọi các hàm của node; chỉ start, stop và takeFailure.
const idle_poll_ms: c_int = 1;

pub const NodeRunner = struct {
    const W = dispatcher.Worker(walfeed.Feed, node_mod.Node);

    gpa: Allocator,
    cfg: Config,
    spec: config.Node,
    bus: ?*bus_mod.Bus,
    nb: ?*walfeed.Feed = null,
    nd: ?*node_mod.Node = null,
    worker: ?W = null,
    thread: ?std.Thread = null,
    stop_flag: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    err_mu: sync.Mutex,
    failures: u32 = 0,
    reported: u32 = 0,
    bus_down: bool = false,
    retry_at_ms: i64 = 0,
    last_removed_check_ms: i64 = 0,
    last_error: [200]u8 = undefined,
    last_error_len: usize = 0,
    bootstraps: u32 = 0,
    node_err: [200]u8 = undefined,
    node_err_len: usize = 0,

    pub fn init(gpa: Allocator, cfg: Config, spec: config.Node, bus: ?*bus_mod.Bus) NodeRunner {
        return .{ .gpa = gpa, .cfg = cfg, .spec = spec, .bus = bus, .err_mu = sync.Mutex.init() };
    }

    pub fn deinit(self: *NodeRunner) void {
        self.stop();
        self.err_mu.deinit();
    }

    pub fn start(self: *NodeRunner) !void {
        self.stop_flag.store(false, .release);
        self.thread = try std.Thread.spawn(.{}, runLoop, .{self});
    }

    /// Dừng thread (kể cả khi đang bootstrap) rồi giải phóng kết nối của node.
    pub fn stop(self: *NodeRunner) void {
        self.stop_flag.store(true, .release);
        if (self.bus) |b| b.wake();
        if (self.thread) |t| t.join();
        self.thread = null;
        self.teardown();
    }

    fn runLoop(self: *NodeRunner) void {
        while (!self.stop_flag.load(.acquire)) {
            const seen = if (self.bus) |b| b.generation() else 0;
            if (!self.tick(relay.nowMs())) {
                if (self.nb) |f| {
                    var pfd = c.struct_pollfd{ .fd = f.sess.socket(), .events = c.POLLIN, .revents = 0 };
                    _ = c.poll(&pfd, 1, idle_poll_ms);
                } else if (self.bus) |b| b.waitGen(seen, 50) else _ = c.usleep(50 * 1000);
            }
        }
    }

    /// Lỗi mới của node kể từ lần lấy trước, để relay ghi log từ thread chính.
    pub fn takeFailure(self: *NodeRunner) ?Failure {
        self.err_mu.lock();
        defer self.err_mu.unlock();
        if (self.failures == self.reported) return null;
        self.reported = self.failures;
        var f = Failure{ .msg = undefined, .len = self.last_error_len, .bus_down = self.bus_down };
        @memcpy(f.msg[0..self.last_error_len], self.last_error[0..self.last_error_len]);
        return f;
    }

    pub fn lastError(self: *const NodeRunner) []const u8 {
        return self.last_error[0..self.last_error_len];
    }

    fn teardown(self: *NodeRunner) void {
        if (self.worker) |*w| w.deinit();
        self.worker = null;
        if (self.nb) |f| f.close();
        self.nb = null;
        if (self.nd) |n| {
            n.close();
            self.gpa.destroy(n);
        }
        self.nd = null;
    }

    pub fn isBusError(e: anyerror) bool {
        return switch (e) {
            error.ControlDown => true,
            else => false,
        };
    }

    fn fail(self: *NodeRunner, now_ms: i64, e: anyerror, what: []const u8, detail: []const u8) void {
        self.err_mu.lock();
        defer self.err_mu.unlock();
        self.bus_down = isBusError(e);
        const head = std.fmt.bufPrint(&self.last_error, "{s}: ", .{what}) catch self.last_error[0..0];
        const d = detail[0..@min(detail.len, self.last_error.len - head.len)];
        @memcpy(self.last_error[head.len..][0..d.len], d);
        self.last_error_len = head.len + d.len;
        self.failures +|= 1;
        self.teardown();
        const shift: u5 = @intCast(@min(self.failures, 6));
        self.retry_at_ms = now_ms + @min(@as(i64, 30_000), @as(i64, 500) << shift);
    }

    fn succeeded(self: *NodeRunner) void {
        self.err_mu.lock();
        defer self.err_mu.unlock();
        self.failures = 0;
        self.bus_down = false;
    }

    fn connect(self: *NodeRunner, now_ms: i64) !void {
        self.node_err_len = 0;
        const nd = try self.gpa.create(node_mod.Node);
        errdefer self.gpa.destroy(nd);
        nd.* = node_mod.Node.open(self.spec) catch |e| {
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
        const removed = if (self.bus) |b| b.isRemoved(self.spec.name) else false;
        const feed = try walfeed.Feed.open(self.gpa, self.cfg.pg_conninfo, self.cfg.slot, self.spec.name);
        feed.bus = self.bus;
        self.nb = feed;
        if (off.streamId().len == 0 or removed) {
            if (self.bus) |b| {
                try b.report(self.spec.name, 0, "0-0", now_ms);
                if (removed) try b.clearRemoved(self.spec.name);
            }
            var rp = Report{ .bus = self.bus, .name = self.spec.name, .now = relay.nowMs, .stop = &self.stop_flag };
            try bootstrap.run(self.gpa, self.cfg.pg_conninfo, nd, .{ .ctx = &rp, .beat = beat });
            self.bootstraps += 1;
        }
        self.nd = nd;
        try self.nb.?.start(self.cfg.publication);
        self.worker = W.init(self.gpa, self.spec.name, self.nb.?, nd, nd.sqlCatalog());
        self.worker.?.clock = relay.nowMs;
        self.worker.?.asm_.append_all = nd.appendOnly();
        try self.worker.?.resync();
    }

    /// Một bước của node. Trả về true nếu có việc đã làm. Gọi từ thread của node (hoặc từ test khi không có thread).
    pub fn tick(self: *NodeRunner, now_ms: i64) bool {
        if (now_ms < self.retry_at_ms) return false;
        if (self.nd == null) {
            self.connect(now_ms) catch |e| {
                var buf: [260]u8 = undefined;
                const detail = if (self.node_err_len > 0)
                    (std.fmt.bufPrint(&buf, "{s}: {s}", .{ @errorName(e), self.node_err[0..self.node_err_len] }) catch @errorName(e))
                else
                    @errorName(e);
                self.fail(now_ms, e, "kết nối/bootstrap", detail);
                return false;
            };
            self.succeeded();
        }
        if (now_ms - self.last_removed_check_ms >= 2000) {
            self.last_removed_check_ms = now_ms;
            if (self.bus != null and self.bus.?.isRemoved(self.spec.name)) {
                self.teardown();
                self.retry_at_ms = 0;
                return false;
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

test "isBusError phân biệt lỗi bus với lỗi node" {
    try std.testing.expect(NodeRunner.isBusError(error.ControlDown));
    try std.testing.expect(!NodeRunner.isBusError(error.QueryFailed));
    try std.testing.expect(!NodeRunner.isBusError(error.Timeout));
}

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
    bus: *bus_mod.Bus,
    runner: NodeRunner,
    t: i64 = 1_000_000,

    fn settle(self: *E2E, rounds: usize) !void {
        var idle: usize = 0;
        var i: usize = 0;
        while (i < rounds and idle < 6) : (i += 1) {
            self.t += 1100;
            if (self.runner.tick(self.t)) {
                idle = 0;
            } else {
                idle += 1;
                _ = c.usleep(10 * 1000);
            }
        }
    }

    fn feed(self: *E2E) *walfeed.Feed {
        return self.runner.nb.?;
    }
};

fn connTest() *c.PGconn {
    const conn = c.PQconnectdb("dbname=duck_test").?;
    const r = c.PQexec(conn, "SELECT set_config('duck.route_reads', 'off', false)");
    c.PQclear(r);
    return conn;
}

const e2e_slot = "duck_e2e_e2e";

const Env = struct {
    a: Allocator,
    conn: *c.PGconn,
    admin: relay.Session,
    cfg: Config,
    bus: bus_mod.Bus,
    e: E2E,

    fn init(a: Allocator, node_uri: []const u8, node_timeout_ms: i64) !*Env {
        const self = try a.create(Env);
        errdefer a.destroy(self);
        self.a = a;
        self.conn = connTest();
        errdefer c.PQfinish(self.conn);
        if (c.PQstatus(self.conn) != c.CONNECTION_OK) return error.SkipZigTest;
        try pgx(self.conn, "SET client_min_messages = warning");
        try pgx(self.conn, objects_sql);
        try pgx(self.conn, bus_mod.control_sql);
        try pgx(self.conn, "DELETE FROM duck_ctl.node_status; DELETE FROM duck_ctl.relay_status; DELETE FROM duck_ctl.node_flag");
        try pgx(self.conn, "DROP TABLE IF EXISTS e2e_users, e2e_log");
        try pgx(self.conn, "CREATE TABLE e2e_users(id int PRIMARY KEY, name text, tags text[]); INSERT INTO e2e_users VALUES (1,'cu','{x}'),(2,'cu2',NULL)");
        self.admin = relay.Session.connect("dbname=duck_test replication=database") catch return error.SkipZigTest;
        errdefer self.admin.close();
        if (try self.admin.slotExists(e2e_slot)) try self.admin.dropSlot(e2e_slot);
        self.cfg = .{ .pg_conninfo = "dbname=duck_test", .slot = "duck_e2e", .node_timeout_ms = node_timeout_ms };
        self.bus = bus_mod.Bus.init(a);
        errdefer self.bus.deinit();
        self.bus.timeout_ms = node_timeout_ms;
        try self.bus.attachControl(self.cfg.pg_conninfo);
        self.e = .{
            .bus = &self.bus,
            .runner = undefined,
        };
        self.e.runner = NodeRunner.init(a, self.cfg, .{ .name = "e2e", .uri = node_uri, .token = null }, &self.bus);
        return self;
    }

    fn deinit(self: *Env) void {
        self.e.runner.deinit();
        self.bus.deinit();
        self.admin.dropSlot(e2e_slot) catch {};
        self.admin.close();
        pgx(self.conn, "DROP TABLE IF EXISTS e2e_users, e2e_log") catch {};
        pgx(self.conn, "DELETE FROM duck_ctl.node_status; DELETE FROM duck_ctl.relay_status; DELETE FROM duck_ctl.node_flag") catch {};
        c.PQfinish(self.conn);
        self.a.destroy(self);
    }

    fn pg(self: *Env, sql: [:0]const u8) !void {
        try pgx(self.conn, sql);
    }

    fn nodeVal(self: *Env, sql: []const u8, buf: []u8) ![]const u8 {
        return nodeScalar(self.e.runner.nd.?, sql, buf);
    }

    fn slotConfirmed(self: *Env) !u64 {
        _ = self;
        const chk = connTest();
        defer c.PQfinish(chk);
        const sr = c.PQexec(chk, "SELECT (confirmed_flush_lsn - '0/0'::pg_lsn)::bigint FROM pg_replication_slots WHERE slot_name='duck_e2e_e2e'");
        defer c.PQclear(sr);
        return std.fmt.parseInt(u64, std.mem.span(c.PQgetvalue(sr, 0, 0)), 10);
    }

    fn removedInPg(self: *Env) !bool {
        _ = self;
        const chk = connTest();
        defer c.PQfinish(chk);
        const sr = c.PQexec(chk, "SELECT removed::int FROM duck_ctl.node_flag WHERE name = 'e2e'");
        defer c.PQclear(sr);
        if (c.PQntuples(sr) == 0) return false;
        return std.mem.span(c.PQgetvalue(sr, 0, 0))[0] == '1';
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

    try env.pg("BEGIN; CREATE TABLE e2e_log(id int PRIMARY KEY, msg text); INSERT INTO e2e_log VALUES (1,'ddl+dml'); COMMIT");
    try env.pg("ALTER TABLE e2e_users ADD COLUMN age int; UPDATE e2e_users SET age = 30 WHERE id = 3");
    try e.settle(60);
    try std.testing.expectEqual(@as(u32, 0), e.runner.failures);
    try std.testing.expectEqual(@as(u32, 1), e.runner.bootstraps);
    try std.testing.expectEqualStrings("ddl+dml", try env.nodeVal("SELECT msg FROM node.public.e2e_log WHERE id=1", &b));
    try std.testing.expectEqualStrings("30", try env.nodeVal("SELECT age FROM node.public.e2e_users WHERE id=3", &b));

    const applied = try std.fmt.parseInt(u64, try env.nodeVal("SELECT lsn::VARCHAR FROM node.main._sync_offset", &b), 10);
    const confirmed = try env.slotConfirmed();
    try std.testing.expect(confirmed > 0);
    try std.testing.expect(applied > 0);
}

test "end-to-end: node bị loại khỏi nhóm thì bootstrap lại; cờ removed đi qua Postgres" {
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

    e.t += 120_000;
    try expireNodes(std.testing.allocator, &env.bus, e.t, 60_000);
    try std.testing.expect(env.bus.isRemoved("e2e"));
    try std.testing.expect(try env.removedInPg());

    try env.pg("INSERT INTO e2e_users VALUES (50,'khi_bi_loai','{}')");
    try env.pg("DELETE FROM e2e_users WHERE id=2");

    try e.settle(80);
    try std.testing.expectEqual(@as(u32, 2), e.runner.bootstraps);
    try std.testing.expectEqualStrings("2", try env.nodeVal("SELECT count(*) FROM node.public.e2e_users", &b));
    try std.testing.expectEqualStrings("khi_bi_loai", try env.nodeVal("SELECT name FROM node.public.e2e_users WHERE id=50", &b));
    try std.testing.expect(!(try env.removedInPg()));
}
