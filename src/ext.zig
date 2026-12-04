//! Điểm vào Zig của extension Postgres. C (ext/duck.c) gọi vào đây qua ABI C.
//! Quy ước: Zig không gọi ereport; mọi lỗi trả về dưới dạng mã + thông báo để C ném.
const std = @import("std");
const core = @import("root.zig");
const config = core.config;
const pipeline = core.pipeline;
const relay = core.relay;
const route = core.route;
const dispatcher = core.dispatcher;

const gpa = std.heap.c_allocator;

// ---- C cung cấp ----
extern fn duck_c_log(level: c_int, msg: [*:0]const u8) void;
extern fn duck_c_wait(sock: c_int, timeout_ms: c_long) c_int;
extern fn duck_c_guc_str(id: c_int) ?[*:0]const u8;
extern fn duck_c_guc_int(id: c_int) c_int;
extern fn duck_c_sleep_ms(ms: c_long) void;
extern fn duck_c_interrupted() c_int;

const Guc = struct {
    const redis_host = 0;
    const conninfo = 1;
    const slot = 2;
    const nodes = 3;
    const ext_dir = 4;
    const publication = 5;
    const redis_port = 0;
    const node_timeout_s = 1;
    const wait_ms = 2;
    const redis_db = 3;
};

const LOG = 0;
const WARNING = 1;

fn logf(level: c_int, comptime fmt: []const u8, args: anytype) void {
    var buf: [512]u8 = undefined;
    const m = std.fmt.bufPrint(&buf, fmt ++ "\x00", args) catch {
        duck_c_log(level, "(thông báo quá dài)");
        return;
    };
    duck_c_log(level, @ptrCast(m.ptr));
}

fn gucStr(id: c_int, default: [:0]const u8) [:0]const u8 {
    if (duck_c_guc_str(id)) |p| {
        const s = std.mem.span(p);
        if (s.len > 0) return s;
    }
    return default;
}

fn loadConfig() pipeline.Config {
    return .{
        .redis_host = gucStr(Guc.redis_host, "127.0.0.1"),
        .redis_port = @intCast(duck_c_guc_int(Guc.redis_port)),
        .redis_db = @intCast(duck_c_guc_int(Guc.redis_db)),
        .pg_conninfo = gucStr(Guc.conninfo, "dbname=postgres"),
        .slot = gucStr(Guc.slot, "duck_slot"),
        .publication = gucStr(Guc.publication, "duck_pub"),
        .ext_dir = if (duck_c_guc_str(Guc.ext_dir)) |p| (if (std.mem.span(p).len > 0) std.mem.span(p) else null) else null,
        .node_timeout_ms = @as(i64, duck_c_guc_int(Guc.node_timeout_s)) * 1000,
    };
}

// =================== SQL: LSN ===================
export fn duck_zig_parse_lsn(s: [*]const u8, len: usize, out: *u64) c_int {
    out.* = core.lsn.parse(s[0..len]) catch return 1;
    return 0;
}

// =================== relay (background worker) ===================
export fn duck_zig_relay_main() void {
    while (true) {
        relayLoop() catch |e| logf(WARNING, "duck relay: {s}, thử lại sau", .{@errorName(e)});
        _ = duck_c_wait(-1, 2000);
    }
}

fn relayLoop() !void {
    const cfg = loadConfig();
    var buf: [600]u8 = undefined;
    const repl = std.fmt.bufPrint(&buf, "{s} replication=database\x00", .{cfg.pg_conninfo}) catch return error.NoSpaceLeft;
    const drv = try pipeline.RelayDriver.open(gpa, cfg, repl[0 .. repl.len - 1 :0]);
    defer drv.close();
    logf(LOG, "duck relay: đang đọc slot {s}", .{cfg.slot});
    while (true) {
        const got = drv.pump(relay.nowMs(), 1000) catch |e| {
            logf(WARNING, "duck relay: {s} (pg: {s})", .{ @errorName(e), drv.sess.errorMessage() });
            return e;
        };
        _ = duck_c_wait(if (got) -1 else drv.socket(), if (got) 0 else 500);
    }
}

// =================== dispatcher (background worker) ===================
export fn duck_zig_dispatcher_main() void {
    while (true) {
        dispatcherLoop() catch |e| logf(WARNING, "duck dispatcher: {s}, thử lại sau", .{@errorName(e)});
        _ = duck_c_wait(-1, 2000);
    }
}

var g_runners: ?[]pipeline.NodeRunner = null;

/// C gọi khi tiến trình thoát: đóng mọi DuckDB để không còn luồng sống lúc destructor tĩnh của libduckdb chạy.
export fn duck_zig_shutdown() void {
    if (g_runners) |rs| {
        for (rs) |*r| r.deinit();
        g_runners = null;
    }
    if (pool) |*p| p.deinit();
    pool = null;
}

fn dispatcherLoop() !void {
    const cfg = loadConfig();
    const nodes_text = try gpa.dupe(u8, if (duck_c_guc_str(Guc.nodes)) |p| std.mem.span(p) else "");
    defer gpa.free(nodes_text);
    const nodes = try config.parseNodes(gpa, nodes_text);
    defer gpa.free(nodes);
    var bus = try dispatcher.RedisBus.init(gpa, cfg.redis_host, cfg.redis_port, cfg.io_timeout_ms, cfg.redis_db);
    defer bus.deinit();
    const runners = try gpa.alloc(pipeline.NodeRunner, nodes.len);
    defer gpa.free(runners);
    for (nodes, 0..) |n, i| runners[i] = pipeline.NodeRunner.init(gpa, cfg, n);
    g_runners = runners;
    defer {
        g_runners = null;
        for (runners) |*r| r.deinit();
    }
    logf(LOG, "duck dispatcher: {d} node", .{nodes.len});

    while (true) {
        var any = false;
        const now = relay.nowMs();
        for (runners) |*r| {
            const before = r.failures;
            if (r.tick(&bus, now)) any = true;
            if (r.failures != before) {
                logf(WARNING, "duck dispatcher: node {s}: {s}", .{ r.spec.name, r.lastError() });
                if (r.redis_down) return error.RedisDown;
            }
        }
        _ = duck_c_wait(-1, if (any) 0 else 50);
        // đổi `duck.nodes` (SIGHUP): dựng lại
        const cur = if (duck_c_guc_str(Guc.nodes)) |p| std.mem.span(p) else "";
        if (!std.mem.eql(u8, cur, nodes_text)) return;
    }
}

// =================== backend: truy vấn node, chờ LSN, định tuyến ===================
var pool: ?route.Pool = null;
var pool_text: ?[]u8 = null;
var pool_cfgs: ?[]config.Node = null;

fn getPool() !*route.Pool {
    const cur = if (duck_c_guc_str(Guc.nodes)) |p| std.mem.span(p) else "";
    if (pool != null and pool_text != null and std.mem.eql(u8, pool_text.?, cur)) return &pool.?;
    if (pool) |*p| p.deinit();
    pool = null;
    if (pool_cfgs) |c| gpa.free(c);
    if (pool_text) |t| gpa.free(t);
    pool_text = try gpa.dupe(u8, cur);
    pool_cfgs = try config.parseNodes(gpa, pool_text.?);
    const ext_dir: ?[]const u8 = if (duck_c_guc_str(Guc.ext_dir)) |p| (if (std.mem.span(p).len > 0) std.mem.span(p) else null) else null;
    pool = try route.Pool.init(gpa, pool_cfgs.?, ext_dir);
    return &pool.?;
}

fn setErr(buf: [*]u8, len: usize, msg: []const u8) void {
    if (len == 0) return;
    const n = @min(msg.len, len - 1);
    @memcpy(buf[0..n], msg[0..n]);
    buf[n] = 0;
}

/// Chạy truy vấn trên node có tên. Trả handle hoặc null (và `err`).
export fn duck_zig_query(node: [*:0]const u8, sql: [*:0]const u8, as_json: c_int, err: [*]u8, errlen: usize) ?*route.Rows {
    const p = getPool() catch |e| {
        setErr(err, errlen, @errorName(e));
        return null;
    };
    const idx = p.byName(std.mem.span(node)) orelse {
        setErr(err, errlen, "node không tồn tại trong duck.nodes");
        return null;
    };
    const nd = p.open(idx) catch {
        setErr(err, errlen, "không kết nối được node");
        p.invalidate(idx);
        return null;
    };
    var rows = route.fetch(gpa, nd, std.mem.span(sql), as_json != 0) catch |e| {
        setErr(err, errlen, if (e == error.QueryFailed) nd.lastError() else @errorName(e));
        return null;
    };
    const h = gpa.create(route.Rows) catch {
        rows.deinit();
        setErr(err, errlen, "hết bộ nhớ");
        return null;
    };
    h.* = rows;
    return h;
}

export fn duck_zig_rows(h: *route.Rows) usize {
    return h.nrows;
}
export fn duck_zig_cols(h: *route.Rows) usize {
    return h.ncols;
}
/// Con trỏ tới text (kết thúc bằng NUL) của ô, hoặc NULL nếu giá trị NULL.
export fn duck_zig_cell(h: *route.Rows, row: usize, col: usize) ?[*:0]const u8 {
    const c = h.cells[row * h.ncols + col] orelse return null;
    return c.ptr;
}
export fn duck_zig_free(h: *route.Rows) void {
    h.deinit();
    gpa.destroy(h);
}

fn sleepFn(_: ?*anyopaque, ms: i64) bool {
    duck_c_sleep_ms(@intCast(ms));
    return duck_c_interrupted() == 0;
}

/// 0 đạt LSN, 1 hết hạn, 2 lỗi, 3 bị ngắt.
export fn duck_zig_wait_lsn(node: [*:0]const u8, lsn: u64, timeout_ms: c_int, err: [*]u8, errlen: usize) c_int {
    const p = getPool() catch |e| {
        setErr(err, errlen, @errorName(e));
        return 2;
    };
    const idx = p.byName(std.mem.span(node)) orelse {
        setErr(err, errlen, "node không tồn tại trong duck.nodes");
        return 2;
    };
    const nd = p.open(idx) catch {
        p.invalidate(idx);
        setErr(err, errlen, "không kết nối được node");
        return 2;
    };
    const r = route.waitLsn(nd, lsn, timeout_ms, null, sleepFn, relay.nowMs) catch {
        setErr(err, errlen, nd.lastError());
        p.invalidate(idx);
        return 2;
    };
    return switch (r) {
        .reached => 0,
        .timeout => 1,
        .interrupted => 3,
    };
}

/// Định tuyến một SELECT. 0: thành công (`out` là handle); 1: rơi về Postgres;
/// 2: lỗi dữ liệu thật (err); 3: node chưa đạt LSN trong thời hạn; 4: bị ngắt.
export fn duck_zig_route(sql: [*:0]const u8, min_lsn: u64, out: *?*route.Rows, err: [*]u8, errlen: usize) c_int {
    const text = std.mem.span(sql);
    if (!route.singleStatement(text) or !route.startsWithSelect(text) or route.looksVolatile(text)) return 1;
    const p = getPool() catch return 1;
    const pick = p.next() catch return 1;
    if (min_lsn > 0) {
        const r = route.waitLsn(pick.nd, min_lsn, duck_c_guc_int(Guc.wait_ms), null, sleepFn, relay.nowMs) catch {
            p.invalidate(pick.idx);
            return 1;
        };
        switch (r) {
            .reached => {},
            .timeout => {
                setErr(err, errlen, "node chưa áp tới LSN của giao dịch vừa commit");
                return 3;
            },
            .interrupted => return 4,
        }
    }
    var rows = route.fetch(gpa, pick.nd, text, false) catch {
        const msg = pick.nd.lastError();
        switch (route.classify(msg)) {
            .hard_error => {
                setErr(err, errlen, msg);
                return 2;
            },
            .fallback => {
                if (std.mem.indexOf(u8, msg, "IO Error") != null or std.mem.indexOf(u8, msg, "HTTP") != null) p.invalidate(pick.idx);
                return 1;
            },
        }
    };
    const h = gpa.create(route.Rows) catch {
        rows.deinit();
        return 1;
    };
    h.* = rows;
    out.* = h;
    return 0;
}
