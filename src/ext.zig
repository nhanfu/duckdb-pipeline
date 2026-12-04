//! Điểm vào Zig của extension Postgres. C (ext/duck.c) gọi vào đây qua ABI C.
//! Quy ước: Zig không gọi ereport; mọi lỗi trả về dưới dạng mã + thông báo để C ném.
const std = @import("std");
const core = @import("root.zig");
const config = core.config;
const pipeline = core.pipeline;
const relay = core.relay;
const route = core.route;
const dispatcher = core.dispatcher;
const appconfig = core.appconfig;
const scope = core.scope;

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
    const config_file = 6;
    const redis_port = 0;
    const node_timeout_s = 1;
    const wait_ms = 2;
    const redis_db = 3;
    const config_gen = 4;
    const enabled = 5;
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

// =================== cấu hình ===================
// Nếu `duck.config_file` đặt thì mọi thiết lập (Postgres, Redis, node, phạm vi) lấy từ YAML; nếu không thì
// dùng các GUC duck.*. File được đọc lại khi `duck.config_generation` hoặc đường dẫn đổi (duckctl reload).
var cfg_app: ?appconfig.App = null;
var cfg_nodes_text: ?[]u8 = null;
var cfg_conninfo: ?[:0]u8 = null;
var cfg_seen_gen: c_int = -1;
var cfg_seen_path: ?[]u8 = null;

fn configPath() []const u8 {
    return if (duck_c_guc_str(Guc.config_file)) |p| std.mem.span(p) else "";
}

fn clearSettings() void {
    if (cfg_app) |*a| a.deinit();
    cfg_app = null;
    if (cfg_nodes_text) |t| gpa.free(t);
    cfg_nodes_text = null;
    if (cfg_conninfo) |t| gpa.free(t);
    cfg_conninfo = null;
}

/// Đọc lại YAML nếu đường dẫn hoặc thế hệ đổi. Đọc lỗi thì giữ cấu hình cũ (và báo một lần).
fn refreshSettings() void {
    const path = configPath();
    const gen = duck_c_guc_int(Guc.config_gen);
    const same_path = if (cfg_seen_path) |p| std.mem.eql(u8, p, path) else path.len == 0;
    if (gen == cfg_seen_gen and same_path) return;
    cfg_seen_gen = gen;
    if (cfg_seen_path) |p| gpa.free(p);
    cfg_seen_path = gpa.dupe(u8, path) catch null;
    if (path.len == 0) {
        clearSettings();
        return;
    }
    var d: appconfig.Diag = .{};
    var app = appconfig.loadFile(gpa, path, &d) catch |e| {
        logf(WARNING, "duck: cấu hình {s} lỗi ({s}): {s}; giữ cấu hình cũ", .{ path, @errorName(e), d.message() });
        return;
    };
    var skipped: u32 = 0;
    app.resolveSecrets(&d, true, &skipped) catch |e| {
        logf(WARNING, "duck: bí mật trong cấu hình {s} lỗi ({s}): {s}; giữ cấu hình cũ", .{ path, @errorName(e), d.message() });
        app.deinit();
        return;
    };
    const nt = app.nodesText(gpa) catch {
        app.deinit();
        return;
    };
    const ci = app.conninfo(gpa) catch {
        gpa.free(nt);
        app.deinit();
        return;
    };
    clearSettings();
    cfg_app = app;
    cfg_nodes_text = nt;
    cfg_conninfo = ci;
    logf(LOG, "duck: đã nạp cấu hình {s} (database {s}, {d} node)", .{ path, app.database, app.nodes.len });
}

fn enabled() bool {
    return duck_c_guc_int(Guc.enabled) != 0;
}

/// Văn bản danh sách node đang hiệu lực (YAML hoặc GUC). Hợp lệ đến lần refresh kế tiếp.
fn nodesTextNow() []const u8 {
    refreshSettings();
    if (configPath().len > 0) return cfg_nodes_text orelse "";
    return if (duck_c_guc_str(Guc.nodes)) |p| std.mem.span(p) else "";
}

fn extDirNow() ?[]const u8 {
    refreshSettings();
    if (configPath().len > 0) return if (cfg_app) |a| a.extension_dir else null;
    return if (duck_c_guc_str(Guc.ext_dir)) |p| (if (std.mem.span(p).len > 0) std.mem.span(p) else null) else null;
}

/// Ảnh chụp cấu hình dùng trong một vòng đời của worker; mọi chuỗi thuộc `arena`.
const LoopCfg = struct {
    arena: std.heap.ArenaAllocator,
    cfg: pipeline.Config,
    nodes: []config.Node,
    app: ?*appconfig.App, // bản sao YAML (null: chế độ GUC)
    gen: c_int,
    path: []const u8,
    nodes_text: []const u8,

    fn load() !*LoopCfg {
        refreshSettings();
        const self = try gpa.create(LoopCfg);
        errdefer gpa.destroy(self);
        self.arena = std.heap.ArenaAllocator.init(gpa);
        errdefer self.arena.deinit();
        const a = self.arena.allocator();
        self.gen = duck_c_guc_int(Guc.config_gen);
        self.path = try a.dupe(u8, configPath());
        self.app = null;
        if (self.path.len > 0) {
            // trỏ vào bản toàn cục (đã kiểm tra hợp lệ); chỉ dùng trước khi `stale()` báo đổi
            if (cfg_app == null) return error.NoConfig;
            const copy: *appconfig.App = &cfg_app.?;
            self.app = copy;
            self.nodes_text = try a.dupe(u8, try copy.nodesText(a));
            self.nodes = try config.parseNodes(a, self.nodes_text);
            self.cfg = .{
                .redis_host = try a.dupeSentinel(u8, copy.redis_host, 0),
                .redis_port = copy.redis_port,
                .redis_db = copy.redis_db,
                .pg_conninfo = try copy.conninfo(a),
                .slot = try a.dupe(u8, gucStr(Guc.slot, "duck_slot")),
                .publication = try a.dupe(u8, gucStr(Guc.publication, "duck_pub")),
                .ext_dir = if (copy.extension_dir) |x| try a.dupe(u8, x) else null,
                .node_timeout_ms = @as(i64, copy.node_timeout_s) * 1000,
            };
        } else {
            self.nodes_text = try a.dupe(u8, if (duck_c_guc_str(Guc.nodes)) |p| std.mem.span(p) else "");
            self.nodes = try config.parseNodes(a, self.nodes_text);
            self.cfg = .{
                .redis_host = try a.dupeSentinel(u8, gucStr(Guc.redis_host, "127.0.0.1"), 0),
                .redis_port = @intCast(duck_c_guc_int(Guc.redis_port)),
                .redis_db = @intCast(duck_c_guc_int(Guc.redis_db)),
                .pg_conninfo = try a.dupeSentinel(u8, gucStr(Guc.conninfo, "dbname=postgres"), 0),
                .slot = try a.dupe(u8, gucStr(Guc.slot, "duck_slot")),
                .publication = try a.dupe(u8, gucStr(Guc.publication, "duck_pub")),
                .ext_dir = if (duck_c_guc_str(Guc.ext_dir)) |p| (if (std.mem.span(p).len > 0) try a.dupe(u8, std.mem.span(p)) else null) else null,
                .node_timeout_ms = @as(i64, duck_c_guc_int(Guc.node_timeout_s)) * 1000,
            };
        }
        return self;
    }

    fn deinit(self: *LoopCfg) void {
        self.arena.deinit();
        gpa.destroy(self);
    }

    /// Cấu hình đã đổi (hoặc worker bị tắt) kể từ lúc nạp: vòng lặp phải thoát để dựng lại.
    fn stale(self: *const LoopCfg) bool {
        refreshSettings();
        if (duck_c_guc_int(Guc.config_gen) != self.gen) return true;
        if (!std.mem.eql(u8, configPath(), self.path)) return true;
        if (self.path.len == 0) {
            const cur = if (duck_c_guc_str(Guc.nodes)) |p| std.mem.span(p) else "";
            return !std.mem.eql(u8, cur, self.nodes_text);
        }
        return false;
    }
};

// =================== SQL: LSN ===================
export fn duck_zig_parse_lsn(s: [*]const u8, len: usize, out: *u64) c_int {
    out.* = core.lsn.parse(s[0..len]) catch return 1;
    return 0;
}

// =================== relay (background worker) ===================
export fn duck_zig_relay_main() void {
    while (enabled()) {
        relayLoop() catch |e| logf(WARNING, "duck relay: {s}, thử lại sau", .{@errorName(e)});
        _ = duck_c_wait(-1, 2000);
    }
}

fn relayLoop() !void {
    const lc = try LoopCfg.load();
    defer lc.deinit();
    const cfg = lc.cfg;
    if (lc.app) |app| {
        // áp phạm vi replicate lên publication trước khi mở slot
        const r = scope.sync(gpa, app, cfg.publication) catch |e| {
            var d: [200]u8 = undefined;
            logf(WARNING, "duck relay: áp phạm vi replicate lỗi: {s} {s}", .{ @errorName(e), lastPgError(&d, cfg.pg_conninfo) });
            return e;
        };
        if (r.publication_changed) logf(LOG, "duck relay: đã cập nhật publication theo cấu hình", .{});
        if (r.nodes_marked) logf(LOG, "duck relay: phạm vi đổi, các node sẽ dựng lại từ snapshot", .{});
    }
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
        if (!enabled() or lc.stale()) return;
    }
}

/// Lý do kết nối Postgres thất bại (để log rõ hơn một mã lỗi).
fn lastPgError(buf: []u8, conninfo: [:0]const u8) []const u8 {
    const pg = scope.Pg.connect(conninfo) catch return "(không kết nối được Postgres)";
    defer pg.close();
    const m = pg.errorMessage();
    const n = @min(m.len, buf.len);
    @memcpy(buf[0..n], m[0..n]);
    return buf[0..n];
}

// =================== dispatcher (background worker) ===================
export fn duck_zig_dispatcher_main() void {
    while (enabled()) {
        dispatcherLoop() catch |e| logf(WARNING, "duck dispatcher: {s}, thử lại sau", .{@errorName(e)});
        _ = duck_c_wait(-1, 2000);
    }
}

var g_runners: ?[]pipeline.NodeRunner = null;

/// 1 nếu có node để định tuyến tới (cấu hình đã nạp và danh sách node không rỗng).
export fn duck_zig_routing_ready() c_int {
    if (!enabled()) return 0;
    if (configPath().len > 0) {
        refreshSettings();
        return if (cfg_app != null and cfg_app.?.nodes.len > 0) 1 else 0;
    }
    return if (nodesTextNow().len > 0) 1 else 0;
}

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
    const lc = try LoopCfg.load();
    defer lc.deinit();
    const cfg = lc.cfg;
    const nodes = lc.nodes;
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
        // tắt (duckctl stop) hoặc đổi cấu hình (SIGHUP): thoát để dựng lại
        if (!enabled() or lc.stale()) return;
    }
}

// =================== backend: truy vấn node, chờ LSN, định tuyến ===================
var pool: ?route.Pool = null;
var pool_text: ?[]u8 = null;
var pool_cfgs: ?[]config.Node = null;

fn getPool() !*route.Pool {
    const cur = nodesTextNow();
    if (pool != null and pool_text != null and std.mem.eql(u8, pool_text.?, cur)) return &pool.?;
    if (pool) |*p| p.deinit();
    pool = null;
    if (pool_cfgs) |c| gpa.free(c);
    if (pool_text) |t| gpa.free(t);
    pool_text = try gpa.dupe(u8, cur);
    pool_cfgs = try config.parseNodes(gpa, pool_text.?);
    pool = try route.Pool.init(gpa, pool_cfgs.?, extDirNow());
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
