const std = @import("std");
const core = @import("root.zig");
const config = core.config;
const pipeline = core.pipeline;
const relay = core.relay;
const route = core.route;
const node_mod = core.node;
const appconfig = core.appconfig;
const scope = core.scope;

const gpa = std.heap.c_allocator;

extern fn duck_c_log(level: c_int, msg: [*:0]const u8) void;
extern fn duck_c_wait(sock: c_int, timeout_ms: c_long) c_int;
extern fn duck_c_guc_str(id: c_int) ?[*:0]const u8;
extern fn duck_c_guc_int(id: c_int) c_int;
extern fn duck_c_sleep_ms(ms: c_long) void;
extern fn duck_c_interrupted() c_int;

const Guc = struct {
    const queue_path = 0;
    const conninfo = 1;
    const slot = 2;
    const nodes = 3;
    const publication = 4;
    const config_file = 5;
    const node_timeout_s = 0;
    const wait_ms = 1;
    const config_gen = 2;
    const enabled = 3;
    const tunnel = 4;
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

fn nodesTextNow() []const u8 {
    refreshSettings();
    if (configPath().len > 0) return cfg_nodes_text orelse "";
    return if (duck_c_guc_str(Guc.nodes)) |p| std.mem.span(p) else "";
}

const LoopCfg = struct {
    arena: std.heap.ArenaAllocator,
    cfg: pipeline.Config,
    nodes: []config.Node,
    app: ?*appconfig.App,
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
            if (cfg_app == null) return error.NoConfig;
            const copy: *appconfig.App = &cfg_app.?;
            self.app = copy;
            self.nodes_text = try a.dupe(u8, try copy.nodesText(a));
            self.nodes = try config.parseNodes(a, self.nodes_text);
            for (self.nodes) |*nd| for (copy.nodes) |an| if (std.mem.eql(u8, an.name, nd.name)) {
                nd.appender = an.appender;
            };
            self.cfg = .{
                .pg_conninfo = try copy.conninfo(a),
                .slot = try a.dupe(u8, gucStr(Guc.slot, "duck_slot")),
                .publication = try a.dupe(u8, gucStr(Guc.publication, "duck_pub")),
                .queue_path = if (self.nodes.len > 1) try a.dupeSentinel(u8, copy.queue_path orelse return error.QueuePathRequired, 0) else null,
                .node_timeout_ms = @as(i64, copy.node_timeout_s) * 1000,
            };
        } else {
            self.nodes_text = try a.dupe(u8, if (duck_c_guc_str(Guc.nodes)) |p| std.mem.span(p) else "");
            self.nodes = try config.parseNodes(a, self.nodes_text);
            const qp = gucStr(Guc.queue_path, "");
            if (self.nodes.len > 1 and qp.len == 0) return error.QueuePathRequired;
            self.cfg = .{
                .pg_conninfo = try a.dupeSentinel(u8, gucStr(Guc.conninfo, "dbname=postgres"), 0),
                .slot = try a.dupe(u8, gucStr(Guc.slot, "duck_slot")),
                .publication = try a.dupe(u8, gucStr(Guc.publication, "duck_pub")),
                .queue_path = if (self.nodes.len > 1) try a.dupeSentinel(u8, qp, 0) else null,
                .node_timeout_ms = @as(i64, duck_c_guc_int(Guc.node_timeout_s)) * 1000,
            };
        }
        return self;
    }

    fn deinit(self: *LoopCfg) void {
        self.arena.deinit();
        gpa.destroy(self);
    }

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

export fn duck_zig_parse_lsn(s: [*]const u8, len: usize, out: *u64) c_int {
    out.* = core.lsn.parse(s[0..len]) catch return 1;
    return 0;
}

export fn duck_zig_relay_main() void {
    while (enabled()) {
        relayLoop() catch |e| logf(WARNING, "duck relay: {s}, thử lại sau", .{@errorName(e)});
        _ = duck_c_wait(-1, 2000);
    }
}

var g_runners: ?[]pipeline.NodeRunner = null;

fn relayLoop() !void {
    const lc = try LoopCfg.load();
    defer lc.deinit();
    const cfg = lc.cfg;
    if (lc.app) |app| {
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

    const runners = try gpa.alloc(pipeline.NodeRunner, lc.nodes.len);
    defer gpa.free(runners);
    for (lc.nodes, 0..) |n, i| runners[i] = pipeline.NodeRunner.init(gpa, cfg, n);
    g_runners = runners;
    defer {
        g_runners = null;
        for (runners) |*r| r.deinit();
    }
    logf(LOG, "duck relay: đang đọc slot {s}, {d} node, hàng đợi {s}", .{ cfg.slot, lc.nodes.len, cfg.queue_path orelse "trong RAM" });

    while (true) {
        const now = relay.nowMs();
        var any = drv.pump(now, 1000) catch |e| {
            logf(WARNING, "duck relay: {s} (bus: {s}; pg: {s})", .{ @errorName(e), drv.bus.errorMessage(), drv.sess.errorMessage() });
            return e;
        };
        for (runners) |*r| {
            const before = r.failures;
            if (r.tick(&drv.bus, now)) any = true;
            if (r.failures != before) {
                logf(WARNING, "duck dispatcher: node {s}: {s}", .{ r.spec.name, r.lastError() });
                if (r.bus_down) return error.BusDown;
            }
        }
        _ = duck_c_wait(if (any) -1 else drv.socket(), if (any) 0 else 50);
        if (!enabled() or lc.stale()) return;
    }
}

fn lastPgError(buf: []u8, conninfo: [:0]const u8) []const u8 {
    const pg = scope.Pg.connect(conninfo) catch return "(không kết nối được Postgres)";
    defer pg.close();
    const m = pg.errorMessage();
    const n = @min(m.len, buf.len);
    @memcpy(buf[0..n], m[0..n]);
    return buf[0..n];
}

export fn duck_zig_routing_ready() c_int {
    if (!enabled()) return 0;
    if (configPath().len > 0) {
        refreshSettings();
        return if (cfg_app != null and cfg_app.?.nodes.len > 0) 1 else 0;
    }
    return if (nodesTextNow().len > 0) 1 else 0;
}

export fn duck_zig_shutdown() void {
    if (g_runners) |rs| {
        for (rs) |*r| r.deinit();
        g_runners = null;
    }
    if (pool) |*p| p.deinit();
    pool = null;
}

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
    pool = try route.Pool.init(gpa, pool_cfgs.?);
    return &pool.?;
}

fn setErr(buf: [*]u8, len: usize, msg: []const u8) void {
    if (len == 0) return;
    const n = @min(msg.len, len - 1);
    @memcpy(buf[0..n], msg[0..n]);
    buf[n] = 0;
}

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

export fn duck_zig_tunnel_enabled() c_int {
    refreshSettings();
    if (configPath().len > 0) return if (cfg_app) |a| (if (a.tunnel) 1 else 0) else 0;
    return if (duck_c_guc_int(Guc.tunnel) != 0) 1 else 0;
}

const StreamHandle = struct {
    st: node_mod.Stream,
};

export fn duck_zig_stream_open(sql: [*:0]const u8, oids: [*]const u32, typmods: [*]const i32, ncols: usize, min_lsn: u64, out: *?*StreamHandle, err: [*]u8, errlen: usize) c_int {
    const text = std.mem.span(sql);
    if (!route.singleStatement(text) or !route.startsWithSelect(text) or route.looksVolatile(text)) return 1;
    const p = getPool() catch return 1;
    const pick = p.next() catch return 1;
    if (!pick.nd.remote) return 1;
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
    const st = node_mod.openStream(pick.nd, text, oids[0..ncols], typmods[0..ncols]) catch {
        const msg = pick.nd.lastError();
        if (route.classify(msg) == .hard_error) {
            setErr(err, errlen, msg);
            return 2;
        }
        return 1;
    };
    const h = gpa.create(StreamHandle) catch {
        var s = st;
        s.deinit();
        return 1;
    };
    h.* = .{ .st = st };
    out.* = h;
    return 0;
}

export fn duck_zig_stream_next(h: *StreamHandle, buf: *[*]const u8, len: *usize, err: [*]u8, errlen: usize) c_int {
    const got = h.st.next() catch {
        const msg = h.st.errorText();
        setErr(err, errlen, msg);
        return if (route.classify(msg) == .hard_error) 2 else 3;
    };
    if (got) |b| {
        buf.* = b.ptr;
        len.* = b.len;
        return 1;
    }
    return 0;
}

export fn duck_zig_stream_rows(h: *StreamHandle) u64 {
    return h.st.rows;
}

export fn duck_zig_stream_free(h: *StreamHandle) void {
    h.st.deinit();
    gpa.destroy(h);
}

