//! The primary's side of the duck log: the open log, the per-database write lock that keeps
//! logged transactions in one order, and the flusher thread.
const std = @import("std");
const c = @import("c");
const os = @import("os.zig");
const dlog = @import("dlog.zig");
const replog = @import("replog.zig");
const replica = @import("replica.zig");

const gpa = std.heap.c_allocator;

pub var g_log: ?*dlog.Log = null;
/// Log directory and other files kept beside the DuckDB file.
pub var g_db_path: []const u8 = "";
/// Log position just after the newest commit record (what duck.last_commit_seq() returns).
pub var g_last_commit: u64 = 0;
/// Epoch history of this primary (empty until the first promotion).
pub var g_history: dlog.History = .{};

var g_wmu: c.pthread_mutex_t = undefined;
var g_wcv: c.pthread_cond_t = undefined;
var g_wowner: u64 = 0;
var g_next_session: u64 = 0;
var g_inited = false;

pub fn logDir(a: std.mem.Allocator, db_path: []const u8) ![]u8 {
    return std.fmt.allocPrint(a, "{s}.dlog", .{db_path});
}

fn initLocks() void {
    if (g_inited) return;
    _ = c.pthread_mutex_init(&g_wmu, null);
    _ = c.pthread_cond_init(&g_wcv, null);
    g_inited = true;
}

/// Opens the log of a primary: cuts a torn tail, closes what a crash left open, takes a new
/// generation and writes a restart record. Returns false (and logs why) when it cannot.
pub fn openPrimary(db_path: []const u8, key_hex: []const u8) bool {
    initLocks();
    g_db_path = db_path;
    const key = dlog.deriveKey(key_hex) orelse return refuse("the encryption key is not 64 hex characters");
    if (std.c.getenv("DUCK_TEST_LOG_SEGMENT")) |v| {
        // Test hook: small segments, and a log kept at two of them, so that tests can make the
        // log drop old segments quickly.
        replog.settings.seg_size = std.fmt.parseInt(u64, std.mem.span(v), 10) catch replog.settings.seg_size;
        replog.settings.keep_bytes = 2 * replog.settings.seg_size;
    }
    const dir = logDir(gpa, db_path) catch return refuse("out of memory");
    const log = dlog.Log.open(dir, key, replog.settings.seg_size, replog.settings.keep_bytes, 0) catch |e| {
        std.debug.print("duck: cannot open the duck log {s}: {s}\n", .{ dir, @errorName(e) });
        return false;
    };
    const hist_path = std.fmt.allocPrint(gpa, "{s}/history", .{dir}) catch return refuse("out of memory");
    g_history = dlog.History.load(hist_path);
    // A replica that was promoted starts a new epoch where its log ends. Every record after
    // that point is the new primary's, so the old primary's records past it (which this
    // server never received) are cut off from the history.
    const promo = replica.promotionInfo(db_path);
    var new_epoch: u64 = 0;
    if (promo) |pr| {
        new_epoch = @max(pr.history.current(), pr.st.epoch, g_history.current()) + 1;
        var h = pr.history;
        if (g_history.current() > h.current()) h = g_history;
        h.items.append(gpa, .{ new_epoch, log.end }) catch return refuse("out of memory");
        if (!h.save(hist_path)) return refuse("cannot write the epoch history");
        g_history = h;
    }
    const gen_path = std.fmt.allocPrint(gpa, "{s}/gen", .{dir}) catch return refuse("out of memory");
    var gen: u32 = log.tail.last_gen;
    if (dlog.readFileSmall(gen_path, gpa)) |t| {
        gen = @max(gen, std.fmt.parseInt(u32, std.mem.trim(u8, t, " \n"), 10) catch 0);
    }
    gen += 1;
    // Records are encrypted with (generation, position) as the nonce. The old primary may have
    // written past this log's end with its own generations, so a new epoch takes a generation
    // range of its own.
    if (promo != null) {
        if (new_epoch >= 4096) return refuse("too many promotions for the generation counter");
        gen = @max(gen, @as(u32, @intCast(new_epoch)) << 20);
    }
    var gb: [16]u8 = undefined;
    if (!dlog.writeFileAtomic(gen_path, std.fmt.bufPrint(&gb, "{d}\n", .{gen}) catch unreachable)) return refuse("cannot write the log generation file");
    log.gen = gen;
    if (log.tail.truncated > 0) std.debug.print("duck: cut {d} bytes of an unfinished record from the end of the duck log\n", .{log.tail.truncated});
    if (promo != null) {
        // The epoch record also ends any transaction the old primary left open here: replicas
        // roll it back (the promoted replica never applied it).
        var pl: [16]u8 = undefined;
        std.mem.writeInt(u64, pl[0..8], new_epoch, .little);
        std.mem.writeInt(u64, pl[8..16], log.end, .little);
        _ = log.append(.epoch, 0, 0, 0, &pl) catch return refuse("cannot write to the duck log");
        std.debug.print("duck: promoted: epoch {d} starts at log position {d}\n", .{ new_epoch, g_history.items.items[g_history.items.items.len - 1][1] });
    } else if (log.tail.seq_open) {
        // A sequence moved after the last commit, and the crash lost that move on this server
        // (DuckDB had it in memory only) but not on replicas that replayed it: they must copy a
        // new snapshot, or later nextval() calls would give them other values.
        std.debug.print("duck: a sequence moved after the last commit before the crash; replicas will copy a new snapshot\n", .{});
        _ = log.append(.in_doubt, 0, 0, 0, "") catch return refuse("cannot write to the duck log");
    } else if (log.tail.last_kind) |k| if (k == .frame) {
        // A crash left a transaction open. If its commit was under way the primary cannot know
        // whether DuckDB kept it, so replicas must copy a new snapshot.
        const intent = log.tail.last_flags & dlog.flag_intent != 0;
        _ = log.append(if (intent) .in_doubt else .abort, 0, 0, 0, "") catch return refuse("cannot write to the duck log");
    };
    _ = log.append(.restart, 0, 0, 0, "") catch return refuse("cannot write to the duck log");
    @atomicStore(u64, &g_last_commit, log.end, .release);
    log.sync() catch return refuse("cannot fsync the duck log");
    if (promo != null) replica.finishPromotion(db_path);
    g_log = log;
    var tid: c.pthread_t = undefined;
    if (c.pthread_create(&tid, null, flusher, null) != 0) return refuse("cannot start the log flusher thread");
    _ = c.pthread_detach(tid);
    std.debug.print("duck: duck log open at {s}, position {d}, generation {d}\n", .{ dir, log.end, gen });
    return true;
}

fn refuse(msg: []const u8) bool {
    std.debug.print("duck: duck log: {s}\n", .{msg});
    return false;
}

fn flusher(arg: ?*anyopaque) callconv(.c) ?*anyopaque {
    _ = arg;
    var n: u32 = 0;
    while (true) {
        os.sleepMs(10);
        const log = g_log orelse continue;
        log.sync() catch std.debug.print("duck: duck log fsync failed\n", .{});
        n += 1;
        if (n % 1000 == 0) log.trim(@import("replsrc.zig").retainFrom(log.end, 4 * replog.settings.keep_bytes));
    }
    return null;
}

pub fn newSession() u64 {
    return @atomicRmw(u64, &g_next_session, .Add, 1, .monotonic) + 1;
}

/// Takes the write lock for `owner`. False when it is not free within the timeout.
pub fn lockWrites(owner: u64, timeout_ms: u32) bool {
    _ = c.pthread_mutex_lock(&g_wmu);
    defer _ = c.pthread_mutex_unlock(&g_wmu);
    const deadline = os.monotonicMs() + timeout_ms;
    while (g_wowner != 0 and g_wowner != owner) {
        const now = os.monotonicMs();
        if (now >= deadline) return false;
        dlog.timedWait(&g_wcv, &g_wmu, @intCast(@min(deadline - now, 1000)));
    }
    g_wowner = owner;
    return true;
}

pub fn unlockWrites(owner: u64) void {
    _ = c.pthread_mutex_lock(&g_wmu);
    defer _ = c.pthread_mutex_unlock(&g_wmu);
    if (g_wowner == owner) {
        g_wowner = 0;
        _ = c.pthread_cond_broadcast(&g_wcv);
    }
}

pub fn holdsWrites(owner: u64) bool {
    _ = c.pthread_mutex_lock(&g_wmu);
    defer _ = c.pthread_mutex_unlock(&g_wmu);
    return g_wowner == owner;
}

/// Payload of a logged frame: the request's terminal tag (so a replica can check that it got
/// the same result) and then the request payload as the client sent it.
pub fn framePayload(a: std.mem.Allocator, tag: []const u8, req: []const u8) ![]u8 {
    const t = tag[0..@min(tag.len, 0xffff)];
    const out = try a.alloc(u8, 2 + t.len + req.len);
    std.mem.writeInt(u16, out[0..2], @intCast(t.len), .little);
    @memcpy(out[2 .. 2 + t.len], t);
    @memcpy(out[2 + t.len ..], req);
    return out;
}

pub fn splitFramePayload(p: []const u8) ?struct { tag: []const u8, req: []const u8 } {
    if (p.len < 2) return null;
    const n = std.mem.readInt(u16, p[0..2], .little);
    if (p.len < 2 + n) return null;
    return .{ .tag = p[2 .. 2 + n], .req = p[2 + n ..] };
}

pub fn noteCommit(end: u64) void {
    var cur = @atomicLoad(u64, &g_last_commit, .acquire);
    while (end > cur) {
        cur = @cmpxchgWeak(u64, &g_last_commit, cur, end, .acq_rel, .acquire) orelse return;
    }
}

pub fn lastCommit() u64 {
    return @atomicLoad(u64, &g_last_commit, .acquire);
}

pub fn currentEpoch() u64 {
    return g_history.current();
}

pub fn historyText(a: std.mem.Allocator) ![]u8 {
    return g_history.text(a);
}

/// True when a replica that applied this primary's log in `epoch` up to `from` can go on
/// reading from `from`: it is on the current epoch, or it stopped at or before the point where
/// a later epoch forked off.
pub fn historyAllows(epoch: u64, from: u64) bool {
    if (epoch > g_history.current()) return false;
    const fork = g_history.forkAfter(epoch) orelse return true;
    return from <= fork;
}
