//! The primary's replication requests on the SQL endpoint: read the duck log (L), make, read
//! and drop a snapshot of the DuckDB files (S, T, U), and report replication status (Z).
//! Replicas reach them through SQL functions in Postgres (ext/route.c), so they need no
//! connection of their own to this socket.
const std = @import("std");
const c = @import("c");
const os = @import("os.zig");
const dlog = @import("dlog.zig");
const epochs = @import("epochs.zig");
const wlog = @import("wlog.zig");
const replog = @import("replog.zig");
const dblock = @import("dblock.zig");
const partmanager = @import("partmanager.zig");
const partsink = @import("../sink/partsink.zig");

const gpa = std.heap.c_allocator;

pub const Send = *const fn (fd: c_int, kind: u8, payload: []const u8) bool;

pub const status_ok: u8 = 0;
/// The position asked for is no longer in the log (or belongs to another history).
pub const status_need_snapshot: u8 = 1;
/// A relay that has not received the reader's position yet (its history agrees with the reader):
/// the reader waits for it. Different from need_snapshot, which means the histories diverged.
pub const status_not_received: u8 = 2;

// ---------------------------------------------------------------- replica progress

pub const Replica = struct {
    name: [64]u8 = undefined,
    name_len: u8 = 0,
    /// Position up to which the replica has the log on disk.
    flushed: u64 = 0,
    /// Position up to which it has applied the log to DuckDB.
    applied: u64 = 0,
    seen_ms: u64 = 0,
    used: bool = false,

    pub fn nameSlice(self: *const Replica) []const u8 {
        return self.name[0..self.name_len];
    }
};

/// The replicas that read from this server. Sized by duck.max_replicas when the server starts.
pub var g_replicas: []Replica = &.{};
pub var g_rmu: c.pthread_mutex_t = undefined;
pub var g_rcv: c.pthread_cond_t = undefined;
var g_rinit = false;

pub fn init() void {
    if (g_rinit) return;
    g_replicas = gpa.alloc(Replica, replog.settings.max_replicas) catch @panic("duck: out of memory for the replica table");
    @memset(g_replicas, .{});
    _ = c.pthread_mutex_init(&g_rmu, null);
    _ = c.pthread_cond_init(&g_rcv, null);
    _ = c.pthread_mutex_init(&g_relay_mu, null);
    _ = c.pthread_mutex_init(&g_ap_mu, null);
    g_rinit = true;
}

fn noteAck(name: []const u8, flushed: u64, applied: u64) void {
    if (name.len == 0) return;
    _ = c.pthread_mutex_lock(&g_rmu);
    defer _ = c.pthread_mutex_unlock(&g_rmu);
    const now = msNow();
    var slot: ?*Replica = null;
    var oldest: ?*Replica = null;
    for (g_replicas) |*r| {
        if (r.used and std.mem.eql(u8, r.nameSlice(), name)) {
            slot = r;
            break;
        }
        if (!r.used and slot == null) slot = r;
        if (oldest == null or r.seen_ms < oldest.?.seen_ms) oldest = r;
    }
    const r = if (slot) |s| s else oldest.?;
    if (!r.used or !std.mem.eql(u8, r.nameSlice(), name)) {
        r.* = .{ .used = true };
        const n = @min(name.len, r.name.len);
        @memcpy(r.name[0..n], name[0..n]);
        r.name_len = @intCast(n);
    }
    if (flushed > r.flushed or r.seen_ms == 0) r.flushed = flushed;
    if (applied > r.applied or r.seen_ms == 0) r.applied = applied;
    r.seen_ms = now;
    _ = c.pthread_cond_broadcast(&g_rcv);
}

/// A replica counts for synchronous commit while it has asked for the log in the last 5 s
/// (a connected replica asks at least every 500 ms).
const live_ms: u64 = 5_000;
var g_sync_waits: u64 = 0;
var g_sync_timeouts: u64 = 0;
var g_last_timeout_log_ms: u64 = 0;

/// Waits until `want` live replicas (or all live ones, when fewer are connected) have the log
/// on disk up to `pos`, or `timeout_ms` passes. A primary without replicas does not wait.
pub fn waitReplicas(pos: u64, want: u32, timeout_ms: u32) void {
    if (!g_rinit) return;
    _ = c.pthread_mutex_lock(&g_rmu);
    defer _ = c.pthread_mutex_unlock(&g_rmu);
    const start = msNow();
    const deadline = start + timeout_ms;
    g_sync_waits += 1;
    while (true) {
        const now = msNow();
        var live: u32 = 0;
        var have: u32 = 0;
        for (g_replicas) |*r| {
            if (!r.used or now - r.seen_ms > live_ms) continue;
            live += 1;
            if (r.flushed >= pos) have += 1;
        }
        if (have >= @min(want, live)) return;
        if (now >= deadline) {
            g_sync_timeouts += 1;
            if (now - g_last_timeout_log_ms > 10_000) {
                g_last_timeout_log_ms = now;
                std.debug.print("duck: WARNING: a commit answered after duck.sync_timeout ({d} ms) without {d} replica(s) confirming it ({d} of {d} live replicas had it)\n", .{ timeout_ms, want, have, live });
            }
            return;
        }
        dlog.timedWait(&g_rcv, &g_rmu, @intCast(@min(deadline - now, 1000)));
    }
}

/// Replicas seen in the last 10 minutes hold the log they still need, as long as that keeps it
/// under `max_bytes`; a replica further behind copies a new snapshot when it comes back.
const retain_ms: u64 = 10 * 60 * 1000;

/// The readers that read from this server, as a JSON array (the entries of the primary's status).
pub fn childrenJson(a: std.mem.Allocator) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    try out.appendSlice(a, "[");
    _ = c.pthread_mutex_lock(&g_rmu);
    defer _ = c.pthread_mutex_unlock(&g_rmu);
    const now = msNow();
    var first = true;
    for (g_replicas) |*rp| {
        if (!rp.used) continue;
        try out.print(a, "{s}{{\"name\":\"", .{if (first) "" else ","});
        for (rp.nameSlice()) |ch| {
            if (ch == '"' or ch == '\\' or ch < 0x20) continue;
            try out.append(a, ch);
        }
        try out.print(a, "\",\"flushed\":{d},\"applied\":{d},\"seen_ms_ago\":{d},\"live\":{}}}", .{ rp.flushed, rp.applied, now -| rp.seen_ms, now -| rp.seen_ms <= live_ms });
        first = false;
    }
    try out.appendSlice(a, "]");
    return out.items;
}

/// The oldest position a recent replica still needs, or null.
pub fn retainFrom(end: u64, max_bytes: u64) ?u64 {
    if (!g_rinit) return null;
    _ = c.pthread_mutex_lock(&g_rmu);
    defer _ = c.pthread_mutex_unlock(&g_rmu);
    const now = msNow();
    var low: ?u64 = null;
    for (g_replicas) |*r| {
        if (!r.used or now - r.seen_ms > retain_ms) continue;
        if (end -| r.flushed > max_bytes) continue;
        if (low == null or r.flushed < low.?) low = r.flushed;
    }
    return low;
}

// ---------------------------------------------------------------- requests

const Reader = struct {
    b: []const u8,
    i: usize = 0,
    fn int(self: *Reader, comptime T: type) ?T {
        const n = @sizeOf(T);
        if (self.i + n > self.b.len) return null;
        const v = std.mem.readInt(T, self.b[self.i..][0..n], .little);
        self.i += n;
        return v;
    }
    fn str(self: *Reader) ?[]const u8 {
        const n = self.int(u16) orelse return null;
        if (self.i + n > self.b.len) return null;
        const s = self.b[self.i .. self.i + n];
        self.i += n;
        return s;
    }
};

/// Handles one replication request. Returns false when the connection should close.
/// What the replication requests read from: the log, its epoch history and the database path.
/// The primary supplies its wlog globals; a relay will supply its own.
pub const Source = struct {
    log: *dlog.Log,
    history: *dlog.History,
    db_path: []const u8,
    /// Guards `history` when it can change while requests run (a relay); null on the primary.
    mu: ?*c.pthread_mutex_t = null,
    relay: bool = false,
};

/// A replica that serves its own log to other replicas (relay). Set by the replicator while it
/// replays; the history is the replica's copy of the primary's epoch history.
pub var g_relay_log: ?*dlog.Log = null;
var g_relay_db_path: []const u8 = "";
pub var g_relay_history: dlog.History = .{};
var g_relay_mu: c.pthread_mutex_t = undefined;

pub fn setRelayLog(log: ?*dlog.Log, db_path: []const u8) void {
    _ = c.pthread_mutex_lock(&g_relay_mu);
    defer _ = c.pthread_mutex_unlock(&g_relay_mu);
    g_relay_log = log;
    g_relay_db_path = db_path;
}

/// The applier of a replica runs in its own thread. A relay copies a snapshot of its files only
/// while that thread is parked between two transactions, so the files are consistent with the
/// applied position it reports.
pub const Parked = struct { applied: u64 = 0, epoch: u64 = 0 };
var g_ap_mu: c.pthread_mutex_t = undefined;
var g_ap_running = false;
var g_ap_req = false;
var g_ap_parked = false;
var g_ap_at: Parked = .{};

pub fn setApplierRunning(on: bool) void {
    _ = c.pthread_mutex_lock(&g_ap_mu);
    defer _ = c.pthread_mutex_unlock(&g_ap_mu);
    g_ap_running = on;
    if (!on) g_ap_req = false;
}

pub fn pauseRequested() bool {
    _ = c.pthread_mutex_lock(&g_ap_mu);
    defer _ = c.pthread_mutex_unlock(&g_ap_mu);
    return g_ap_req;
}

/// Called by the applier thread when a pause is requested and no transaction is open.
/// Returns once the pause is released (or the worker stops).
pub fn parkApplier(at: Parked, stop: *const std.atomic.Value(bool)) void {
    _ = c.pthread_mutex_lock(&g_ap_mu);
    g_ap_at = at;
    g_ap_parked = true;
    while (g_ap_req and !stop.load(.acquire)) {
        _ = c.pthread_mutex_unlock(&g_ap_mu);
        os.sleepMs(10);
        _ = c.pthread_mutex_lock(&g_ap_mu);
    }
    g_ap_parked = false;
    _ = c.pthread_mutex_unlock(&g_ap_mu);
}

/// Asks the applier to park. Null when it does not park within `timeout_ms`, when it is not
/// running, or when another pause (another snapshot of this relay) is already in place. The
/// last case is the limit on concurrent snapshots from one relay: one at a time.
pub fn pauseApplier(timeout_ms: u32) ?Parked {
    _ = c.pthread_mutex_lock(&g_ap_mu);
    if (!g_ap_running or g_ap_req) {
        _ = c.pthread_mutex_unlock(&g_ap_mu);
        return null;
    }
    g_ap_req = true;
    _ = c.pthread_mutex_unlock(&g_ap_mu);
    var waited: u32 = 0;
    while (waited < timeout_ms) : (waited += 10) {
        os.sleepMs(10);
        _ = c.pthread_mutex_lock(&g_ap_mu);
        if (g_ap_parked) {
            const at = g_ap_at;
            _ = c.pthread_mutex_unlock(&g_ap_mu);
            return at;
        }
        _ = c.pthread_mutex_unlock(&g_ap_mu);
    }
    _ = c.pthread_mutex_lock(&g_ap_mu);
    g_ap_req = false;
    _ = c.pthread_mutex_unlock(&g_ap_mu);
    return null;
}

pub fn resumeApplier() void {
    _ = c.pthread_mutex_lock(&g_ap_mu);
    defer _ = c.pthread_mutex_unlock(&g_ap_mu);
    g_ap_req = false;
}

pub fn loadRelayHistory(h: dlog.History) void {
    _ = c.pthread_mutex_lock(&g_relay_mu);
    defer _ = c.pthread_mutex_unlock(&g_relay_mu);
    g_relay_history = h;
}

/// The relay's history list and its lock, for the code that records epochs (replica.zig).
pub fn relayHistoryList() *std.ArrayList([2]u64) {
    return &g_relay_history.items;
}

pub fn relayHistoryMutex() *anyopaque {
    return @ptrCast(&g_relay_mu);
}

/// The current epoch of a source's history, read under the relay's lock when there is one.
fn historyCurrent(src: Source) u64 {
    if (src.mu) |mu| _ = c.pthread_mutex_lock(mu);
    defer if (src.mu) |mu| {
        _ = c.pthread_mutex_unlock(mu);
    };
    return src.history.current();
}

pub fn source() ?Source {
    if (wlog.g_log) |log| return .{ .log = log, .history = &wlog.g_history, .db_path = wlog.g_db_path };
    _ = c.pthread_mutex_lock(&g_relay_mu);
    const log = g_relay_log;
    const db_path = g_relay_db_path;
    _ = c.pthread_mutex_unlock(&g_relay_mu);
    return .{ .log = log orelse return null, .history = &g_relay_history, .db_path = db_path, .mu = &g_relay_mu, .relay = true };
}

/// True when a replica that applied this source's log in `epoch` up to `from` can go on reading
/// from `from` (same rule as wlog.historyAllows, on this source's history).
fn historyAllows(h: *const dlog.History, epoch: u64, from: u64) bool {
    if (epoch > h.current()) return false;
    const fork = h.forkAfter(epoch) orelse return true;
    return from <= fork;
}

pub fn handle(fd: c_int, conn: c.duckdb_connection, kind: u8, payload: []const u8, a: std.mem.Allocator, send: Send) bool {
    const src = source() orelse return send(fd, 'E', "duck.log is off on this server, or it is a replica; replicas copy from the primary");
    const log = src.log;
    if (src.relay and kind != 'L' and kind != 'S' and kind != 'T' and kind != 'U') return send(fd, 'E', "this replica serves only the log and snapshots");
    return switch (kind) {
        'L' => logRead(fd, src, payload, a, send),
        'S' => if (src.relay) snapshotBeginRelay(fd, src, a, send) else snapshotBegin(fd, src, conn, a, send),
        'T' => snapshotRead(fd, src, payload, a, send),
        'U' => snapshotEnd(fd, src, payload, send),
        'Z' => status(fd, src, a, send),
        'G' => {
            var b: [8]u8 = undefined;
            std.mem.writeInt(u64, &b, wlog.lastCommit(), .little);
            return send(fd, 'B', &b);
        },
        'W' => {
            // On the primary a commit is visible once it answered; this only waits for the disk.
            if (payload.len < 12) return send(fd, 'E', "bad wait request");
            const seq = std.mem.readInt(u64, payload[0..8], .little);
            const ms = std.mem.readInt(u32, payload[8..12], .little);
            const have = if (seq == 0) 0 else log.waitFlushed(seq - 1, ms);
            return send(fd, 'B', &[_]u8{if (seq <= have) 1 else 0});
        },
        else => send(fd, 'E', "unknown replication request"),
    };
}

/// L: from u64, max u32, wait_ms u32, flushed u64, applied u64, epoch u64, name (u16 + bytes).
/// Answer B: status u8, primary flushed position u64, then whole records from `from`.
fn logRead(fd: c_int, src: Source, payload: []const u8, a: std.mem.Allocator, send: Send) bool {
    const log = src.log;
    var r: Reader = .{ .b = payload };
    const from = r.int(u64) orelse return send(fd, 'E', "bad log read request");
    const max = r.int(u32) orelse return send(fd, 'E', "bad log read request");
    const wait_ms = r.int(u32) orelse return send(fd, 'E', "bad log read request");
    const flushed = r.int(u64) orelse return send(fd, 'E', "bad log read request");
    const applied = r.int(u64) orelse return send(fd, 'E', "bad log read request");
    const epoch = r.int(u64) orelse return send(fd, 'E', "bad log read request");
    const name = r.str() orelse "";
    noteAck(name, flushed, applied);
    var out: std.ArrayList(u8) = .empty;
    out.appendNTimes(a, 0, 9) catch return false;
    const seen = blk: {
        if (src.mu) |mu| _ = c.pthread_mutex_lock(mu);
        defer if (src.mu) |mu| {
            _ = c.pthread_mutex_unlock(mu);
        };
        break :blk .{ .allowed = historyAllows(src.history, epoch, from), .current = src.history.current() };
    };
    if (!seen.allowed) {
        // A relay that does not know the reader's epoch yet may still get it: wait. Otherwise the
        // reader's records past the fork are not in this history: a new snapshot.
        if (src.relay and epoch > seen.current) return notReceived(fd, &out, log, send);
        return needSnapshot(fd, &out, log, send);
    }
    var have = log.flushedPos();
    if (from > have) {
        // A relay whose history includes the reader's epoch has not received this far yet. A
        // primary with more than the reader's position has taken another path: a new snapshot.
        if (src.relay) return notReceived(fd, &out, log, send);
        return needSnapshot(fd, &out, log, send);
    }
    if (from == have and wait_ms > 0) have = log.waitFlushed(from, @min(wait_ms, 30_000));
    log.read(from, @min(max, 64 * 1024 * 1024), &out, a) catch |e| switch (e) {
        error.Gone => return needSnapshot(fd, &out, log, send),
        else => return send(fd, 'E', "cannot read the duck log"),
    };
    out.items[0] = status_ok;
    std.mem.writeInt(u64, out.items[1..9], have, .little);
    return send(fd, 'B', out.items);
}

fn notReceived(fd: c_int, out: *std.ArrayList(u8), log: *dlog.Log, send: Send) bool {
    out.items.len = 9;
    out.items[0] = status_not_received;
    std.mem.writeInt(u64, out.items[1..9], log.flushedPos(), .little);
    return send(fd, 'B', out.items);
}

fn needSnapshot(fd: c_int, out: *std.ArrayList(u8), log: *dlog.Log, send: Send) bool {
    out.items.len = 9;
    out.items[0] = status_need_snapshot;
    std.mem.writeInt(u64, out.items[1..9], log.flushedPos(), .little);
    return send(fd, 'B', out.items);
}

fn snapRoot(a: std.mem.Allocator, db_path: []const u8) ![]u8 {
    return std.fmt.allocPrint(a, "{s}.snap", .{db_path});
}

/// Removes snapshot copies left by an earlier run.
pub fn cleanSnapshots() void {
    const root = snapRoot(gpa, wlog.g_db_path) catch return;
    defer gpa.free(root);
    removeTree(root);
}

pub fn removeTree(path: []const u8) void {
    var pb: [1100]u8 = undefined;
    const z = std.fmt.bufPrintSentinel(&pb, "{s}", .{path}, 0) catch return;
    const d = c.opendir(z.ptr) orelse {
        _ = c.unlink(z.ptr);
        return;
    };
    while (c.readdir(d)) |ent| {
        const name = std.mem.sliceTo(@as([*:0]const u8, @ptrCast(&ent.*.d_name)), 0);
        if (std.mem.eql(u8, name, ".") or std.mem.eql(u8, name, "..")) continue;
        var cb: [1100]u8 = undefined;
        const child = std.fmt.bufPrint(&cb, "{s}/{s}", .{ path, name }) catch continue;
        removeTree(child);
    }
    _ = c.closedir(d);
    _ = c.rmdir(z.ptr);
}

fn copyFile(src: []const u8, dst: []const u8) !u64 {
    var sb: [1100]u8 = undefined;
    var db: [1100]u8 = undefined;
    const s = try std.fmt.bufPrintSentinel(&sb, "{s}", .{src}, 0);
    const d = try std.fmt.bufPrintSentinel(&db, "{s}", .{dst}, 0);
    const in = c.open(s.ptr, c.O_RDONLY);
    if (in < 0) return error.NotFound;
    defer _ = c.close(in);
    const out = c.open(d.ptr, c.O_WRONLY | c.O_CREAT | c.O_TRUNC, @as(c_uint, 0o600));
    if (out < 0) return error.Create;
    defer _ = c.close(out);
    var buf: [1 << 16]u8 = undefined;
    var total: u64 = 0;
    while (true) {
        const n = c.read(in, &buf, buf.len);
        if (n < 0) return error.Read;
        if (n == 0) break;
        var off: usize = 0;
        while (off < n) {
            const w = c.write(out, buf[off..].ptr, @as(usize, @intCast(n)) - off);
            if (w <= 0) return error.Write;
            off += @intCast(w);
        }
        total += @intCast(n);
    }
    return total;
}

var g_snap_seq: u64 = 0;

/// S: copies the DuckDB files while no logged transaction is open and the replicator is
/// between groups, and answers with a manifest:
/// "id <id>\nlsn <position>\nepoch <epoch>\nhistory <e:pos,...>\n" then "<idx>\t<size>\t<relpath>\n".
fn snapshotBegin(fd: c_int, src: Source, conn: c.duckdb_connection, a: std.mem.Allocator, send: Send) bool {
    const log = src.log;
    const owner: u64 = std.math.maxInt(u64) - 1;
    const t0 = msNow();
    while (!wlog.lockWrites(owner, 1000)) {
        if (msNow() - t0 > 600_000) return send(fd, 'E', "snapshot: a write transaction kept the write lock for 10 minutes");
    }
    defer wlog.unlockWrites(owner);
    dblock.lock();
    defer dblock.unlock();
    log.sync() catch return send(fd, 'E', "snapshot: cannot fsync the duck log");
    const lsn = log.flushedPos();
    g_snap_seq += 1;
    const id = std.fmt.allocPrint(a, "{d}-{d}", .{ msNow(), g_snap_seq }) catch return false;
    const root = snapRoot(a, src.db_path) catch return false;
    const dir = std.fmt.allocPrint(a, "{s}/{s}", .{ root, id }) catch return false;
    if (!dlog.makeDirs(dir)) return send(fd, 'E', "snapshot: cannot create the snapshot directory");

    var files: std.ArrayList([]const u8) = .empty;
    const main = src.db_path;
    files.append(a, main) catch return false;
    files.append(a, std.fmt.allocPrint(a, "{s}.wal", .{main}) catch return false) catch return false;
    if (partmanager.g_ctx) |ctx| {
        for (ctx.parts) |pc| {
            const list = partsink.listPartFiles(conn, pc, ctx.db_dir, ctx.main_path, a) catch return send(fd, 'E', "snapshot: cannot list the partition files");
            for (list) |pf| {
                files.append(a, pf.path) catch return false;
                files.append(a, std.fmt.allocPrint(a, "{s}.wal", .{pf.path}) catch return false) catch return false;
            }
        }
    }
    const hist = src.history.text(a) catch return false;
    return sendSnapshot(fd, src, a, id, lsn, src.history.current(), hist, dir, files.items, t0, send);
}

/// S on a relay: parks the applier, then copies the replica's own files: the DuckDB file, its
/// WAL, and the partition files its last snapshot installed (listed in <db>.repl/files). The
/// manifest carries the applied position and the epoch of that position, and the history up to
/// that epoch, so a reader that copies it resumes from exactly this point.
fn snapshotBeginRelay(fd: c_int, src: Source, a: std.mem.Allocator, send: Send) bool {
    const t0 = msNow();
    const at = pauseApplier(30_000) orelse return send(fd, 'E', "snapshot: this relay is busy applying or copying a snapshot; retry later");
    defer resumeApplier();
    dblock.lock();
    defer dblock.unlock();
    g_snap_seq += 1;
    const id = std.fmt.allocPrint(a, "{d}-{d}", .{ msNow(), g_snap_seq }) catch return false;
    const root = snapRoot(a, src.db_path) catch return false;
    const dir = std.fmt.allocPrint(a, "{s}/{s}", .{ root, id }) catch return false;
    if (!dlog.makeDirs(dir)) return send(fd, 'E', "snapshot: cannot create the snapshot directory");

    var files: std.ArrayList([]const u8) = .empty;
    files.append(a, src.db_path) catch return false;
    files.append(a, std.fmt.allocPrint(a, "{s}.wal", .{src.db_path}) catch return false) catch return false;
    const list_path = std.fmt.allocPrint(a, "{s}.repl/files", .{src.db_path}) catch return false;
    if (dlog.readFileSmall(list_path, a)) |list| {
        var it = std.mem.splitScalar(u8, list, '\n');
        while (it.next()) |line| {
            if (line.len == 0) continue;
            files.append(a, line) catch return false;
            files.append(a, std.fmt.allocPrint(a, "{s}.wal", .{line}) catch return false) catch return false;
        }
    }
    const entries = epochs.copy(&src.history.items, a, @ptrCast(src.mu.?)) catch return false;
    var hist: std.ArrayList(u8) = .empty;
    for (entries) |it| {
        if (it[0] > at.epoch) continue;
        hist.print(a, "{d} {d}\n", .{ it[0], it[1] }) catch return false;
    }
    return sendSnapshot(fd, src, a, id, at.applied, at.epoch, hist.items, dir, files.items, t0, send);
}

/// Copies each file into the snapshot directory and answers with the manifest.
fn sendSnapshot(fd: c_int, src: Source, a: std.mem.Allocator, id: []const u8, lsn: u64, epoch: u64, hist: []const u8, dir: []const u8, files: []const []const u8, t0: u64, send: Send) bool {
    const main = src.db_path;
    const db_dir = std.fs.path.dirname(main) orelse ".";
    const main_rel = std.fs.path.basename(main);
    var man: std.ArrayList(u8) = .empty;
    man.print(a, "id {s}\nlsn {d}\nepoch {d}\nhistory {s}\n", .{ id, lsn, epoch, hist }) catch return false;
    for (files, 0..) |path, idx| {
        const dst = std.fmt.allocPrint(a, "{s}/{d}", .{ dir, idx }) catch return false;
        const size = copyFile(path, dst) catch |e| switch (e) {
            error.NotFound => continue,
            else => return send(fd, 'E', "snapshot: cannot copy a DuckDB file"),
        };
        const rel = if (std.mem.startsWith(u8, path, db_dir) and path.len > db_dir.len + 1) path[db_dir.len + 1 ..] else std.fs.path.basename(path);
        // The main file is named by the replica's own duck.database_file.
        const shown = if (std.mem.eql(u8, rel, main_rel)) "@main" else if (std.mem.eql(u8, path, files[1])) "@main.wal" else rel;
        man.print(a, "{d}\t{d}\t{s}\n", .{ idx, size, shown }) catch return false;
    }
    std.debug.print("duck: snapshot {s} taken at log position {d} in {d} ms\n", .{ id, lsn, msNow() - t0 });
    return send(fd, 'B', man.items);
}

fn validId(id: []const u8) bool {
    if (id.len == 0 or id.len > 64) return false;
    for (id) |ch| if (!std.ascii.isDigit(ch) and ch != '-') return false;
    return true;
}

/// T: id (u16 + bytes), idx u32, offset u64, length u32. Answer B: the bytes.
fn snapshotRead(fd: c_int, src: Source, payload: []const u8, a: std.mem.Allocator, send: Send) bool {
    var r: Reader = .{ .b = payload };
    const id = r.str() orelse return send(fd, 'E', "bad snapshot read request");
    const idx = r.int(u32) orelse return send(fd, 'E', "bad snapshot read request");
    const off = r.int(u64) orelse return send(fd, 'E', "bad snapshot read request");
    const len = @min(r.int(u32) orelse return send(fd, 'E', "bad snapshot read request"), 32 * 1024 * 1024);
    if (!validId(id)) return send(fd, 'E', "bad snapshot id");
    const root = snapRoot(a, src.db_path) catch return false;
    const p = std.fmt.allocPrintSentinel(a, "{s}/{s}/{d}", .{ root, id, idx }, 0) catch return false;
    const f = c.open(p.ptr, c.O_RDONLY);
    if (f < 0) return send(fd, 'E', "no such snapshot file");
    defer _ = c.close(f);
    const buf = a.alloc(u8, len) catch return false;
    var got: usize = 0;
    while (got < len) {
        const n = c.pread(f, buf[got..].ptr, len - got, @intCast(off + got));
        if (n < 0) return send(fd, 'E', "cannot read the snapshot file");
        if (n == 0) break;
        got += @intCast(n);
    }
    return send(fd, 'B', buf[0..got]);
}

fn snapshotEnd(fd: c_int, src: Source, payload: []const u8, send: Send) bool {
    var r: Reader = .{ .b = payload };
    const id = r.str() orelse return send(fd, 'E', "bad snapshot end request");
    if (!validId(id)) return send(fd, 'E', "bad snapshot id");
    var pb: [1100]u8 = undefined;
    const p = std.fmt.bufPrint(&pb, "{s}.snap/{s}", .{ src.db_path, id }) catch return false;
    removeTree(p);
    return send(fd, 'C', "SNAPSHOT END");
}

/// Z: JSON with the primary's position and each replica's progress.
fn status(fd: c_int, src: Source, a: std.mem.Allocator, send: Send) bool {
    const log = src.log;
    var out: std.ArrayList(u8) = .empty;
    const end = log.flushedPos();
    const cur = historyCurrent(src);
    _ = c.pthread_mutex_lock(&g_rmu);
    out.print(a, "{{\"role\":\"primary\",\"epoch\":{d},\"flushed\":{d},\"last_commit\":{d},\"log_start\":{d},\"log_bytes\":{d},\"sync_replicas\":{d},\"sync_waits\":{d},\"sync_timeouts\":{d},\"max_replicas\":{d},\"replicas\":[", .{ cur, end, wlog.lastCommit(), log.firstPos(), log.sizeBytes(), replog.settings.sync_replicas, g_sync_waits, g_sync_timeouts, replog.settings.max_replicas }) catch {
        _ = c.pthread_mutex_unlock(&g_rmu);
        return false;
    };
    const now = msNow();
    var first = true;
    for (g_replicas) |*rp| {
        if (!rp.used) continue;
        out.print(a, "{s}{{\"name\":\"", .{if (first) "" else ","}) catch break;
        for (rp.nameSlice()) |ch| {
            if (ch == '"' or ch == '\\' or ch < 0x20) continue;
            out.append(a, ch) catch break;
        }
        out.print(a, "\",\"flushed\":{d},\"applied\":{d},\"flush_lag_bytes\":{d},\"apply_lag_bytes\":{d},\"seen_ms_ago\":{d},\"live\":{}}}", .{ rp.flushed, rp.applied, end -| rp.flushed, end -| rp.applied, now - rp.seen_ms, now - rp.seen_ms <= live_ms }) catch break;
        first = false;
    }
    _ = c.pthread_mutex_unlock(&g_rmu);
    out.appendSlice(a, "]}") catch return false;
    return send(fd, 'B', out.items);
}

fn msNow() u64 {
    return @intCast(os.monotonicMs());
}
