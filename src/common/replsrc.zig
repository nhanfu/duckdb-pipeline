//! The primary's replication requests on the SQL endpoint: read the duck log (L), make, read
//! and drop a snapshot of the DuckDB files (S, T, U), and report replication status (Z).
//! Replicas reach them through SQL functions in Postgres (ext/route.c), so they need no
//! connection of their own to this socket.
const std = @import("std");
const c = @import("c");
const os = @import("os.zig");
const dlog = @import("dlog.zig");
const wlog = @import("wlog.zig");
const dblock = @import("dblock.zig");
const partmanager = @import("partmanager.zig");
const partsink = @import("../sink/partsink.zig");

const gpa = std.heap.c_allocator;

pub const Send = *const fn (fd: c_int, kind: u8, payload: []const u8) bool;

pub const status_ok: u8 = 0;
/// The position asked for is no longer in the log (or belongs to another history).
pub const status_need_snapshot: u8 = 1;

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
    /// It was told to copy a new snapshot: it holds no part of this log.
    lost: bool = false,

    pub fn nameSlice(self: *const Replica) []const u8 {
        return self.name[0..self.name_len];
    }
};

pub const max_replicas = 32;
pub var g_replicas: [max_replicas]Replica = @splat(.{});
pub var g_rmu: c.pthread_mutex_t = undefined;
pub var g_rcv: c.pthread_cond_t = undefined;
var g_rinit = false;

pub fn init() void {
    if (g_rinit) return;
    _ = c.pthread_mutex_init(&g_rmu, null);
    _ = c.pthread_mutex_init(&g_smu, null);
    _ = c.pthread_cond_init(&g_rcv, null);
    g_rinit = true;
}

fn noteAck(name: []const u8, flushed: u64, applied: u64, lost: bool) void {
    if (name.len == 0) return;
    _ = c.pthread_mutex_lock(&g_rmu);
    defer _ = c.pthread_mutex_unlock(&g_rmu);
    const now = msNow();
    var slot: ?*Replica = null;
    var oldest: ?*Replica = null;
    for (&g_replicas) |*r| {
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
    // A replica's position can go back (it copied a new snapshot, or it followed another
    // primary): take what it says now, so it never counts for commits it does not have.
    r.flushed = flushed;
    r.applied = applied;
    r.lost = lost;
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
/// With replog.settings.sync_strict it waits like Postgres: for `want` replicas, connected or
/// not, re-reading `want` (replog.syncWant) so lowering duckpg.sync_replicas frees it; it
/// returns false only when the server stops first (the commit is then not confirmed).
/// How a wait for synchronous replicas ended.
pub const WaitEnd = enum { done, stopping, canceled };

/// Waits until `want` replicas have the log up to `pos` on disk (or duck.sync_timeout). With
/// `cancel_fd` (a backend's session, else -1), a cancel frame ('c') from it, or the session
/// closing, ends the wait: the backend's user canceled the commit's wait or it is going away.
pub fn waitReplicas(pos: u64, want_start: u32, timeout_ms: u32, cancel_fd: c_int) WaitEnd {
    const replog = @import("replog.zig");
    const strict = replog.settings.sync_strict;
    if (!g_rinit) {
        if (!strict) return .done;
        init();
    }
    _ = c.pthread_mutex_lock(&g_rmu);
    defer _ = c.pthread_mutex_unlock(&g_rmu);
    const start = msNow();
    const deadline: u64 = if (timeout_ms == 0) std.math.maxInt(u64) else start + timeout_ms;
    var want = want_start;
    g_sync_waits += 1;
    while (true) {
        const now = msNow();
        if (strict) want = replog.syncWant();
        var live: u32 = 0;
        var have: u32 = 0;
        for (&g_replicas) |*r| {
            if (!r.used) continue;
            const is_live = now - r.seen_ms <= live_ms;
            if (is_live) live += 1;
            if (r.flushed >= pos and (strict or is_live)) have += 1;
        }
        if (have >= if (strict) want else @min(want, live)) return .done;
        if (now >= deadline) {
            g_sync_timeouts += 1;
            if (now - g_last_timeout_log_ms > 10_000) {
                g_last_timeout_log_ms = now;
                std.debug.print("duck: WARNING: a commit answered after duck.sync_timeout ({d} ms) without {d} replica(s) confirming it ({d} of {d} live replicas had it)\n", .{ timeout_ms, want, have, live });
            }
            return .done;
        }
        if (replog.stopping()) return .stopping;
        if (cancel_fd >= 0 and canceled(cancel_fd)) return .canceled;
        dlog.timedWait(&g_rcv, &g_rmu, @intCast(@min(deadline - now, @as(u64, if (cancel_fd >= 0) 100 else 1000))));
    }
}

/// Wakes every wait for replicas, so that one whose worker is stopping answers now.
pub fn wakeWaits() void {
    if (!g_rinit) return;
    _ = c.pthread_mutex_lock(&g_rmu);
    defer _ = c.pthread_mutex_unlock(&g_rmu);
    _ = c.pthread_cond_broadcast(&g_rcv);
}

/// Whether the backend on `fd` sent a cancel frame or closed its end. It sends nothing else
/// while it waits for the answer to its commit.
fn canceled(fd: c_int) bool {
    if (comptime @import("builtin").os.tag == .windows) return false;
    var p = [1]c.struct_pollfd{.{ .fd = fd, .events = c.POLLIN, .revents = 0 }};
    if (c.poll(&p, 1, 0) <= 0) return false;
    var hdr: [5]u8 = undefined;
    var off: usize = 0;
    while (off < hdr.len) {
        const n = c.read(fd, &hdr[off], hdr.len - off);
        if (n <= 0) return true;
        off += @intCast(n);
    }
    // A cancel ('c', no payload); anything else would be a backend out of step: stop too.
    return true;
}

/// Replicas seen in the last 10 minutes hold the log they still need, as long as that keeps it
/// under `max_bytes`; a replica further behind copies a new snapshot when it comes back.
const retain_ms: u64 = 10 * 60 * 1000;

/// The oldest position a recent replica still needs, or null.
pub fn retainFrom(end: u64, max_bytes: u64) ?u64 {
    if (!g_rinit) return null;
    _ = c.pthread_mutex_lock(&g_rmu);
    defer _ = c.pthread_mutex_unlock(&g_rmu);
    const now = msNow();
    var low: ?u64 = null;
    for (&g_replicas) |*r| {
        if (!r.used or r.lost or now - r.seen_ms > retain_ms) continue;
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
pub fn handle(fd: c_int, conn: c.duckdb_connection, kind: u8, payload: []const u8, a: std.mem.Allocator, send: Send) bool {
    const log = wlog.g_log orelse return send(fd, 'E', "duck.log is off on this server, or it is a replica; replicas copy from the primary");
    return switch (kind) {
        'L' => logRead(fd, log, payload, a, send),
        'S' => snapshotBegin(fd, log, conn, a, send),
        'T' => snapshotRead(fd, payload, a, send),
        'U' => snapshotEnd(fd, payload, send),
        'Z' => status(fd, log, a, send),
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
fn logRead(fd: c_int, log: *dlog.Log, payload: []const u8, a: std.mem.Allocator, send: Send) bool {
    var r: Reader = .{ .b = payload };
    const from = r.int(u64) orelse return send(fd, 'E', "bad log read request");
    const max = r.int(u32) orelse return send(fd, 'E', "bad log read request");
    const wait_ms = r.int(u32) orelse return send(fd, 'E', "bad log read request");
    const flushed = r.int(u64) orelse return send(fd, 'E', "bad log read request");
    const applied = r.int(u64) orelse return send(fd, 'E', "bad log read request");
    const epoch = r.int(u64) orelse return send(fd, 'E', "bad log read request");
    const name = r.str() orelse "";
    var out: std.ArrayList(u8) = .empty;
    out.appendNTimes(a, 0, 9) catch return false;
    var have = log.flushedPos();
    // A replica on another path (it followed an older primary, or has records this primary
    // never wrote) confirms nothing of this log until it copied a new snapshot.
    if (!wlog.historyAllows(epoch, from) or from > have) {
        noteAck(name, 0, 0, true);
        return needSnapshot(fd, &out, log, send);
    }
    noteAck(name, @min(flushed, have), @min(applied, have), false);
    if (from == have and wait_ms > 0) have = log.waitFlushed(from, @min(wait_ms, 30_000));
    log.read(from, @min(max, 64 * 1024 * 1024), &out, a) catch |e| switch (e) {
        error.Gone => return needSnapshot(fd, &out, log, send),
        else => return send(fd, 'E', "cannot read the duck log"),
    };
    out.items[0] = status_ok;
    std.mem.writeInt(u64, out.items[1..9], have, .little);
    return send(fd, 'B', out.items);
}

fn needSnapshot(fd: c_int, out: *std.ArrayList(u8), log: *dlog.Log, send: Send) bool {
    out.items.len = 9;
    out.items[0] = status_need_snapshot;
    std.mem.writeInt(u64, out.items[1..9], log.flushedPos(), .little);
    return send(fd, 'B', out.items);
}

fn snapRoot(a: std.mem.Allocator) ![]u8 {
    return std.fmt.allocPrint(a, "{s}.snap", .{wlog.g_db_path});
}

/// Removes snapshot copies left by an earlier run.
pub fn cleanSnapshots() void {
    const root = snapRoot(gpa) catch return;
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

/// Snapshot copies being read, so that the copies of replicas that never finished (they failed,
/// stopped, or gave up waiting for snapshot_begin) are removed instead of filling the disk.
const Snap = struct { id: [64]u8 = undefined, id_len: u8 = 0, last_ms: u64 = 0, used: bool = false };
var g_snaps: [16]Snap = @splat(.{});
var g_smu: c.pthread_mutex_t = undefined;
/// A copy nobody read for this long is removed.
const snap_idle_ms: u64 = 10 * 60 * 1000;
/// How long snapshot_begin waits for the write lock: less than a caller waits for an answer
/// (duck_rpc gives up after 300 s), so no copy is made for a caller that is gone.
const snap_lock_wait_ms: u64 = 240_000;

fn snapRemove(id: []const u8) void {
    var pb: [1100]u8 = undefined;
    const p = std.fmt.bufPrint(&pb, "{s}.snap/{s}", .{ wlog.g_db_path, id }) catch return;
    removeTree(p);
}

/// Removes the copies nobody read for snap_idle_ms, and the oldest when all slots are taken.
fn snapSweep(now: u64) void {
    _ = c.pthread_mutex_lock(&g_smu);
    defer _ = c.pthread_mutex_unlock(&g_smu);
    var free_slot = false;
    var oldest: ?*Snap = null;
    for (&g_snaps) |*sn| {
        if (!sn.used) {
            free_slot = true;
            continue;
        }
        if (now - sn.last_ms > snap_idle_ms) {
            std.debug.print("duck: removing snapshot {s}: no replica read it for {d} s\n", .{ sn.id[0..sn.id_len], (now - sn.last_ms) / 1000 });
            snapRemove(sn.id[0..sn.id_len]);
            sn.used = false;
            free_slot = true;
            continue;
        }
        if (oldest == null or sn.last_ms < oldest.?.last_ms) oldest = sn;
    }
    if (!free_slot) if (oldest) |sn| {
        std.debug.print("duck: removing snapshot {s}: too many snapshots at once\n", .{sn.id[0..sn.id_len]});
        snapRemove(sn.id[0..sn.id_len]);
        sn.used = false;
    };
}

fn snapTrack(id: []const u8, now: u64, add: bool) void {
    _ = c.pthread_mutex_lock(&g_smu);
    defer _ = c.pthread_mutex_unlock(&g_smu);
    for (&g_snaps) |*sn| if (sn.used and std.mem.eql(u8, sn.id[0..sn.id_len], id)) {
        sn.last_ms = now;
        return;
    };
    if (!add) return;
    for (&g_snaps) |*sn| if (!sn.used) {
        const n = @min(id.len, sn.id.len);
        @memcpy(sn.id[0..n], id[0..n]);
        sn.id_len = @intCast(n);
        sn.last_ms = now;
        sn.used = true;
        return;
    };
}

fn snapUntrack(id: []const u8) void {
    _ = c.pthread_mutex_lock(&g_smu);
    defer _ = c.pthread_mutex_unlock(&g_smu);
    for (&g_snaps) |*sn| if (sn.used and std.mem.eql(u8, sn.id[0..sn.id_len], id)) {
        sn.used = false;
    };
}

/// S: copies the DuckDB files while no logged transaction is open and the replicator is
/// between groups, and answers with a manifest:
/// "id <id>\nlsn <position>\nepoch <epoch>\nhistory <e:pos,...>\n" then "<idx>\t<size>\t<relpath>\n".
fn snapshotBegin(fd: c_int, log: *dlog.Log, conn: c.duckdb_connection, a: std.mem.Allocator, send: Send) bool {
    const owner: u64 = std.math.maxInt(u64) - 1;
    const t0 = msNow();
    snapSweep(t0);
    while (!wlog.lockWrites(owner, 1000)) {
        if (msNow() - t0 > snap_lock_wait_ms) return send(fd, 'E', "snapshot: a write transaction kept the write lock for 4 minutes");
    }
    defer wlog.unlockWrites(owner);
    dblock.lock();
    defer dblock.unlock();
    log.sync() catch return send(fd, 'E', "snapshot: cannot fsync the duck log");
    const lsn = log.flushedPos();
    g_snap_seq += 1;
    const id = std.fmt.allocPrint(a, "{d}-{d}", .{ msNow(), g_snap_seq }) catch return false;
    const root = snapRoot(a) catch return false;
    const dir = std.fmt.allocPrint(a, "{s}/{s}", .{ root, id }) catch return false;
    if (!dlog.makeDirs(dir)) return send(fd, 'E', "snapshot: cannot create the snapshot directory");
    snapTrack(id, t0, true);
    // Until the manifest is sent, a failure removes the copy here.
    var sent = false;
    defer if (!sent) {
        snapUntrack(id);
        removeTree(dir);
    };

    var files: std.ArrayList([]const u8) = .empty;
    const main = wlog.g_db_path;
    files.append(a, main) catch return false;
    files.append(a, std.fmt.allocPrint(a, "{s}.wal", .{main}) catch return false) catch return false;
    const db_dir = std.fs.path.dirname(main) orelse ".";
    if (partmanager.g_ctx) |ctx| {
        for (ctx.parts) |pc| {
            const list = partsink.listPartFiles(conn, pc, ctx.db_dir, ctx.main_path, a) catch return send(fd, 'E', "snapshot: cannot list the partition files");
            for (list) |pf| {
                files.append(a, pf.path) catch return false;
                files.append(a, std.fmt.allocPrint(a, "{s}.wal", .{pf.path}) catch return false) catch return false;
            }
        }
    }
    var man: std.ArrayList(u8) = .empty;
    const hist = wlog.historyText(a) catch return false;
    man.print(a, "id {s}\nlsn {d}\nepoch {d}\nhistory {s}\n", .{ id, lsn, wlog.currentEpoch(), hist }) catch return false;
    for (files.items, 0..) |src, idx| {
        const dst = std.fmt.allocPrint(a, "{s}/{d}", .{ dir, idx }) catch return false;
        const size = copyFile(src, dst) catch |e| switch (e) {
            error.NotFound => continue,
            else => return send(fd, 'E', "snapshot: cannot copy a DuckDB file"),
        };
        const rel = if (std.mem.startsWith(u8, src, db_dir) and src.len > db_dir.len + 1) src[db_dir.len + 1 ..] else std.fs.path.basename(src);
        const main_rel = std.fs.path.basename(main);
        // The main file is named by the replica's own duck.database_file.
        const shown = if (std.mem.eql(u8, rel, main_rel)) "@main" else if (std.mem.eql(u8, src, files.items[1])) "@main.wal" else rel;
        man.print(a, "{d}\t{d}\t{s}\n", .{ idx, size, shown }) catch return false;
    }
    std.debug.print("duck: snapshot {s} taken at log position {d} in {d} ms\n", .{ id, lsn, msNow() - t0 });
    snapTrack(id, msNow(), true);
    sent = send(fd, 'B', man.items);
    return sent;
}

fn validId(id: []const u8) bool {
    if (id.len == 0 or id.len > 64) return false;
    for (id) |ch| if (!std.ascii.isDigit(ch) and ch != '-') return false;
    return true;
}

/// T: id (u16 + bytes), idx u32, offset u64, length u32. Answer B: the bytes.
fn snapshotRead(fd: c_int, payload: []const u8, a: std.mem.Allocator, send: Send) bool {
    var r: Reader = .{ .b = payload };
    const id = r.str() orelse return send(fd, 'E', "bad snapshot read request");
    const idx = r.int(u32) orelse return send(fd, 'E', "bad snapshot read request");
    const off = r.int(u64) orelse return send(fd, 'E', "bad snapshot read request");
    const len = @min(r.int(u32) orelse return send(fd, 'E', "bad snapshot read request"), 32 * 1024 * 1024);
    if (!validId(id)) return send(fd, 'E', "bad snapshot id");
    snapTrack(id, msNow(), false);
    const root = snapRoot(a) catch return false;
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

fn snapshotEnd(fd: c_int, payload: []const u8, send: Send) bool {
    var r: Reader = .{ .b = payload };
    const id = r.str() orelse return send(fd, 'E', "bad snapshot end request");
    if (!validId(id)) return send(fd, 'E', "bad snapshot id");
    snapUntrack(id);
    snapRemove(id);
    return send(fd, 'C', "SNAPSHOT END");
}

/// Z: JSON with the primary's position and each replica's progress.
fn status(fd: c_int, log: *dlog.Log, a: std.mem.Allocator, send: Send) bool {
    var out: std.ArrayList(u8) = .empty;
    const end = log.flushedPos();
    _ = c.pthread_mutex_lock(&g_rmu);
    out.print(a, "{{\"role\":\"primary\",\"epoch\":{d},\"flushed\":{d},\"last_commit\":{d},\"log_start\":{d},\"log_bytes\":{d},\"sync_replicas\":{d},\"sync_waits\":{d},\"sync_timeouts\":{d},\"replicas\":[", .{ wlog.currentEpoch(), end, wlog.lastCommit(), log.firstPos(), log.sizeBytes(), @import("replog.zig").syncWant(), g_sync_waits, g_sync_timeouts }) catch {
        _ = c.pthread_mutex_unlock(&g_rmu);
        return false;
    };
    const now = msNow();
    var first = true;
    for (&g_replicas) |*rp| {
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
