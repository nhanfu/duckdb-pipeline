//! The replica's side of the duck log. A hot standby copies a snapshot of the primary's DuckDB
//! files, then keeps a copy of the primary's log on its own disk and replays it through
//! replay sessions of the SQL endpoint, so its DuckDB file follows the primary's.
//!
//! Everything goes through SQL functions on the primary (duck.snapshot_begin/read/end and
//! duck.log_read), reached with libpq and duck.primary_conninfo.
//!
//! Files beside the DuckDB file:
//!   <db>.dlog/    the local copy of the log (same positions as the primary's)
//!   <db>.repl/state     32 bytes: magic, applied position, applying position, epoch
//!   <db>.repl/history   the primary's epoch history
//!   <db>.repl/files     the partition files the last snapshot installed
const std = @import("std");
const build_options = @import("build_options");
const c = @import("c");
const os = @import("os.zig");
const dlog = @import("dlog.zig");
const replog = @import("replog.zig");
const wlog = @import("wlog.zig");
const replsrc = @import("replsrc.zig");
const epochs = @import("epochs.zig");
const sqlendpoint = @import("sqlendpoint.zig");

const gpa = std.heap.c_allocator;

const state_magic = "DRS1";
/// Bytes asked for per log read, and per snapshot read.
const read_chunk: u32 = 8 * 1024 * 1024;
const snap_chunk: u32 = 8 * 1024 * 1024;

pub const Exit = enum { stopped, promoted, resnapshot };

// ---------------------------------------------------------------- status

const Status = struct {
    connected: bool = false,
    epoch: u64 = 0,
    received: u64 = 0,
    applied: u64 = 0,
    primary_flushed: u64 = 0,
    last_apply_ms: u64 = 0,
    snapshot_ms: u64 = 0,
    snapshot_bytes: u64 = 0,
};

var g_st: Status = .{};
var g_stmu: c.pthread_mutex_t = undefined;
/// Signalled each time the applied position moves (duck.wait_seq waits on it).
var g_stcv: c.pthread_cond_t = undefined;
var g_stinit = false;

fn stInit() void {
    if (g_stinit) return;
    _ = c.pthread_mutex_init(&g_stmu, null);
    _ = c.pthread_cond_init(&g_stcv, null);
    g_stinit = true;
}

fn setApplied(pos: u64) void {
    _ = c.pthread_mutex_lock(&g_stmu);
    g_st.applied = pos;
    g_st.last_apply_ms = msNow();
    _ = c.pthread_cond_broadcast(&g_stcv);
    _ = c.pthread_mutex_unlock(&g_stmu);
}

/// The log this replica keeps: what it has applied, and what its own readers still need.
fn trimPos(end: u64) u64 {
    const applied = appliedPos();
    const keep = replsrc.retainFrom(end, 4 * replog.settings.keep_bytes) orelse return applied;
    return @min(applied, keep);
}

fn appliedPos() u64 {
    _ = c.pthread_mutex_lock(&g_stmu);
    defer _ = c.pthread_mutex_unlock(&g_stmu);
    return g_st.applied;
}

/// Waits until this replica has applied the log up to `seq` (a position from
/// duck.last_commit_seq() on the primary), or `timeout_ms` passes. True when it has.
pub fn waitApplied(seq: u64, timeout_ms: u32) bool {
    stInit();
    _ = c.pthread_mutex_lock(&g_stmu);
    defer _ = c.pthread_mutex_unlock(&g_stmu);
    const deadline = msNow() + timeout_ms;
    while (g_st.applied < seq) {
        const now = msNow();
        if (now >= deadline) return false;
        dlog.timedWait(&g_stcv, &g_stmu, @intCast(@min(deadline - now, 1000)));
    }
    return true;
}

fn setStatus(comptime f: []const u8, v: anytype) void {
    _ = c.pthread_mutex_lock(&g_stmu);
    @field(g_st, f) = v;
    _ = c.pthread_mutex_unlock(&g_stmu);
}

/// The replica's status as JSON (the Z request on a replica's endpoint).
pub fn statusJson(a: std.mem.Allocator) ![]u8 {
    stInit();
    _ = c.pthread_mutex_lock(&g_stmu);
    const s = g_st;
    _ = c.pthread_mutex_unlock(&g_stmu);
    const now = msNow();
    const children = replsrc.childrenJson(a) catch "[]";
    return std.fmt.allocPrint(a, "{{\"role\":\"replica\",\"connected\":{},\"epoch\":{d},\"received\":{d},\"applied\":{d},\"primary_flushed\":{d},\"apply_lag_bytes\":{d},\"ms_since_apply\":{d},\"snapshot_ms\":{d},\"snapshot_bytes\":{d},\"upstream_index\":{d},\"upstreams\":{d},\"children\":{s}}}", .{
        s.connected,                  s.epoch,
        s.received,                   s.applied,
        s.primary_flushed,            s.primary_flushed -| s.applied,
        if (s.last_apply_ms == 0) 0 else now - s.last_apply_ms, s.snapshot_ms,
        s.snapshot_bytes,            g_up_idx.load(.acquire),             g_upstreams.len,
        children,
    });
}

// ---------------------------------------------------------------- state file

pub const State = struct { applied: u64 = 0, applying: u64 = 0, epoch: u64 = 0 };

fn replDir(a: std.mem.Allocator, db_path: []const u8) ![]u8 {
    return std.fmt.allocPrint(a, "{s}.repl", .{db_path});
}

fn statePath(a: std.mem.Allocator, db_path: []const u8) ![:0]u8 {
    return std.fmt.allocPrintSentinel(a, "{s}.repl/state", .{db_path}, 0);
}

fn loadState(db_path: []const u8) ?State {
    const p = statePath(gpa, db_path) catch return null;
    defer gpa.free(p);
    const data = dlog.readFileSmall(p, gpa) orelse return null;
    defer gpa.free(data);
    if (data.len != 32 or !std.mem.eql(u8, data[0..4], state_magic)) return null;
    return .{
        .applied = std.mem.readInt(u64, data[8..16], .little),
        .applying = std.mem.readInt(u64, data[16..24], .little),
        .epoch = std.mem.readInt(u64, data[24..32], .little),
    };
}

/// The state file is written in place (32 bytes, one sector) and fdatasynced, so that each
/// replayed commit costs two small syncs and no renames.
const StateFile = struct {
    fd: c_int,
    st: State,

    fn open(db_path: []const u8, st: State) !StateFile {
        const p = try statePath(gpa, db_path);
        defer gpa.free(p);
        const fd = c.open(p.ptr, c.O_RDWR | c.O_CREAT, @as(c_uint, 0o600));
        if (fd < 0) return error.StateOpen;
        var f: StateFile = .{ .fd = fd, .st = st };
        try f.write();
        return f;
    }

    fn write(self: *StateFile) !void {
        var b: [32]u8 = undefined;
        @memcpy(b[0..4], state_magic);
        @memset(b[4..8], 0);
        std.mem.writeInt(u64, b[8..16], self.st.applied, .little);
        std.mem.writeInt(u64, b[16..24], self.st.applying, .little);
        std.mem.writeInt(u64, b[24..32], self.st.epoch, .little);
        if (c.pwrite(self.fd, &b, b.len, 0) != b.len) return error.StateWrite;
        if (c.fdatasync(self.fd) != 0) return error.StateWrite;
    }

    fn close(self: *StateFile) void {
        _ = c.close(self.fd);
    }
};

/// What a replica that is being promoted leaves for the new primary: its applied state and
/// the epoch history it followed. Null when this database was not a replica.
pub const Promotion = struct { st: State, history: dlog.History };

pub fn promotionInfo(db_path: []const u8) ?Promotion {
    const st = loadState(db_path) orelse return null;
    const hp = std.fmt.allocPrint(gpa, "{s}.repl/history", .{db_path}) catch return null;
    defer gpa.free(hp);
    return .{ .st = st, .history = dlog.History.load(hp) };
}

/// Drops the replica's own files once the database runs as a primary (the partition files it
/// installed stay: they are the primary's now).
pub fn finishPromotion(db_path: []const u8) void {
    const rdir = replDir(gpa, db_path) catch return;
    defer gpa.free(rdir);
    replsrc.removeTree(rdir);
}

/// The history file of a relay, saved from the in-memory history on each change.
const HistoryFile = struct {
    path: []const u8,

    fn save(ctx: *anyopaque, text: []const u8) bool {
        const f: *const HistoryFile = @ptrCast(@alignCast(ctx));
        return dlog.writeFileAtomic(f.path, text);
    }
};

/// Adds an epoch the replica crossed to its copy of the primary's history. The list and its file
/// change together under the relay's lock (see epochs.zig).
fn noteEpoch(db_path: []const u8, epoch: u64, fork: u64) !void {
    const hp = try std.fmt.allocPrint(gpa, "{s}.repl/history", .{db_path});
    defer gpa.free(hp);
    var file = HistoryFile{ .path = hp };
    try epochs.note(replsrc.relayHistoryList(), gpa, gpa, .{ .ctx = &file, .save = HistoryFile.save }, replsrc.relayHistoryMutex(), epoch, fork);
}

/// Adds the epochs of records that are now on disk to the history. A relay serves its readers
/// from this history, so it must know an epoch as soon as its record is durable, not when the
/// applier gets to it.
fn noteReceivedEpochs(db_path: []const u8, recs: []const u8, start_pos: u64, key: dlog.Key, plain: *std.ArrayList(u8)) !void {
    var off: usize = 0;
    var pos = start_pos;
    while (off < recs.len) {
        const rec = dlog.decodeRecord(recs[off..], pos, key, plain, gpa) orelse return;
        if (rec.h.kind == .epoch) if (decodeEpoch(rec.payload)) |e| try noteEpoch(db_path, e[0], e[1]);
        off += @intCast(rec.h.size());
        pos += rec.h.size();
    }
}

pub fn decodeEpoch(payload: []const u8) ?[2]u64 {
    if (payload.len < 16) return null;
    return .{ std.mem.readInt(u64, payload[0..8], .little), std.mem.readInt(u64, payload[8..16], .little) };
}

/// Removes the state so that the next start copies a new snapshot.
pub fn forgetState(db_path: []const u8) void {
    const p = statePath(gpa, db_path) catch return;
    defer gpa.free(p);
    _ = c.unlink(p.ptr);
}

// ---------------------------------------------------------------- talking to the primary

var g_primary_info: [:0]const u8 = "";
/// The upstreams this replica reads its log from, in order (duck.upstream, or the single
/// duck.log_source_conninfo). The first that answers is used; when one fails, the next one.
/// Empty: the log comes from the primary.
var g_upstreams: []const [:0]const u8 = &.{};
var g_up_idx = std.atomic.Value(usize).init(0);
var g_log_from_relay = false;

/// duck.primary_conninfo, with the database of this worker's own connection when it names none
/// (one setting serves every database on the server).
pub fn setPrimaryInfo(local_conninfo: []const u8) void {
    g_primary_info = withLocalDb(replog.settings.primary_conninfo, local_conninfo);
    var list: std.ArrayList([:0]const u8) = .empty;
    var it = std.mem.splitScalar(u8, replog.settings.log_source_conninfo, ';');
    while (it.next()) |part| {
        const t = std.mem.trim(u8, part, " \t\r\n");
        if (t.len == 0) continue;
        list.append(gpa, withLocalDb(t, local_conninfo)) catch break;
    }
    g_upstreams = list.items;
    g_log_from_relay = g_upstreams.len > 0;
}

fn upstreamInfo() [:0]const u8 {
    if (g_upstreams.len == 0) return g_primary_info;
    return g_upstreams[g_up_idx.load(.acquire)];
}

/// Moves on to the next upstream after a failure; with one upstream it stays put.
fn nextUpstream() void {
    if (g_upstreams.len < 2) return;
    const i = (g_up_idx.load(.acquire) + 1) % g_upstreams.len;
    g_up_idx.store(i, .release);
    std.debug.print("duck: replica reads its log from upstream {d} of {d}\n", .{ i + 1, g_upstreams.len });
}

/// base plus this worker's database name when base names none, and the application name.
fn withLocalDb(base: []const u8, local_conninfo: []const u8) [:0]const u8 {
    var dbname: []const u8 = "";
    const lz = gpa.dupeSentinel(u8, local_conninfo, 0) catch return "";
    defer gpa.free(lz);
    if (c.PQconninfoParse(lz.ptr, null)) |opts| {
        defer c.PQconninfoFree(opts);
        var i: usize = 0;
        while (opts[i].keyword != null) : (i += 1) {
            if (std.mem.eql(u8, std.mem.span(opts[i].keyword), "dbname") and opts[i].val != null) dbname = gpa.dupe(u8, std.mem.span(opts[i].val)) catch "";
        }
    }
    const has_db = std.mem.indexOf(u8, base, "dbname") != null;
    return if (has_db or dbname.len == 0)
        std.fmt.allocPrintSentinel(gpa, "{s} application_name=duck_replica", .{base}, 0) catch ""
    else
        std.fmt.allocPrintSentinel(gpa, "{s} dbname='{s}' application_name=duck_replica", .{ base, dbname }, 0) catch "";
}

/// Connects to the first upstream that answers, starting with the current one.
fn connectLog() ?*c.PGconn {
    const tries = @max(g_upstreams.len, 1);
    for (0..tries) |_| {
        const conn = c.PQconnectdb(upstreamInfo().ptr) orelse {
            nextUpstream();
            continue;
        };
        if (c.PQstatus(conn) == c.CONNECTION_OK) return conn;
        std.debug.print("duck: replica cannot connect to its log source: {s}", .{std.mem.span(c.PQerrorMessage(conn))});
        c.PQfinish(conn);
        nextUpstream();
    }
    return null;
}

/// The SQL of the functions a replica calls on the primary. duck_compat has them in another
/// schema, taking the name of the database first (`db`).
pub const Rpc = struct {
    snapshot_begin: [:0]const u8 = "SELECT duck.snapshot_begin()",
    snapshot_read: [:0]const u8 = "SELECT duck.snapshot_read($1, $2::int, $3::bigint, $4::int)",
    snapshot_end: [:0]const u8 = "SELECT duck.snapshot_end($1)::text",
    log_read: [:0]const u8 = "SELECT duck.log_read($1::bigint, $2::int, $3::int, $4::bigint, $5::bigint, $6::bigint, $7)",
    db: ?[:0]const u8 = null,
};

pub var g_rpc: Rpc = .{};

/// callBytes for one of the functions of g_rpc: the database name goes first when it has one.
fn callRpc(conn: *c.PGconn, sql: [:0]const u8, params: []const [:0]const u8, out: *std.ArrayList(u8), a: std.mem.Allocator) bool {
    const db = g_rpc.db orelse return callBytes(conn, sql, params, out, a);
    var all: [8][:0]const u8 = undefined;
    all[0] = db;
    for (params, 0..) |p, i| all[i + 1] = p;
    return callBytes(conn, sql, all[0 .. params.len + 1], out, a);
}

fn connectPrimary() ?*c.PGconn {
    const info = g_primary_info;
    const conn = c.PQconnectdb(info.ptr) orelse return null;
    if (c.PQstatus(conn) != c.CONNECTION_OK) {
        std.debug.print("duck: replica cannot connect to the primary: {s}", .{std.mem.span(c.PQerrorMessage(conn))});
        c.PQfinish(conn);
        return null;
    }
    return conn;
}

/// Runs a query with text parameters and a binary result of one value, put in `out` (owned by
/// the allocator `a`). False (and logs) on error.
fn callBytes(conn: *c.PGconn, sql: [:0]const u8, params: []const [:0]const u8, out: *std.ArrayList(u8), a: std.mem.Allocator) bool {
    var ptrs: [8][*c]const u8 = undefined;
    for (params, 0..) |p, i| ptrs[i] = p.ptr;
    const res = c.PQexecParams(conn, sql.ptr, @intCast(params.len), null, &ptrs, null, null, 1) orelse return false;
    defer c.PQclear(res);
    if (c.PQresultStatus(res) != c.PGRES_TUPLES_OK or c.PQntuples(res) != 1) {
        std.debug.print("duck: replica: {s} failed: {s}", .{ sql, std.mem.span(c.PQresultErrorMessage(res)) });
        return false;
    }
    const n: usize = @intCast(c.PQgetlength(res, 0, 0));
    const p: [*]const u8 = @ptrCast(c.PQgetvalue(res, 0, 0));
    out.clearRetainingCapacity();
    out.appendSlice(a, p[0..n]) catch return false;
    return true;
}

fn num(a: std.mem.Allocator, v: anytype) [:0]const u8 {
    return std.fmt.allocPrintSentinel(a, "{d}", .{v}, 0) catch "0";
}

// ---------------------------------------------------------------- snapshot

const Entry = struct { idx: u32, size: u64, rel: []const u8 };

const Manifest = struct {
    id: []const u8 = "",
    lsn: u64 = 0,
    epoch: u64 = 0,
    history: []const u8 = "",
    entries: std.ArrayList(Entry) = .empty,

    fn parse(src: []const u8, a: std.mem.Allocator) !Manifest {
        var m: Manifest = .{};
        var hist: std.ArrayList(u8) = .empty;
        var it = std.mem.splitScalar(u8, src, '\n');
        var in_hist = false;
        while (it.next()) |ln| {
            if (ln.len == 0) continue;
            if (std.mem.indexOfScalar(u8, ln, '\t')) |_| {
                in_hist = false;
                var f = std.mem.splitScalar(u8, ln, '\t');
                const idx = try std.fmt.parseInt(u32, f.next() orelse return error.BadManifest, 10);
                const size = try std.fmt.parseInt(u64, f.next() orelse return error.BadManifest, 10);
                const rel = f.next() orelse return error.BadManifest;
                try m.entries.append(a, .{ .idx = idx, .size = size, .rel = rel });
            } else if (std.mem.startsWith(u8, ln, "id ")) {
                m.id = ln[3..];
            } else if (std.mem.startsWith(u8, ln, "lsn ")) {
                m.lsn = try std.fmt.parseInt(u64, ln[4..], 10);
            } else if (std.mem.startsWith(u8, ln, "epoch ")) {
                m.epoch = try std.fmt.parseInt(u64, ln[6..], 10);
            } else if (std.mem.startsWith(u8, ln, "history ")) {
                in_hist = true;
                try hist.print(a, "{s}\n", .{ln[8..]});
            } else if (in_hist) {
                try hist.print(a, "{s}\n", .{ln});
            }
        }
        m.history = hist.items;
        if (m.id.len == 0) return error.BadManifest;
        return m;
    }
};

/// A file path from the primary, made safe: relative, inside the database directory.
fn targetPath(a: std.mem.Allocator, db_path: []const u8, rel: []const u8) ![]const u8 {
    if (std.mem.eql(u8, rel, "@main")) return db_path;
    if (std.mem.eql(u8, rel, "@main.wal")) return std.fmt.allocPrint(a, "{s}.wal", .{db_path});
    if (rel.len == 0 or rel[0] == '/' or rel[0] == '@') return error.BadPath;
    var it = std.mem.splitScalar(u8, rel, '/');
    while (it.next()) |part| if (part.len == 0 or std.mem.eql(u8, part, "..") or std.mem.eql(u8, part, ".")) return error.BadPath;
    const dir = std.fs.path.dirname(db_path) orelse ".";
    return std.fmt.allocPrint(a, "{s}/{s}", .{ dir, rel });
}

fn unlinkPath(path: []const u8) void {
    var pb: [1100]u8 = undefined;
    const z = std.fmt.bufPrintSentinel(&pb, "{s}", .{path}, 0) catch return;
    _ = c.unlink(z.ptr);
}

fn fsyncDirOf(path: []const u8) void {
    var pb: [1100]u8 = undefined;
    const z = std.fmt.bufPrintSentinel(&pb, "{s}", .{std.fs.path.dirname(path) orelse "."}, 0) catch return;
    const fd = c.open(z.ptr, c.O_RDONLY);
    if (fd < 0) return;
    _ = c.fsync(fd);
    _ = c.close(fd);
}

/// Copies a snapshot of the primary's DuckDB files into place and starts an empty local log at
/// the snapshot's position. Runs before DuckDB opens the files.
fn copySnapshot(db_path: []const u8, should_stop: ?*const fn () bool) !State {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    // A relay that serves its log also serves its snapshots: copy from it, not from the primary.
    const conn = (if (g_log_from_relay) connectLog() else connectPrimary()) orelse return error.Primary;
    defer c.PQfinish(conn);
    const t0 = msNow();
    var buf: std.ArrayList(u8) = .empty;
    if (!callRpc(conn, g_rpc.snapshot_begin, &.{}, &buf, a)) return error.Primary;
    const man = try Manifest.parse(try a.dupe(u8, buf.items), a);
    const rdir = try replDir(a, db_path);
    const staging = try std.fmt.allocPrint(a, "{s}/staging", .{rdir});
    replsrc.removeTree(staging);
    if (!dlog.makeDirs(staging)) return error.Staging;
    var total: u64 = 0;
    const id_z = try a.dupeSentinel(u8, man.id, 0);
    // The primary keeps a copy of its files for this snapshot until it is told the copy is no
    // longer needed: tell it on every way out of the download, not only on success.
    var ended = false;
    defer if (!ended) {
        const params = [_][:0]const u8{id_z};
        _ = callRpc(conn, g_rpc.snapshot_end, &params, &buf, a);
    };
    for (man.entries.items) |e| {
        const dst = try std.fmt.allocPrintSentinel(a, "{s}/{d}", .{ staging, e.idx }, 0);
        const fd = c.open(dst.ptr, c.O_WRONLY | c.O_CREAT | c.O_TRUNC, @as(c_uint, 0o600));
        if (fd < 0) return error.Staging;
        defer _ = c.close(fd);
        var off: u64 = 0;
        while (off < e.size) {
            if (should_stop) |stop| if (stop()) return error.Stopped;
            const want: u32 = @intCast(@min(@as(u64, snap_chunk), e.size - off));
            const params = [_][:0]const u8{ id_z, num(a, e.idx), num(a, off), num(a, want) };
            if (!callRpc(conn, g_rpc.snapshot_read, &params, &buf, a)) return error.Primary;
            if (buf.items.len == 0) return error.ShortSnapshot;
            var w: usize = 0;
            while (w < buf.items.len) {
                const n = c.pwrite(fd, buf.items[w..].ptr, buf.items.len - w, @intCast(off + w));
                if (n <= 0) return error.Staging;
                w += @intCast(n);
            }
            off += buf.items.len;
        }
        if (c.fsync(fd) != 0) return error.Staging;
        total += e.size;
    }
    {
        const params = [_][:0]const u8{id_z};
        _ = callRpc(conn, g_rpc.snapshot_end, &params, &buf, a);
        ended = true;
    }

    // Install: drop what an earlier snapshot put here, then move the new files into place.
    const files_path = try std.fmt.allocPrint(a, "{s}/files", .{rdir});
    if (dlog.readFileSmall(files_path, a)) |old| {
        var it = std.mem.tokenizeScalar(u8, old, '\n');
        while (it.next()) |p| unlinkPath(p);
    }
    unlinkPath(db_path);
    unlinkPath(try std.fmt.allocPrint(a, "{s}.wal", .{db_path}));
    var installed: std.ArrayList(u8) = .empty;
    for (man.entries.items) |e| {
        const target = try targetPath(a, db_path, e.rel);
        if (std.fs.path.dirname(target)) |d| _ = dlog.makeDirs(d);
        const src = try std.fmt.allocPrintSentinel(a, "{s}/{d}", .{ staging, e.idx }, 0);
        const tz = try a.dupeSentinel(u8, target, 0);
        if (c.rename(src.ptr, tz.ptr) != 0) return error.Install;
        fsyncDirOf(target);
        if (!std.mem.startsWith(u8, e.rel, "@")) try installed.print(a, "{s}\n", .{target});
    }
    if (!dlog.writeFileAtomic(files_path, installed.items)) return error.Install;
    replsrc.removeTree(staging);

    // A new local log, starting where the snapshot was taken.
    const ldir = try wlog.logDir(a, db_path);
    replsrc.removeTree(ldir);
    const hist_path = try std.fmt.allocPrint(a, "{s}/history", .{rdir});
    if (!dlog.writeFileAtomic(hist_path, man.history)) return error.Install;
    const st: State = .{ .applied = man.lsn, .applying = 0, .epoch = man.epoch };
    var sf = try StateFile.open(db_path, st);
    sf.close();
    const ms = msNow() - t0;
    setStatus("snapshot_ms", ms);
    setStatus("snapshot_bytes", total);
    std.debug.print("duck: replica copied a snapshot of {d} files ({d} bytes) at log position {d} in {d} ms\n", .{ man.entries.items.len, total, man.lsn, ms });
    return st;
}

/// Makes sure the DuckDB files hold a snapshot the local log can continue from, copying one
/// from the primary when there is none (first start, or the last run asked for a new one).
/// Returns the state to start from. Retries until the primary answers or the worker stops.
pub fn prepare(db_path: []const u8, should_stop: ?*const fn () bool) !State {
    stInit();
    const rdir = try replDir(gpa, db_path);
    defer gpa.free(rdir);
    if (!dlog.makeDirs(rdir)) return error.ReplDir;
    if (loadState(db_path)) |st| {
        if (st.applying == 0) return st;
        std.debug.print("duck: replica stopped while a replayed commit was running; copying a new snapshot\n", .{});
    }
    while (true) {
        if (should_stop) |stop| if (stop()) return error.Stopped;
        if (copySnapshot(db_path, should_stop)) |st| return st else |e| {
            if (e == error.Stopped) return e;
            std.debug.print("duck: replica could not copy a snapshot ({s}); retrying in 5 seconds\n", .{@errorName(e)});
        }
        var i: u32 = 0;
        while (i < 50) : (i += 1) {
            if (should_stop) |stop| if (stop()) return error.Stopped;
            os.sleepMs(100);
        }
    }
}

// ---------------------------------------------------------------- applying the log

const Applier = struct {
    log: *dlog.Log,
    key: dlog.Key,
    sf: StateFile,
    sessions: std.AutoHashMap(u64, *sqlendpoint.Replay),
    db_path: []const u8,
    plain: std.ArrayList(u8) = .empty,
    arena: std.heap.ArenaAllocator,

    fn replay(self: *Applier, id: u64) !*sqlendpoint.Replay {
        if (self.sessions.get(id)) |r| return r;
        const r = sqlendpoint.Replay.open() orelse return error.ReplayOpen;
        try self.sessions.put(id, r);
        return r;
    }

    fn closeSession(self: *Applier, id: u64) void {
        if (self.sessions.fetchRemove(id)) |kv| kv.value.close();
    }

    fn closeAll(self: *Applier) void {
        var it = self.sessions.valueIterator();
        while (it.next()) |r| r.*.close();
        self.sessions.clearRetainingCapacity();
    }

    /// Finds how the commit intent at `after` of `session` was decided: the next record of that
    /// session (or a restart). Null when it is not in the local log yet.
    fn resolution(self: *Applier, session: u64, after: u64) !?dlog.Kind {
        var pos = after;
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(gpa);
        while (pos < self.log.flushedPos()) {
            buf.clearRetainingCapacity();
            try self.log.read(pos, 1 << 20, &buf, gpa);
            if (buf.items.len == 0) return null;
            var off: usize = 0;
            while (off < buf.items.len) {
                const h = dlog.Header.decode(buf.items[off..]) orelse return error.LogBadRecord;
                if (h.kind == .restart) return .in_doubt;
                // A promotion ends the old primary's history here: a commit it had not
                // finished by then was not kept by the new primary.
                if (h.kind == .epoch) return .abort;
                if (h.session == session) return h.kind;
                off += @intCast(h.size());
            }
            pos += buf.items.len;
        }
        return null;
    }

    fn diverged(what: []const u8, detail: []const u8) error{Diverged} {
        std.debug.print("duck: replica diverged from the primary ({s}: {s}); it will copy a new snapshot\n", .{ what, detail });
        return error.Diverged;
    }

    /// Applies records from the applied position while it can. Returns when it reaches the end
    /// of the local log or a commit whose outcome has not arrived yet.
    fn applyAvailable(self: *Applier) !void {
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(gpa);
        while (self.sf.st.applied < self.log.flushedPos()) {
            buf.clearRetainingCapacity();
            try self.log.read(self.sf.st.applied, 4 << 20, &buf, gpa);
            if (buf.items.len == 0) return;
            var off: usize = 0;
            while (off < buf.items.len) {
                const pos = self.sf.st.applied;
                const rec = dlog.decodeRecord(buf.items[off..], pos, self.key, &self.plain, gpa) orelse return error.LogBadRecord;
                const next = pos + rec.h.size();
                if (!try self.applyOne(rec, next)) return;
                off += @intCast(rec.h.size());
                self.sf.st.applied = next;
                if (replsrc.pauseRequested() and self.sessions.count() == 0) {
                    setApplied(self.sf.st.applied);
                    return;
                }
            }
            setApplied(self.sf.st.applied);
        }
    }

    /// Applies one record. False when it has to wait for more of the log.
    fn applyOne(self: *Applier, rec: dlog.Record, next: u64) !bool {
        _ = self.arena.reset(.retain_capacity);
        const a = self.arena.allocator();
        const h = rec.h;
        switch (h.kind) {
            .frame => {
                const fp = wlog.splitFramePayload(rec.payload) orelse return error.LogBadRecord;
                if (h.flags & dlog.flag_intent != 0) {
                    const how = try self.resolution(h.session, next) orelse return false;
                    switch (how) {
                        .commit => {},
                        .abort => {
                            const r = try self.replay(h.session);
                            _ = r.run('Q', "ROLLBACK", a);
                            return true;
                        },
                        else => return diverged("commit", "the primary could not tell whether a commit was kept"),
                    }
                    // The commit is replayed between two syncs of the state file, so that a crash
                    // in between is noticed and answered with a new snapshot.
                    self.sf.st.applying = h.lsn;
                    try self.sf.write();
                    const r = try self.replay(h.session);
                    const out = r.run(h.req, try a.dupe(u8, fp.req), a) orelse return error.ReplayFailed;
                    if (out.err) return diverged("commit failed on the replica", out.message);
                    self.sf.st.applying = 0;
                    self.sf.st.applied = next;
                    try self.sf.write();
                    return true;
                }
                const r = try self.replay(h.session);
                const req = try a.dupe(u8, fp.req);
                const tag = try a.dupe(u8, fp.tag);
                const out = r.run(h.req, req, a) orelse return error.ReplayFailed;
                if (h.req == 'D') return true;
                const want_err = h.flags & dlog.flag_error != 0;
                if (out.err != want_err) {
                    return diverged(if (want_err) "a write that failed on the primary worked here" else "a write failed here", out.message);
                }
                if (!want_err and !std.mem.eql(u8, out.tag, tag)) return diverged("different result", out.tag);
                return true;
            },
            .commit => {
                // A commit whose intent was replayed above, or a request that committed by
                // itself (dropping a partition file). Remember the position either way.
                self.sf.st.applied = next;
                try self.sf.write();
                return true;
            },
            .abort => {
                if (self.sessions.get(h.session)) |r| _ = r.run('Q', "ROLLBACK", a);
                return true;
            },
            .in_doubt => return diverged("commit", "the primary could not tell whether a commit was kept"),
            .close => {
                self.closeSession(h.session);
                return true;
            },
            .restart => {
                self.closeAll();
                return true;
            },
            .epoch => {
                const e = decodeEpoch(rec.payload) orelse return error.LogBadRecord;
                // Sessions of the old primary end at a promotion, like at a restart.
                self.closeAll();
                try noteEpoch(self.db_path, e[0], e[1]);
                self.sf.st.epoch = e[0];
                self.sf.st.applied = next;
                try self.sf.write();
                setStatus("epoch", e[0]);
                std.debug.print("duck: replica follows epoch {d} (promoted at log position {d})\n", .{ e[0], e[1] });
                return true;
            },
            _ => return error.LogBadRecord,
        }
    }
};

/// Runs the Applier on its own thread, so receiving (and acknowledging) the log never waits for
/// DuckDB to apply it: a synchronous commit on the primary waits only for the log to be on disk here.
const ApplyThread = struct {
    ap: *Applier,
    stop: std.atomic.Value(bool) = .init(false),
    /// 0 running, 1 diverged, 2 failed, 3 stopped.
    result: std.atomic.Value(u8) = .init(0),

    fn main(self: *ApplyThread) void {
        while (true) {
            if (build_options.test_hooks and testPaused(self.ap.db_path, ".pause_apply")) {
                if (self.stop.load(.acquire)) {
                    self.result.store(3, .release);
                    return;
                }
                os.sleepMs(100);
                continue;
            }
            if (replsrc.pauseRequested() and self.ap.sessions.count() == 0) {
                replsrc.parkApplier(.{ .applied = self.ap.sf.st.applied, .epoch = self.ap.sf.st.epoch }, &self.stop);
                if (self.stop.load(.acquire)) {
                    self.result.store(3, .release);
                    return;
                }
                continue;
            }
            const seen = self.ap.log.flushedPos();
            self.ap.applyAvailable() catch |e| {
                if (e != error.Diverged) std.debug.print("duck: replica cannot apply the log: {s}\n", .{@errorName(e)});
                self.result.store(if (e == error.Diverged) 1 else 2, .release);
                return;
            };
            if (self.stop.load(.acquire)) {
                self.result.store(3, .release);
                return;
            }
            _ = self.ap.log.waitFlushed(seen, 100);
        }
    }
};

fn sleepOrStop(ms: u32, should_stop: ?*const fn () bool) bool {
    var left = ms;
    while (left > 0) {
        if (should_stop) |stop| if (stop()) return true;
        const step = @min(left, 100);
        os.sleepMs(step);
        left -= step;
    }
    return false;
}

fn testPaused(db_path: []const u8, suffix: []const u8) bool {
    const p = std.fmt.allocPrintSentinel(gpa, "{s}{s}", .{ db_path, suffix }, 0) catch return false;
    defer gpa.free(p);
    return std.c.access(p.ptr, std.c.F_OK) == 0;
}

fn promoted() bool {
    const f = replog.in_recovery orelse return false;
    return f() == 0;
}

/// Keeps the replica's DuckDB file in step with the primary until the worker stops, the server
/// is promoted, or the replica falls off the primary's history and needs a new snapshot.
pub fn run(db_path: []const u8, key_hex: []const u8, start: State, should_stop: ?*const fn () bool) !Exit {
    stInit();
    const key = dlog.deriveKey(key_hex) orelse return error.BadKey;
    const ldir = try wlog.logDir(gpa, db_path);
    replog.applyLogSegmentEnv();
    const log = try dlog.Log.open(ldir, key, replog.settings.seg_size, replog.settings.keep_bytes, start.applied);
    if (start.applied < log.firstPos() or start.applied > log.end) {
        std.debug.print("duck: replica's local log does not hold its applied position; copying a new snapshot\n", .{});
        forgetState(db_path);
        return .resnapshot;
    }
    {
        const hp = try std.fmt.allocPrint(gpa, "{s}.repl/history", .{db_path});
        defer gpa.free(hp);
        replsrc.loadRelayHistory(dlog.History.load(hp));
    }
    replsrc.setRelayLog(log, db_path);
    defer replsrc.setRelayLog(null, "");
    var ap: Applier = .{
        .log = log,
        .key = key,
        .sf = try StateFile.open(db_path, start),
        .sessions = std.AutoHashMap(u64, *sqlendpoint.Replay).init(gpa),
        .db_path = db_path,
        .arena = std.heap.ArenaAllocator.init(gpa),
    };
    defer {
        ap.closeAll();
        ap.sf.close();
    }
    setStatus("epoch", start.epoch);
    setApplied(start.applied);
    setStatus("received", log.end);

    // Apply what is already here first (also after a restart), so a promotion finds it done.
    ap.applyAvailable() catch |e| switch (e) {
        error.Diverged => {
            forgetState(db_path);
            return .resnapshot;
        },
        else => return e,
    };
    // The epoch of the newest record received: what the primary checks against its history.
    var relay_wait_logged = false;
    var recv_epoch = ap.sf.st.epoch;
    var at: ApplyThread = .{ .ap = &ap };
    replsrc.setApplierRunning(true);
    defer replsrc.setApplierRunning(false);
    const thread = try std.Thread.spawn(.{}, ApplyThread.main, .{&at});
    var joined = false;
    defer if (!joined) {
        at.stop.store(true, .release);
        thread.join();
    };

    var name_buf: [64]u8 = undefined;
    var host: [64]u8 = undefined;
    _ = c.gethostname(&host, host.len);
    // Unique per replica: two standbys on one machine differ in their file path.
    const host_s = std.mem.sliceTo(&host, 0);
    const base = std.fs.path.basename(db_path);
    const name = std.fmt.bufPrint(&name_buf, "{s}:{s}#{x:0>8}", .{ host_s[0..@min(host_s.len, 30)], base[0..@min(base.len, 16)], @as(u32, @truncate(std.hash.Wyhash.hash(0, db_path))) }) catch "replica";
    const name_z = try gpa.dupeSentinel(u8, name, 0);
    var conn: ?*c.PGconn = null;
    defer if (conn) |cn| c.PQfinish(cn);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    // Lives across loop turns, so it is not in the arena that is reset each turn.
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    // The applier thread has its own (ap.plain); this one checks records as they arrive.
    var check_plain: std.ArrayList(u8) = .empty;
    defer check_plain.deinit(gpa);

    while (true) {
        if (should_stop) |stop| if (stop()) return .stopped;
        switch (at.result.load(.acquire)) {
            0 => {},
            1 => {
                forgetState(db_path);
                return .resnapshot;
            },
            else => return error.ApplyFailed,
        }
        if (promoted()) {
            // Finish applying everything received before the worker restarts as the primary.
            at.stop.store(true, .release);
            thread.join();
            joined = true;
            switch (at.result.load(.acquire)) {
                1 => {
                    forgetState(db_path);
                    return .resnapshot;
                },
                2 => return error.ApplyFailed,
                else => {},
            }
            ap.applyAvailable() catch |e| switch (e) {
                error.Diverged => {
                    forgetState(db_path);
                    return .resnapshot;
                },
                else => return e,
            };
            std.debug.print("duck: this server was promoted; the worker restarts as the primary\n", .{});
            return .promoted;
        }
        if (conn == null) {
            conn = connectLog();
            setStatus("connected", conn != null);
            if (conn == null) {
                if (sleepOrStop(1000, should_stop)) return .stopped;
                continue;
            }
        }
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        if (build_options.test_hooks and testPaused(db_path, ".pause")) {
            if (sleepOrStop(100, should_stop)) return .stopped;
            continue;
        }
        const params = [_][:0]const u8{
            num(a, log.end),            num(a, read_chunk),        num(a, 500),
            num(a, log.flushedPos()),   num(a, appliedPos()),      num(a, recv_epoch),
            name_z,
        };
        if (!callRpc(conn.?, g_rpc.log_read, &params, &buf, gpa) or buf.items.len < 9) {
            c.PQfinish(conn.?);
            conn = null;
            setStatus("connected", false);
            nextUpstream();
            if (sleepOrStop(1000, should_stop)) return .stopped;
            continue;
        }
        const status = buf.items[0];
        const primary_flushed = std.mem.readInt(u64, buf.items[1..9], .little);
        setStatus("primary_flushed", primary_flushed);
        if (status == replsrc.status_not_received) {
            // A relay that has not received this far yet: wait for it, do not copy a new snapshot.
            if (!relay_wait_logged) {
                std.debug.print("duck: the relay has not received position {d} yet (it has up to {d}); waiting\n", .{ log.end, primary_flushed });
                relay_wait_logged = true;
            }
            if (sleepOrStop(200, should_stop)) return .stopped;
            continue;
        }
        if (status == replsrc.status_need_snapshot) {
            std.debug.print("duck: the primary no longer has the log from position {d} (it has up to {d}); copying a new snapshot\n", .{ log.end, primary_flushed });
            forgetState(db_path);
            return .resnapshot;
        }
        relay_wait_logged = false;
        const recs = buf.items[9..];
        if (recs.len == 0) continue;
        // Check every record before it is kept: whole, at the right position, and authentic.
        var off: usize = 0;
        const batch_start = log.end;
        var pos = log.end;
        var saw_epoch = false;
        while (off < recs.len) {
            const rec = dlog.decodeRecord(recs[off..], pos, key, &check_plain, gpa) orelse {
                std.debug.print("duck: replica got a log record it cannot read at position {d}; asking again\n", .{pos});
                break;
            };
            if (rec.h.kind == .epoch) if (decodeEpoch(rec.payload)) |e| {
                recv_epoch = e[0];
                saw_epoch = true;
            };
            off += @intCast(rec.h.size());
            pos += rec.h.size();
        }
        if (off == 0) {
            if (sleepOrStop(1000, should_stop)) return .stopped;
            continue;
        }
        log.lock();
        log.writeRawLocked(recs[0..off]) catch |e| {
            log.unlock();
            return e;
        };
        log.unlock();
        try log.sync();
        if (saw_epoch) try noteReceivedEpochs(db_path, recs[0..off], batch_start, key, &check_plain);
        setStatus("received", log.end);
        log.trim(trimPos(log.flushedPos()));
    }
}

fn msNow() u64 {
    return @intCast(os.monotonicMs());
}
