//! Keeps the node's DuckDB file in step with the upstream's log. `prepare` makes the file ready
//! (a new node copies the upstream's snapshot; a node with state resumes from it) before the file
//! is opened. `Writer` then replays the log in rounds. The state file `<data>.node` holds the log
//! position the file matches, as "clean <pos>". Before a round changes the file it is marked
//! "dirty <pos>"; it is clean again only when no transaction is open and every record before the
//! saved position has been applied. A dirty state means a stop happened mid-round, so the node
//! refuses to continue and the file must be rebuilt.
const std = @import("std");
const config = @import("config.zig");
const record = @import("record.zig");
const replay = @import("replay.zig");
const upstream = @import("upstream.zig");
const snapshot = @import("snapshot.zig");

pub const chunk_max: u32 = 4 * 1024 * 1024;

pub const Error = error{
    MissingSetting,
    BadKey,
    NeedSnapshot,
    BadRecord,
    Unresolved,
    DataWithoutState,
    StateDirty,
    BadState,
    StateIo,
    OutOfMemory,
} || upstream.Error || replay.Error || snapshot.Error;

fn zText(a: std.mem.Allocator, s: []const u8) ![:0]u8 {
    const z = try a.allocSentinel(u8, s.len, 0);
    @memcpy(z[0..s.len], s);
    return z;
}

fn statePath(a: std.mem.Allocator, data_file: []const u8) ![]u8 {
    return std.fmt.allocPrint(a, "{s}.node", .{data_file});
}

const State = struct { clean: bool, pos: u64 };

fn readState(io: std.Io, a: std.mem.Allocator, data_file: []const u8) Error!?State {
    const sp = statePath(a, data_file) catch return error.OutOfMemory;
    const text = std.Io.Dir.cwd().readFileAlloc(io, sp, a, .limited(256)) catch |e| switch (e) {
        error.FileNotFound => return null,
        else => return error.StateIo,
    };
    var it = std.mem.tokenizeAny(u8, text, " \n");
    const word = it.next() orelse return error.BadState;
    const num = it.next() orelse return error.BadState;
    const pos = std.fmt.parseInt(u64, num, 10) catch return error.BadState;
    if (std.mem.eql(u8, word, "clean")) return State{ .clean = true, .pos = pos };
    if (std.mem.eql(u8, word, "dirty")) return State{ .clean = false, .pos = pos };
    return error.BadState;
}

fn writeState(io: std.Io, a: std.mem.Allocator, data_file: []const u8, clean: bool, pos: u64) Error!void {
    const sp = statePath(a, data_file) catch return error.OutOfMemory;
    const tmp = std.fmt.allocPrint(a, "{s}.tmp", .{sp}) catch return error.OutOfMemory;
    const line = std.fmt.allocPrint(a, "{s} {d}\n", .{ if (clean) "clean" else "dirty", pos }) catch return error.OutOfMemory;
    std.Io.Dir.cwd().writeFile(io, .{ .sub_path = tmp, .data = line }) catch return error.StateIo;
    std.Io.Dir.rename(std.Io.Dir.cwd(), tmp, std.Io.Dir.cwd(), sp, io) catch return error.StateIo;
}

fn removeState(io: std.Io, a: std.mem.Allocator, data_file: []const u8) void {
    const sp = statePath(a, data_file) catch return;
    std.Io.Dir.cwd().deleteFile(io, sp) catch {};
}

fn dataExists(io: std.Io, data_file: []const u8) bool {
    std.Io.Dir.cwd().access(io, data_file, .{}) catch return false;
    return true;
}

/// Makes the data file ready to replay from, and returns the log position it matches. Runs
/// before the file is opened: a snapshot replaces the file.
pub fn prepare(io: std.Io, a: std.mem.Allocator, cfg: config.Config) Error!u64 {
    if (cfg.upstream.len == 0 or cfg.data_file.len == 0) return error.MissingSetting;
    if (try readState(io, a, cfg.data_file)) |s| {
        if (!s.clean) return error.StateDirty;
        return s.pos;
    }
    if (dataExists(io, cfg.data_file)) return error.DataWithoutState;

    const info = zText(a, cfg.upstream) catch return error.OutOfMemory;
    const conn = try upstream.Conn.open(info);
    defer conn.close();
    try writeState(io, a, cfg.data_file, false, 0);
    const man = snapshot.fetch(conn, a, cfg.data_file) catch |e| {
        if (!dataExists(io, cfg.data_file)) removeState(io, a, cfg.data_file);
        return e;
    };
    try writeState(io, a, cfg.data_file, true, man.lsn);
    return man.lsn;
}

/// Reads the upstream's log from its position and replays it, one round at a time.
pub const Writer = struct {
    io: std.Io,
    arena: *std.heap.ArenaAllocator,
    cfg: config.Config,
    conn: upstream.Conn,
    key: record.Key,
    pos: u64,
    base: u64,
    saved_base: u64,
    saved_clean: bool,
    pending: std.ArrayList(replay.Entry),
    plain: std.ArrayList(u8),

    pub fn open(io: std.Io, arena: *std.heap.ArenaAllocator, cfg: config.Config, start: u64) Error!Writer {
        const a = arena.allocator();
        const info = zText(a, cfg.upstream) catch return error.OutOfMemory;
        const conn = try upstream.Conn.open(info);
        errdefer conn.close();
        const key_hex = try conn.keyHex(a);
        const key = record.deriveKey(key_hex) orelse return error.BadKey;
        return .{
            .io = io,
            .arena = arena,
            .cfg = cfg,
            .conn = conn,
            .key = key,
            .pos = start,
            .base = start,
            .saved_base = start,
            .saved_clean = true,
            .pending = .empty,
            .plain = .empty,
        };
    }

    pub fn close(self: *Writer) void {
        self.conn.close();
    }

    /// One round: reads what the upstream has after the current position, applies the records
    /// that can be applied, and publishes the applied position. Returns the records read.
    pub fn step(self: *Writer, rp: *replay.Replay, applied: *std.atomic.Value(u64)) Error!usize {
        const a = self.arena.allocator();
        const ch = try upstream.logRead(self.conn, a, self.pos, chunk_max, "duck-node");
        if (ch.status != 0) return error.NeedSnapshot;
        var off: usize = 0;
        var read: usize = 0;
        while (off < ch.records.len) {
            const d = record.decode(ch.records[off..], self.pos + off, self.key, &self.plain, a) orelse break;
            const payload = a.dupe(u8, d.payload) catch return error.OutOfMemory;
            self.pending.append(a, .{ .h = d.h, .payload = payload }) catch return error.OutOfMemory;
            off += @intCast(d.h.size());
            read += 1;
        }
        if (off == 0 and ch.records.len > 0) return error.BadRecord;
        self.pos += off;

        const cut = replay.safeCut(self.pending.items);
        if (cut > 0) {
            try writeState(self.io, a, self.cfg.data_file, false, self.base);
            try rp.apply(self.pending.items[0..cut]);
            for (self.pending.items[0..cut]) |e| self.base += e.h.size();
            var rest: std.ArrayList(replay.Entry) = .empty;
            for (self.pending.items[cut..]) |e| rest.append(a, e) catch return error.OutOfMemory;
            self.pending = rest;
        }
        if (rp.quiet() and (self.base != self.saved_base or !self.saved_clean)) {
            try writeState(self.io, a, self.cfg.data_file, true, self.base);
            self.saved_base = self.base;
            self.saved_clean = true;
        }
        applied.store(self.base, .release);

        if (self.pending.items.len == 0) {
            _ = self.arena.reset(.retain_capacity);
            self.pending = .empty;
            self.plain = .empty;
        }
        return read;
    }
};

/// Replays until the upstream has no more records and nothing waits for a decision. Used by the
/// one-shot sync command.
pub fn catchUp(io: std.Io, a: std.mem.Allocator, cfg: config.Config, rp: *replay.Replay) Error!u64 {
    var arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
    defer arena.deinit();
    _ = a;
    const start = try prepareStart(io, cfg);
    var w = try Writer.open(io, &arena, cfg, start);
    defer w.close();
    var applied = std.atomic.Value(u64).init(start);
    while (true) {
        const n = try w.step(rp, &applied);
        if (n == 0 and w.pending.items.len == 0) break;
    }
    if (w.pending.items.len != 0) return error.Unresolved;
    return applied.load(.acquire);
}

fn prepareStart(io: std.Io, cfg: config.Config) Error!u64 {
    var arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
    defer arena.deinit();
    return prepare(io, arena.allocator(), cfg);
}
