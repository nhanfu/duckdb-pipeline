//! Catches a node's DuckDB file up with its upstream's log. The state file `<data>.node` holds
//! the log position the file matches, as "clean <pos>". Before a batch changes the file it is
//! marked "dirty <pos>"; it becomes clean again only when no transaction is open and every
//! record before the saved position has been applied. A dirty state means a stop happened
//! mid-batch, so the node refuses to continue and the file must be rebuilt.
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

/// Replays the upstream's records after the saved position into the data file and returns the
/// new saved position. A new node takes the upstream's snapshot first, then replays from the
/// snapshot's position.
pub fn catchUp(io: std.Io, a: std.mem.Allocator, cfg: config.Config) Error!u64 {
    if (cfg.upstream.len == 0 or cfg.data_file.len == 0) return error.MissingSetting;
    const state = try readState(io, a, cfg.data_file);
    if (state) |s| {
        if (!s.clean) return error.StateDirty;
    } else if (dataExists(io, cfg.data_file)) {
        return error.DataWithoutState;
    }

    const info = zText(a, cfg.upstream) catch return error.OutOfMemory;
    const conn = try upstream.Conn.open(info);
    defer conn.close();
    const key_hex = try conn.keyHex(a);
    const key = record.deriveKey(key_hex) orelse return error.BadKey;

    var start: u64 = 0;
    if (state) |s| {
        start = s.pos;
    } else {
        try writeState(io, a, cfg.data_file, false, 0);
        const man = snapshot.fetch(conn, a, cfg.data_file) catch |e| {
            if (!dataExists(io, cfg.data_file)) removeState(io, a, cfg.data_file);
            return e;
        };
        start = man.lsn;
        try writeState(io, a, cfg.data_file, true, start);
    }

    const path = zText(a, cfg.data_file) catch return error.OutOfMemory;
    var rp = try replay.Replay.open(path, key_hex);
    defer rp.close();

    var pos: u64 = start;
    var base: u64 = start;
    var pending: std.ArrayList(replay.Entry) = .empty;
    var plain: std.ArrayList(u8) = .empty;
    while (true) {
        const ch = try upstream.logRead(conn, a, pos, chunk_max, "duck-node");
        if (ch.status != 0) return error.NeedSnapshot;
        var off: usize = 0;
        while (off < ch.records.len) {
            const d = record.decode(ch.records[off..], pos + off, key, &plain, a) orelse break;
            const payload = a.dupe(u8, d.payload) catch return error.OutOfMemory;
            pending.append(a, .{ .h = d.h, .payload = payload }) catch return error.OutOfMemory;
            off += @intCast(d.h.size());
        }
        if (off == 0 and ch.records.len > 0) return error.BadRecord;
        pos += off;
        const cut = replay.safeCut(pending.items);
        if (cut > 0) {
            try writeState(io, a, cfg.data_file, false, base);
            try rp.apply(pending.items[0..cut]);
            for (pending.items[0..cut]) |e| base += e.h.size();
            var rest: std.ArrayList(replay.Entry) = .empty;
            for (pending.items[cut..]) |e| rest.append(a, e) catch return error.OutOfMemory;
            pending = rest;
        }
        if (pending.items.len == 0 and rp.quiet()) {
            try writeState(io, a, cfg.data_file, true, base);
        }
        if (ch.records.len == 0) break;
    }
    if (pending.items.len != 0) return error.Unresolved;
    try writeState(io, a, cfg.data_file, true, base);
    return base;
}
