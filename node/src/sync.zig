//! Catches a node's DuckDB file up with its upstream's log, from position 0. One pass: reads
//! chunks until the upstream has no more records, replaying as it goes. A node that has no
//! state yet starts from the first record, so the data file must be new.
const std = @import("std");
const config = @import("config.zig");
const record = @import("record.zig");
const replay = @import("replay.zig");
const upstream = @import("upstream.zig");

pub const chunk_max: u32 = 4 * 1024 * 1024;

fn zText(a: std.mem.Allocator, s: []const u8) ![:0]u8 {
    const z = try a.allocSentinel(u8, s.len, 0);
    @memcpy(z[0..s.len], s);
    return z;
}

pub const Error = error{ MissingSetting, BadKey, NeedSnapshot, BadRecord, Unresolved, OutOfMemory } ||
    upstream.Error || replay.Error;

pub fn catchUp(a: std.mem.Allocator, cfg: config.Config) Error!u64 {
    if (cfg.upstream.len == 0 or cfg.data_file.len == 0) return error.MissingSetting;
    const info = zText(a, cfg.upstream) catch return error.OutOfMemory;
    const conn = try upstream.Conn.open(info);
    defer conn.close();
    const key_hex = try conn.keyHex(a);
    const key = record.deriveKey(key_hex) orelse return error.BadKey;
    const path = zText(a, cfg.data_file) catch return error.OutOfMemory;
    var rp = try replay.Replay.open(path);
    defer rp.close();

    var pos: u64 = 0;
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
        try rp.apply(pending.items[0..cut]);
        var rest: std.ArrayList(replay.Entry) = .empty;
        for (pending.items[cut..]) |e| rest.append(a, e) catch return error.OutOfMemory;
        pending = rest;
        if (ch.records.len == 0) break;
    }
    if (pending.items.len != 0) return error.Unresolved;
    return pos;
}
