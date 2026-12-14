//! Reads a duck log directory the way a replica would, for the e2e tests: decrypts each
//! record with the key derived from the database key and checks positions and tags.
const std = @import("std");
const cl = @import("cluster.zig");

const Aes = std.crypto.aead.aes_gcm.Aes256Gcm;
const hdr_len = 32;

pub const Record = struct {
    kind: u8,
    flags: u8,
    req: u8,
    gen: u32,
    session: u64,
    lsn: u64,
    /// Terminal tag of a frame (empty for other kinds).
    tag: []const u8,
    /// Request payload of a frame, raw payload of other kinds.
    body: []const u8,
};

pub fn deriveKey(hex: []const u8) ![32]u8 {
    var raw: [32]u8 = undefined;
    _ = try std.fmt.hexToBytes(&raw, hex);
    const Hkdf = std.crypto.kdf.hkdf.HkdfSha256;
    const prk = Hkdf.extract("duck-log", &raw);
    var k: [32]u8 = undefined;
    Hkdf.expand(&k, "duck log v1", prk);
    return k;
}

/// Decodes every record in the segments of `dir`, in order. Fails on a gap, a bad tag or a
/// torn record, so a passing read proves the log is whole.
pub fn readAll(c: *cl.Cluster, dir: []const u8, key_hex: []const u8) ![]Record {
    const a = c.gpa;
    const key = try deriveKey(key_hex);
    var segs: std.ArrayList([]const u8) = .empty;
    for (try c.listDir(dir)) |p| {
        if (std.mem.endsWith(u8, p, ".seg")) try segs.append(a, p);
    }
    std.mem.sort([]const u8, segs.items, {}, struct {
        fn lt(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.order(u8, x, y) == .lt;
        }
    }.lt);
    var out: std.ArrayList(Record) = .empty;
    var expect_lsn: ?u64 = null;
    for (segs.items) |p| {
        const base = std.fs.path.basename(p);
        const start = try std.fmt.parseInt(u64, base[0..16], 16);
        if (expect_lsn) |e| if (e != start) return cl.fail("segment {s} starts at {d}, want {d}", .{ base, start, e });
        const data = try c.readFileAt(p);
        var off: usize = 0;
        while (off < data.len) {
            if (data.len - off < hdr_len + 16) return cl.fail("torn record at {d} in {s}", .{ off, base });
            const h = data[off..][0..hdr_len];
            if (!std.mem.eql(u8, h[0..4], "DKL1")) return cl.fail("bad magic at {d} in {s}", .{ off, base });
            const len = std.mem.readInt(u32, h[8..12], .little);
            const gen = std.mem.readInt(u32, h[12..16], .little);
            const lsn = std.mem.readInt(u64, h[24..32], .little);
            if (lsn != start + off) return cl.fail("record at {d} says lsn {d}", .{ start + off, lsn });
            if (data.len - off < hdr_len + len + 16) return cl.fail("torn record at {d} in {s}", .{ off, base });
            var nonce: [12]u8 = undefined;
            std.mem.writeInt(u32, nonce[0..4], gen, .little);
            std.mem.writeInt(u64, nonce[4..12], lsn, .little);
            const plain = try a.alloc(u8, len);
            const tag = data[off + hdr_len + len ..][0..16].*;
            Aes.decrypt(plain, data[off + hdr_len .. off + hdr_len + len], tag, h, nonce, key) catch return cl.fail("record at {d} does not decrypt", .{lsn});
            var r: Record = .{ .kind = h[4], .flags = h[5], .req = h[6], .gen = gen, .session = std.mem.readInt(u64, h[16..24], .little), .lsn = lsn, .tag = "", .body = plain };
            if (r.kind == 'F' and plain.len >= 2) {
                const n = std.mem.readInt(u16, plain[0..2], .little);
                r.tag = plain[2 .. 2 + n];
                r.body = plain[2 + n ..];
            }
            try out.append(a, r);
            off += hdr_len + len + 16;
        }
        expect_lsn = start + data.len;
    }
    return out.items;
}

pub fn count(recs: []const Record, kind: u8) usize {
    var n: usize = 0;
    for (recs) |r| if (r.kind == kind) {
        n += 1;
    };
    return n;
}
