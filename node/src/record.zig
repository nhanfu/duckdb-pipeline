//! Reads the duck log's records: the same format as src/common/dlog.zig (version 1). A record
//! is a 32-byte header, the payload encrypted with AES-256-GCM, and a 16-byte tag. The header
//! is the associated data; the nonce is the header's gen and lsn.
const std = @import("std");

const Aes = std.crypto.aead.aes_gcm.Aes256Gcm;
pub const hdr_len: usize = 32;
pub const tag_len: usize = Aes.tag_length;
pub const max_payload: u32 = 512 * 1024 * 1024;
const magic = "DKL1";

pub const Kind = enum(u8) {
    frame = 'F',
    commit = 'C',
    abort = 'A',
    in_doubt = 'D',
    close = 'X',
    epoch = 'E',
    restart = 'R',
    _,
};

pub const flag_intent: u8 = 1;

pub const Header = struct {
    kind: Kind,
    flags: u8,
    req: u8,
    len: u32,
    gen: u32,
    session: u64,
    lsn: u64,

    pub fn size(self: Header) u64 {
        return hdr_len + @as(u64, self.len) + tag_len;
    }

    pub fn decode(b: []const u8) ?Header {
        if (b.len < hdr_len or !std.mem.eql(u8, b[0..4], magic) or b[7] != 0) return null;
        const h: Header = .{
            .kind = @enumFromInt(b[4]),
            .flags = b[5],
            .req = b[6],
            .len = std.mem.readInt(u32, b[8..12], .little),
            .gen = std.mem.readInt(u32, b[12..16], .little),
            .session = std.mem.readInt(u64, b[16..24], .little),
            .lsn = std.mem.readInt(u64, b[24..32], .little),
        };
        if (h.len > max_payload) return null;
        return h;
    }

    fn nonce(self: Header) [Aes.nonce_length]u8 {
        var n: [Aes.nonce_length]u8 = undefined;
        std.mem.writeInt(u32, n[0..4], self.gen, .little);
        std.mem.writeInt(u64, n[4..12], self.lsn, .little);
        return n;
    }
};

pub const Key = [Aes.key_length]u8;

/// Derives the log key from the database key (64 hex characters). Same derivation as the primary.
pub fn deriveKey(db_key_hex: []const u8) ?Key {
    if (db_key_hex.len != 64) return null;
    var raw: [32]u8 = undefined;
    _ = std.fmt.hexToBytes(&raw, db_key_hex) catch return null;
    defer std.crypto.secureZero(u8, &raw);
    const Hkdf = std.crypto.kdf.hkdf.HkdfSha256;
    const prk = Hkdf.extract("duck-log", &raw);
    var k: Key = undefined;
    Hkdf.expand(&k, "duck log v1", prk);
    return k;
}

pub const Decoded = struct { h: Header, payload: []u8 };

/// Decrypts the record at the start of `bytes`, which starts at position `lsn`. Writes the
/// payload into `plain` (resized). Null when the bytes do not hold one whole, authentic record
/// at that position: a torn tail, a wrong key, or a record moved to another position.
pub fn decode(bytes: []const u8, lsn: u64, key: Key, plain: *std.ArrayList(u8), a: std.mem.Allocator) ?Decoded {
    const h = Header.decode(bytes) orelse return null;
    if (h.lsn != lsn) return null;
    if (bytes.len < h.size()) return null;
    plain.resize(a, h.len) catch return null;
    const ct = bytes[hdr_len .. hdr_len + h.len];
    const tag = bytes[hdr_len + h.len ..][0..tag_len].*;
    Aes.decrypt(plain.items, ct, tag, bytes[0..hdr_len], h.nonce(), key) catch return null;
    return .{ .h = h, .payload = plain.items };
}

/// Encodes one record (the same bytes the primary writes). Used by tests and by nothing else.
pub fn encode(out: *std.ArrayList(u8), a: std.mem.Allocator, key: Key, h: Header, payload: []const u8) !void {
    var hb: [hdr_len]u8 = undefined;
    @memcpy(hb[0..4], magic);
    hb[4] = @intFromEnum(h.kind);
    hb[5] = h.flags;
    hb[6] = h.req;
    hb[7] = 0;
    std.mem.writeInt(u32, hb[8..12], h.len, .little);
    std.mem.writeInt(u32, hb[12..16], h.gen, .little);
    std.mem.writeInt(u64, hb[16..24], h.session, .little);
    std.mem.writeInt(u64, hb[24..32], h.lsn, .little);
    const start = out.items.len;
    try out.resize(a, start + hdr_len + payload.len + tag_len);
    @memcpy(out.items[start .. start + hdr_len], &hb);
    const ct = out.items[start + hdr_len .. start + hdr_len + payload.len];
    const tag = out.items[start + hdr_len + payload.len ..][0..tag_len];
    Aes.encrypt(ct, tag, payload, &hb, h.nonce(), key);
}

test "a record round-trips with the right key and position" {
    const a = std.testing.allocator;
    const key = deriveKey("0000000000000000000000000000000000000000000000000000000000000000").?;
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    try encode(&out, a, key, .{ .kind = .frame, .flags = 0, .req = 'Q', .len = 5, .gen = 1, .session = 7, .lsn = 0 }, "hello");
    var plain: std.ArrayList(u8) = .empty;
    defer plain.deinit(a);
    const d = decode(out.items, 0, key, &plain, a).?;
    try std.testing.expectEqualStrings("hello", d.payload);
    try std.testing.expectEqual(@as(u64, 7), d.h.session);
    try std.testing.expectEqual(Kind.frame, d.h.kind);
}

test "a wrong key or a moved position is refused" {
    const a = std.testing.allocator;
    const key = deriveKey("0000000000000000000000000000000000000000000000000000000000000000").?;
    const other = deriveKey("1111111111111111111111111111111111111111111111111111111111111111").?;
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    try encode(&out, a, key, .{ .kind = .commit, .flags = 0, .req = 0, .len = 0, .gen = 1, .session = 1, .lsn = 0 }, "");
    var plain: std.ArrayList(u8) = .empty;
    defer plain.deinit(a);
    try std.testing.expect(decode(out.items, 0, other, &plain, a) == null);
    try std.testing.expect(decode(out.items, 32, key, &plain, a) == null);
}

test "a changed byte is refused" {
    const a = std.testing.allocator;
    const key = deriveKey("0000000000000000000000000000000000000000000000000000000000000000").?;
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    try encode(&out, a, key, .{ .kind = .frame, .flags = 0, .req = 'Q', .len = 3, .gen = 1, .session = 1, .lsn = 0 }, "abc");
    out.items[hdr_len] ^= 1;
    var plain: std.ArrayList(u8) = .empty;
    defer plain.deinit(a);
    try std.testing.expect(decode(out.items, 0, key, &plain, a) == null);
}

test "a key of the wrong length is refused" {
    try std.testing.expect(deriveKey("abcd") == null);
}
