//! Bộ giải mã thông điệp pgoutput (protocol version 1). Dữ liệu trả về trỏ vào buffer đầu vào,
//! chỉ các mảng cột/tuple được cấp phát bằng allocator của người gọi.
const std = @import("std");
const Allocator = std.mem.Allocator;

pub const DecodeError = error{ Truncated, UnknownMessage, UnknownTupleKind } || Allocator.Error;

pub const Column = struct {
    is_key: bool,
    name: []const u8,
    type_oid: u32,
    type_mod: i32,
};

pub const Relation = struct {
    oid: u32,
    namespace: []const u8,
    name: []const u8,
    replica_identity: u8,
    columns: []Column,
};

pub const Value = union(enum) {
    null,
    /// TOAST không đổi, giá trị không được gửi.
    unchanged,
    text: []const u8,
    binary: []const u8,
};

pub const Tuple = []Value;

pub const Message = union(enum) {
    begin: struct { final_lsn: u64, commit_ts: i64, xid: u32 },
    commit: struct { commit_lsn: u64, end_lsn: u64, commit_ts: i64 },
    relation: Relation,
    insert: struct { rel_oid: u32, new: Tuple },
    /// `old` là tuple khóa cũ ('K') hoặc cả dòng cũ ('O'), có thể không có.
    update: struct { rel_oid: u32, old: ?Tuple, new: Tuple },
    delete: struct { rel_oid: u32, old: Tuple },
    truncate: struct { options: u8, rel_oids: []u32 },
    /// Các loại khác (Origin 'O', Type 'Y', Message 'M') được bỏ qua.
    ignored: u8,

    pub fn deinit(self: Message, a: Allocator) void {
        switch (self) {
            .relation => |r| a.free(r.columns),
            .insert => |i| a.free(i.new),
            .update => |u| {
                if (u.old) |o| a.free(o);
                a.free(u.new);
            },
            .delete => |d| a.free(d.old),
            .truncate => |t| a.free(t.rel_oids),
            else => {},
        }
    }
};

const Reader = struct {
    buf: []const u8,
    pos: usize = 0,

    fn need(self: *Reader, n: usize) DecodeError!void {
        if (self.buf.len - self.pos < n) return error.Truncated;
    }
    fn u8_(self: *Reader) DecodeError!u8 {
        try self.need(1);
        defer self.pos += 1;
        return self.buf[self.pos];
    }
    fn int(self: *Reader, comptime T: type) DecodeError!T {
        const n = @sizeOf(T);
        try self.need(n);
        defer self.pos += n;
        return std.mem.readInt(T, self.buf[self.pos..][0..n], .big);
    }
    fn bytes(self: *Reader, n: usize) DecodeError![]const u8 {
        try self.need(n);
        defer self.pos += n;
        return self.buf[self.pos..][0..n];
    }
    fn cstr(self: *Reader) DecodeError![]const u8 {
        const rest = self.buf[self.pos..];
        const end = std.mem.indexOfScalar(u8, rest, 0) orelse return error.Truncated;
        self.pos += end + 1;
        return rest[0..end];
    }
};

fn readTuple(r: *Reader, a: Allocator) DecodeError!Tuple {
    const n = try r.int(u16);
    const vals = try a.alloc(Value, n);
    errdefer a.free(vals);
    for (vals) |*v| {
        const kind = try r.u8_();
        v.* = switch (kind) {
            'n' => .null,
            'u' => .unchanged,
            't' => .{ .text = try r.bytes(try r.int(u32)) },
            'b' => .{ .binary = try r.bytes(try r.int(u32)) },
            else => return error.UnknownTupleKind,
        };
    }
    return vals;
}

pub fn decode(a: Allocator, data: []const u8) DecodeError!Message {
    var r = Reader{ .buf = data };
    const tag = try r.u8_();
    switch (tag) {
        'B' => return .{ .begin = .{
            .final_lsn = try r.int(u64),
            .commit_ts = try r.int(i64),
            .xid = try r.int(u32),
        } },
        'C' => {
            _ = try r.u8_(); // flags
            return .{ .commit = .{
                .commit_lsn = try r.int(u64),
                .end_lsn = try r.int(u64),
                .commit_ts = try r.int(i64),
            } };
        },
        'R' => {
            const oid = try r.int(u32);
            const ns = try r.cstr();
            const name = try r.cstr();
            const ident = try r.u8_();
            const n = try r.int(u16);
            const cols = try a.alloc(Column, n);
            errdefer a.free(cols);
            for (cols) |*c| {
                const flags = try r.u8_();
                c.* = .{
                    .is_key = flags & 1 != 0,
                    .name = try r.cstr(),
                    .type_oid = try r.int(u32),
                    .type_mod = try r.int(i32),
                };
            }
            return .{ .relation = .{ .oid = oid, .namespace = ns, .name = name, .replica_identity = ident, .columns = cols } };
        },
        'I' => {
            const oid = try r.int(u32);
            _ = try r.u8_(); // 'N'
            return .{ .insert = .{ .rel_oid = oid, .new = try readTuple(&r, a) } };
        },
        'U' => {
            const oid = try r.int(u32);
            var kind = try r.u8_();
            var old: ?Tuple = null;
            errdefer if (old) |o| a.free(o);
            if (kind == 'K' or kind == 'O') {
                old = try readTuple(&r, a);
                kind = try r.u8_();
            }
            const new = try readTuple(&r, a);
            return .{ .update = .{ .rel_oid = oid, .old = old, .new = new } };
        },
        'D' => {
            const oid = try r.int(u32);
            _ = try r.u8_(); // 'K' hoặc 'O'
            return .{ .delete = .{ .rel_oid = oid, .old = try readTuple(&r, a) } };
        },
        'T' => {
            const n = try r.int(u32);
            const opts = try r.u8_();
            const oids = try a.alloc(u32, n);
            errdefer a.free(oids);
            for (oids) |*o| o.* = try r.int(u32);
            return .{ .truncate = .{ .options = opts, .rel_oids = oids } };
        },
        'O', 'Y', 'M' => return .{ .ignored = tag },
        else => return error.UnknownMessage,
    }
}

// ---- test helpers ----
fn putInt(a: Allocator, l: *std.ArrayList(u8), comptime T: type, v: T) !void {
    var b: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &b, v, .big);
    try l.appendSlice(a, &b);
}

test "decode relation + insert + update(K) + delete" {
    const a = std.testing.allocator;
    var l = std.ArrayList(u8).empty;
    defer l.deinit(a);

    // Relation: oid 16384, public.users, replident 'd', 2 cột (id key int4, name text)
    try l.append(a, 'R');
    try putInt(a, &l, u32, 16384);
    try l.appendSlice(a, "public\x00users\x00");
    try l.append(a, 'd');
    try putInt(a, &l, u16, 2);
    try l.append(a, 1);
    try l.appendSlice(a, "id\x00");
    try putInt(a, &l, u32, 23);
    try putInt(a, &l, i32, -1);
    try l.append(a, 0);
    try l.appendSlice(a, "name\x00");
    try putInt(a, &l, u32, 25);
    try putInt(a, &l, i32, -1);
    const rel = try decode(a, l.items);
    defer rel.deinit(a);
    try std.testing.expectEqualStrings("users", rel.relation.name);
    try std.testing.expect(rel.relation.columns[0].is_key);
    try std.testing.expect(!rel.relation.columns[1].is_key);

    // Insert (1, 'an')
    l.clearRetainingCapacity();
    try l.append(a, 'I');
    try putInt(a, &l, u32, 16384);
    try l.append(a, 'N');
    try putInt(a, &l, u16, 2);
    try l.append(a, 't');
    try putInt(a, &l, u32, 1);
    try l.appendSlice(a, "1");
    try l.append(a, 't');
    try putInt(a, &l, u32, 2);
    try l.appendSlice(a, "an");
    const ins = try decode(a, l.items);
    defer ins.deinit(a);
    try std.testing.expectEqualStrings("an", ins.insert.new[1].text);

    // Update có 'K' cũ, new: (1, unchanged)
    l.clearRetainingCapacity();
    try l.append(a, 'U');
    try putInt(a, &l, u32, 16384);
    try l.append(a, 'K');
    try putInt(a, &l, u16, 1);
    try l.append(a, 't');
    try putInt(a, &l, u32, 1);
    try l.appendSlice(a, "1");
    try l.append(a, 'N');
    try putInt(a, &l, u16, 2);
    try l.append(a, 't');
    try putInt(a, &l, u32, 1);
    try l.appendSlice(a, "1");
    try l.append(a, 'u');
    const upd = try decode(a, l.items);
    defer upd.deinit(a);
    try std.testing.expect(upd.update.old != null);
    try std.testing.expect(upd.update.new[1] == .unchanged);

    // Delete key 1
    l.clearRetainingCapacity();
    try l.append(a, 'D');
    try putInt(a, &l, u32, 16384);
    try l.append(a, 'K');
    try putInt(a, &l, u16, 1);
    try l.append(a, 't');
    try putInt(a, &l, u32, 1);
    try l.appendSlice(a, "1");
    const del = try decode(a, l.items);
    defer del.deinit(a);
    try std.testing.expectEqualStrings("1", del.delete.old[0].text);
}

test "decode begin/commit và lỗi cắt cụt" {
    const a = std.testing.allocator;
    var l = std.ArrayList(u8).empty;
    defer l.deinit(a);
    try l.append(a, 'B');
    try putInt(a, &l, u64, 0x100);
    try putInt(a, &l, i64, 5);
    try putInt(a, &l, u32, 7);
    const m = try decode(a, l.items);
    try std.testing.expectEqual(@as(u64, 0x100), m.begin.final_lsn);
    try std.testing.expectError(error.Truncated, decode(a, l.items[0..5]));
    try std.testing.expectError(error.UnknownMessage, decode(a, "Z"));
}
