const std = @import("std");

pub const Error = error{ Truncated, BadMessage, OutOfMemory };

pub const Reader = struct {
    buf: []const u8,
    pos: usize = 0,

    pub fn take(self: *Reader, n: usize) Error![]const u8 {
        if (self.buf.len - self.pos < n) return error.Truncated;
        const s = self.buf[self.pos .. self.pos + n];
        self.pos += n;
        return s;
    }

    pub fn u8v(self: *Reader) Error!u8 {
        return (try self.take(1))[0];
    }

    pub fn u16v(self: *Reader) Error!u16 {
        return std.mem.readInt(u16, (try self.take(2))[0..2], .big);
    }

    pub fn u32v(self: *Reader) Error!u32 {
        return std.mem.readInt(u32, (try self.take(4))[0..4], .big);
    }

    pub fn u64v(self: *Reader) Error!u64 {
        return std.mem.readInt(u64, (try self.take(8))[0..8], .big);
    }

    pub fn cstr(self: *Reader) Error![]const u8 {
        const rest = self.buf[self.pos..];
        const i = std.mem.indexOfScalar(u8, rest, 0) orelse return error.Truncated;
        self.pos += i + 1;
        return rest[0..i];
    }
};

pub const Column = struct {
    name: []const u8,
    type_oid: u32,
    typmod: i32,
    is_key: bool,
    seq: ?[]const u8 = null,
};

pub const Value = union(enum) {
    null,
    binary: []const u8,
};

pub const Message = union(enum) {
    begin: struct { final_lsn: u64 },
    commit: struct { commit_lsn: u64, end_lsn: u64 },
    relation: struct { oid: u32, namespace: []const u8, name: []const u8, cols: []Column },
    insert: struct { rel_oid: u32, new: []Value },
    update: struct { rel_oid: u32, key: ?[]Value, new: []Value },
    delete: struct { rel_oid: u32, key: []Value },
    logical_message: struct { prefix: []const u8, content: []const u8 },
    other: u8,
};

fn readTuple(r: *Reader, a: std.mem.Allocator) Error![]Value {
    const n = try r.u16v();
    const vals = a.alloc(Value, n) catch return error.OutOfMemory;
    for (vals) |*v| {
        const kind = try r.u8v();
        v.* = switch (kind) {
            'n' => .null,
            'b' => .{ .binary = try r.take(try r.u32v()) },
            else => return error.BadMessage,
        };
    }
    return vals;
}

pub fn parse(a: std.mem.Allocator, raw: []const u8) Error!Message {
    var r = Reader{ .buf = raw };
    const kind = try r.u8v();
    switch (kind) {
        'B' => return .{ .begin = .{ .final_lsn = try r.u64v() } },
        'C' => {
            _ = try r.u8v();
            const commit_lsn = try r.u64v();
            const end_lsn = try r.u64v();
            return .{ .commit = .{ .commit_lsn = commit_lsn, .end_lsn = end_lsn } };
        },
        'R' => {
            const oid = try r.u32v();
            const ns = try r.cstr();
            const name = try r.cstr();
            _ = try r.u8v();
            const n = try r.u16v();
            const cols = a.alloc(Column, n) catch return error.OutOfMemory;
            for (cols) |*col| {
                const flags = try r.u8v();
                const cname = try r.cstr();
                const type_oid = try r.u32v();
                const typmod: i32 = @bitCast(try r.u32v());
                col.* = .{ .name = cname, .type_oid = type_oid, .typmod = typmod, .is_key = flags & 1 == 1 };
            }
            return .{ .relation = .{ .oid = oid, .namespace = ns, .name = name, .cols = cols } };
        },
        'I' => {
            const oid = try r.u32v();
            if (try r.u8v() != 'N') return error.BadMessage;
            return .{ .insert = .{ .rel_oid = oid, .new = try readTuple(&r, a) } };
        },
        'U' => {
            const oid = try r.u32v();
            var m = try r.u8v();
            var key: ?[]Value = null;
            if (m == 'K' or m == 'O') {
                key = try readTuple(&r, a);
                m = try r.u8v();
            }
            if (m != 'N') return error.BadMessage;
            return .{ .update = .{ .rel_oid = oid, .key = key, .new = try readTuple(&r, a) } };
        },
        'D' => {
            const oid = try r.u32v();
            const m = try r.u8v();
            if (m != 'K' and m != 'O') return error.BadMessage;
            return .{ .delete = .{ .rel_oid = oid, .key = try readTuple(&r, a) } };
        },
        'M' => {
            _ = try r.u8v();
            _ = try r.u64v();
            const prefix = try r.cstr();
            const n = try r.u32v();
            return .{ .logical_message = .{ .prefix = prefix, .content = try r.take(n) } };
        },
        else => return .{ .other = kind },
    }
}
