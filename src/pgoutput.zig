const std = @import("std");

pub const Error = error{ Truncated, BadMessage };

pub const Reader = struct {
    buf: []const u8,
    pos: usize = 0,

    pub fn left(self: *const Reader) usize {
        return self.buf.len - self.pos;
    }

    pub fn take(self: *Reader, n: usize) Error![]const u8 {
        if (self.left() < n) return error.Truncated;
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

pub const Relation = struct {
    oid: u32,
    namespace: []const u8,
    name: []const u8,
    cols: []Column,
};

pub const Column = struct {
    name: []const u8,
    type_oid: u32,
    is_key: bool,
};

pub const Tuple = struct {
    reader: Reader,
    ncols: u16,
};

pub const Message = union(enum) {
    begin: struct { final_lsn: u64 },
    commit: struct { commit_lsn: u64, end_lsn: u64 },
    relation: struct { oid: u32, namespace: []const u8, name: []const u8, cols: []Column },
    insert: struct { rel_oid: u32, tuple: Tuple },
    other: u8,
};

pub fn parse(a: std.mem.Allocator, raw: []const u8) !Message {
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
            const cols = try a.alloc(Column, n);
            for (cols) |*col| {
                const flags = try r.u8v();
                const cname = try r.cstr();
                const type_oid = try r.u32v();
                _ = try r.u32v();
                col.* = .{ .name = cname, .type_oid = type_oid, .is_key = flags & 1 == 1 };
            }
            return .{ .relation = .{ .oid = oid, .namespace = ns, .name = name, .cols = cols } };
        },
        'I' => {
            const oid = try r.u32v();
            const marker = try r.u8v();
            if (marker != 'N') return error.BadMessage;
            const n = try r.u16v();
            return .{ .insert = .{ .rel_oid = oid, .tuple = .{ .reader = r, .ncols = n } } };
        },
        else => return .{ .other = kind },
    }
}

pub const Value = union(enum) {
    null,
    binary: []const u8,
};

pub fn nextValue(t: *Tuple) !Value {
    const kind = try t.reader.u8v();
    switch (kind) {
        'n' => return .null,
        'u' => return error.BadMessage,
        't', 'b' => {
            const len = try t.reader.u32v();
            return .{ .binary = try t.reader.take(len) };
        },
        else => return error.BadMessage,
    }
}
