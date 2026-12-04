//! Dựng thông điệp pgoutput thô cho test (không dùng ngoài test).
const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Val = union(enum) { null_, unchanged, text: []const u8 };
pub const Col = struct { name: []const u8, oid: u32, key: bool };

fn putInt(a: Allocator, l: *std.ArrayList(u8), comptime T: type, v: T) !void {
    var b: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &b, v, .big);
    try l.appendSlice(a, &b);
}

fn tuple(a: Allocator, l: *std.ArrayList(u8), vals: []const Val) !void {
    try putInt(a, l, u16, @intCast(vals.len));
    for (vals) |v| switch (v) {
        .null_ => try l.append(a, 'n'),
        .unchanged => try l.append(a, 'u'),
        .text => |t| {
            try l.append(a, 't');
            try putInt(a, l, u32, @intCast(t.len));
            try l.appendSlice(a, t);
        },
    };
}

pub fn begin(a: Allocator, final_lsn: u64) ![]u8 {
    var l: std.ArrayList(u8) = .empty;
    errdefer l.deinit(a);
    try l.append(a, 'B');
    try putInt(a, &l, u64, final_lsn);
    try putInt(a, &l, i64, 0);
    try putInt(a, &l, u32, 1);
    return l.toOwnedSlice(a);
}

pub fn commit(a: Allocator, end_lsn: u64) ![]u8 {
    var l: std.ArrayList(u8) = .empty;
    errdefer l.deinit(a);
    try l.append(a, 'C');
    try l.append(a, 0);
    try putInt(a, &l, u64, end_lsn - 8);
    try putInt(a, &l, u64, end_lsn);
    try putInt(a, &l, i64, 0);
    return l.toOwnedSlice(a);
}

pub fn relation(a: Allocator, oid: u32, ns: []const u8, name: []const u8, ident: u8, cols: []const Col) ![]u8 {
    var l: std.ArrayList(u8) = .empty;
    errdefer l.deinit(a);
    try l.append(a, 'R');
    try putInt(a, &l, u32, oid);
    try l.appendSlice(a, ns);
    try l.append(a, 0);
    try l.appendSlice(a, name);
    try l.append(a, 0);
    try l.append(a, ident);
    try putInt(a, &l, u16, @intCast(cols.len));
    for (cols) |c| {
        try l.append(a, if (c.key) 1 else 0);
        try l.appendSlice(a, c.name);
        try l.append(a, 0);
        try putInt(a, &l, u32, c.oid);
        try putInt(a, &l, i32, -1);
    }
    return l.toOwnedSlice(a);
}

pub fn insert(a: Allocator, oid: u32, vals: []const Val) ![]u8 {
    var l: std.ArrayList(u8) = .empty;
    errdefer l.deinit(a);
    try l.append(a, 'I');
    try putInt(a, &l, u32, oid);
    try l.append(a, 'N');
    try tuple(a, &l, vals);
    return l.toOwnedSlice(a);
}

pub fn update(a: Allocator, oid: u32, old_key: ?[]const Val, new: []const Val) ![]u8 {
    var l: std.ArrayList(u8) = .empty;
    errdefer l.deinit(a);
    try l.append(a, 'U');
    try putInt(a, &l, u32, oid);
    if (old_key) |k| {
        try l.append(a, 'K');
        try tuple(a, &l, k);
    }
    try l.append(a, 'N');
    try tuple(a, &l, new);
    return l.toOwnedSlice(a);
}

pub fn delete(a: Allocator, oid: u32, key: []const Val) ![]u8 {
    var l: std.ArrayList(u8) = .empty;
    errdefer l.deinit(a);
    try l.append(a, 'D');
    try putInt(a, &l, u32, oid);
    try l.append(a, 'K');
    try tuple(a, &l, key);
    return l.toOwnedSlice(a);
}
