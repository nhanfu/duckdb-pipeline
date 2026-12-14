//! PostgreSQL frontend/backend message encoding, the subset the read endpoint uses: startup,
//! cleartext password, simple query, and the result messages. Text format only.
const std = @import("std");

pub const ssl_request: u32 = 80877103;
pub const protocol_v3: u32 = 196608;
pub const text_oid: u32 = 25;

pub fn beginMsg(out: *std.ArrayList(u8), a: std.mem.Allocator, tag: u8) !usize {
    try out.append(a, tag);
    try out.appendNTimes(a, 0, 4);
    return out.items.len - 4;
}

/// Fills in the length of a message started with beginMsg.
pub fn endMsg(out: *std.ArrayList(u8), start: usize) void {
    const len: u32 = @intCast(out.items.len - start);
    std.mem.writeInt(u32, out.items[start..][0..4], len, .big);
}

pub fn writeInt32(out: *std.ArrayList(u8), a: std.mem.Allocator, v: u32) !void {
    var b: [4]u8 = undefined;
    std.mem.writeInt(u32, &b, v, .big);
    try out.appendSlice(a, &b);
}

pub fn writeInt16(out: *std.ArrayList(u8), a: std.mem.Allocator, v: u16) !void {
    var b: [2]u8 = undefined;
    std.mem.writeInt(u16, &b, v, .big);
    try out.appendSlice(a, &b);
}

pub fn authOk(out: *std.ArrayList(u8), a: std.mem.Allocator) !void {
    const s = try beginMsg(out, a, 'R');
    try writeInt32(out, a, 0);
    endMsg(out, s);
}

pub fn askCleartext(out: *std.ArrayList(u8), a: std.mem.Allocator) !void {
    const s = try beginMsg(out, a, 'R');
    try writeInt32(out, a, 3);
    endMsg(out, s);
}

pub fn parameterStatus(out: *std.ArrayList(u8), a: std.mem.Allocator, name: []const u8, value: []const u8) !void {
    const s = try beginMsg(out, a, 'S');
    try out.appendSlice(a, name);
    try out.append(a, 0);
    try out.appendSlice(a, value);
    try out.append(a, 0);
    endMsg(out, s);
}

/// status: 'I' idle, 'T' in a transaction, 'E' in a failed transaction.
pub fn readyForQuery(out: *std.ArrayList(u8), a: std.mem.Allocator, status: u8) !void {
    const s = try beginMsg(out, a, 'Z');
    try out.append(a, status);
    endMsg(out, s);
}

pub fn errorResponse(out: *std.ArrayList(u8), a: std.mem.Allocator, sqlstate: []const u8, message: []const u8) !void {
    const s = try beginMsg(out, a, 'E');
    try out.appendSlice(a, "SERROR\x00C");
    try out.appendSlice(a, sqlstate);
    try out.appendSlice(a, "\x00M");
    try out.appendSlice(a, message);
    try out.appendSlice(a, "\x00\x00");
    endMsg(out, s);
}

pub const Column = struct { name: []const u8, oid: u32, fmt: u16 = 0 };

pub fn rowDescription(out: *std.ArrayList(u8), a: std.mem.Allocator, cols: []const Column) !void {
    const s = try beginMsg(out, a, 'T');
    try writeInt16(out, a, @intCast(cols.len));
    for (cols) |col| {
        try out.appendSlice(a, col.name);
        try out.append(a, 0);
        try writeInt32(out, a, 0);
        try writeInt16(out, a, 0);
        try writeInt32(out, a, col.oid);
        try writeInt16(out, a, 0xffff);
        try writeInt32(out, a, 0xffffffff);
        try writeInt16(out, a, col.fmt);
    }
    endMsg(out, s);
}

/// One row; a null value is passed as null.
pub fn dataRow(out: *std.ArrayList(u8), a: std.mem.Allocator, values: []const ?[]const u8) !void {
    const s = try beginMsg(out, a, 'D');
    try writeInt16(out, a, @intCast(values.len));
    for (values) |v| {
        if (v) |t| {
            try writeInt32(out, a, @intCast(t.len));
            try out.appendSlice(a, t);
        } else {
            try writeInt32(out, a, 0xffffffff);
        }
    }
    endMsg(out, s);
}

pub fn commandComplete(out: *std.ArrayList(u8), a: std.mem.Allocator, tag: []const u8) !void {
    const s = try beginMsg(out, a, 'C');
    try out.appendSlice(a, tag);
    try out.append(a, 0);
    endMsg(out, s);
}

pub fn emptyQuery(out: *std.ArrayList(u8), a: std.mem.Allocator) !void {
    const s = try beginMsg(out, a, 'I');
    endMsg(out, s);
}

test "a data row encodes text and null values with their lengths" {
    const a = std.testing.allocator;
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    try dataRow(&out, a, &.{ "ab", null });
    try std.testing.expectEqualSlices(u8, &.{ 'D', 0, 0, 0, 16, 0, 2, 0, 0, 0, 2, 'a', 'b', 0xff, 0xff, 0xff, 0xff }, out.items);
}

test "a ready-for-query message is idle" {
    const a = std.testing.allocator;
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    try readyForQuery(&out, a, 'I');
    try std.testing.expectEqualSlices(u8, &.{ 'Z', 0, 0, 0, 5, 'I' }, out.items);
}

/// A message with no body: the tag and a length of 4.
pub fn beginEmpty(out: *std.ArrayList(u8), a: std.mem.Allocator, tag: u8) !void {
    const s = try beginMsg(out, a, tag);
    endMsg(out, s);
}
