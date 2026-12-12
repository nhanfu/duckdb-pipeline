const std = @import("std");

pub const marker: u8 = 0x02;
pub const detail_sep: u8 = 0x1f;

pub const check_violation = "23514";
pub const feature_not_supported = "0A000";

pub fn make(a: std.mem.Allocator, sqlstate: *const [5]u8, msg: []const u8, detail: ?[]const u8) []const u8 {
    if (detail) |d| return std.fmt.allocPrint(a, "{c}{s}{s}{c}{s}", .{ marker, sqlstate, msg, detail_sep, d }) catch msg;
    return std.fmt.allocPrint(a, "{c}{s}{s}", .{ marker, sqlstate, msg }) catch msg;
}

pub fn noPartition(a: std.mem.Allocator, table: []const u8, key: []const u8, value: ?[]const u8) []const u8 {
    const msg = std.fmt.allocPrint(a, "no partition of relation \"{s}\" found for row", .{table}) catch return "no partition found for row";
    const detail = std.fmt.allocPrint(a, "Partition key of the failing row contains ({s}) = ({s}).", .{ key, value orelse "null" }) catch return msg;
    return make(a, check_violation, msg, detail);
}

pub fn isPg(msg: []const u8) bool {
    return msg.len >= 6 and msg[0] == marker;
}
