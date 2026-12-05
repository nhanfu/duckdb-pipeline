const std = @import("std");

pub const NodeState = struct {
    name: []const u8,
    applied: u64,
    last_seen_ms: i64,
    removed: bool = false,
};

pub fn isActive(n: NodeState, now_ms: i64, timeout_ms: i64) bool {
    return !n.removed and now_ms - n.last_seen_ms <= timeout_ms;
}

pub fn confirmLsn(nodes: []const NodeState, now_ms: i64, timeout_ms: i64, received: u64) ?u64 {
    var min: ?u64 = null;
    for (nodes) |n| {
        if (!isActive(n, now_ms, timeout_ms)) continue;
        min = if (min) |m| @min(m, n.applied) else n.applied;
    }
    const m = min orelse return null;
    return @min(m, received);
}

pub fn expired(nodes: []const NodeState, now_ms: i64, timeout_ms: i64, out: []usize) usize {
    var n: usize = 0;
    for (nodes, 0..) |s, i| {
        if (s.removed or now_ms - s.last_seen_ms <= timeout_ms) continue;
        if (n < out.len) {
            out[n] = i;
            n += 1;
        }
    }
    return n;
}

test "confirmLsn lấy min của node hoạt động" {
    const nodes = [_]NodeState{
        .{ .name = "a", .applied = 100, .last_seen_ms = 1000 },
        .{ .name = "b", .applied = 80, .last_seen_ms = 990 },
        .{ .name = "c", .applied = 10, .last_seen_ms = 0 },
        .{ .name = "d", .applied = 5, .last_seen_ms = 1000, .removed = true },
    };
    try std.testing.expectEqual(@as(?u64, 80), confirmLsn(&nodes, 1000, 100, 500));
    try std.testing.expectEqual(@as(?u64, 60), confirmLsn(&nodes, 1000, 100, 60));
}

test "confirmLsn không xác nhận khi không có node hoạt động" {
    const nodes = [_]NodeState{.{ .name = "c", .applied = 10, .last_seen_ms = 0 }};
    try std.testing.expectEqual(@as(?u64, null), confirmLsn(&nodes, 1000, 100, 500));
    try std.testing.expectEqual(@as(?u64, null), confirmLsn(&.{}, 1000, 100, 500));
}

test "expired" {
    const nodes = [_]NodeState{
        .{ .name = "a", .applied = 1, .last_seen_ms = 1000 },
        .{ .name = "c", .applied = 1, .last_seen_ms = 0 },
        .{ .name = "d", .applied = 1, .last_seen_ms = 0, .removed = true },
    };
    var out: [4]usize = undefined;
    const n = expired(&nodes, 1000, 100, &out);
    try std.testing.expectEqual(@as(usize, 1), n);
    try std.testing.expectEqual(@as(usize, 1), out[0]);
}
