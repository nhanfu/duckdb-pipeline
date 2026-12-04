//! Chính sách xác nhận slot và loại node (ADR 0002 mục 2, 5b). Hàm thuần, dễ kiểm thử.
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

/// LSN được phép xác nhận về Postgres: nhỏ nhất của `applied` trên mọi node đang hoạt động,
/// không vượt quá LSN relay đã nhận. Không có node hoạt động thì không xác nhận (giữ WAL).
pub fn confirmLsn(nodes: []const NodeState, now_ms: i64, timeout_ms: i64, received: u64) ?u64 {
    var min: ?u64 = null;
    for (nodes) |n| {
        if (!isActive(n, now_ms, timeout_ms)) continue;
        min = if (min) |m| @min(m, n.applied) else n.applied;
    }
    const m = min orelse return null;
    return @min(m, received);
}

/// Node bị loại khi quá `timeout_ms` không cập nhật. Trả về các chỉ số nên loại.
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

pub const StreamId = struct {
    ms: u64,
    seq: u64,

    pub fn parse(s: []const u8) ?StreamId {
        const dash = std.mem.indexOfScalar(u8, s, '-') orelse return null;
        return .{
            .ms = std.fmt.parseInt(u64, s[0..dash], 10) catch return null,
            .seq = std.fmt.parseInt(u64, s[dash + 1 ..], 10) catch return null,
        };
    }
    pub fn order(a: StreamId, b: StreamId) std.math.Order {
        const o = std.math.order(a.ms, b.ms);
        return if (o == .eq) std.math.order(a.seq, b.seq) else o;
    }
};

/// Stream id nhỏ nhất của các node đang hoạt động: Redis được phép trim mọi entry trước id này.
pub fn trimBefore(ids: []const ?[]const u8) ?StreamId {
    var min: ?StreamId = null;
    for (ids) |maybe| {
        const s = maybe orelse return null; // node chưa có vị trí: không trim
        const id = StreamId.parse(s) orelse return null;
        if (min == null or id.order(min.?) == .lt) min = id;
    }
    return min;
}

test "confirmLsn lấy min của node hoạt động" {
    const nodes = [_]NodeState{
        .{ .name = "a", .applied = 100, .last_seen_ms = 1000 },
        .{ .name = "b", .applied = 80, .last_seen_ms = 990 },
        .{ .name = "c", .applied = 10, .last_seen_ms = 0 }, // quá hạn
        .{ .name = "d", .applied = 5, .last_seen_ms = 1000, .removed = true },
    };
    try std.testing.expectEqual(@as(?u64, 80), confirmLsn(&nodes, 1000, 100, 500));
    // bị chặn bởi LSN relay đã nhận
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

test "StreamId và trimBefore" {
    const a = StreamId.parse("1700-5").?;
    const b = StreamId.parse("1700-12").?;
    try std.testing.expectEqual(std.math.Order.lt, a.order(b));
    try std.testing.expect(StreamId.parse("xx") == null);
    const t = trimBefore(&.{ "1700-12", "1600-99", "1700-5" }).?;
    try std.testing.expectEqual(@as(u64, 1600), t.ms);
    try std.testing.expect(trimBefore(&.{ "1-1", null }) == null);
}
