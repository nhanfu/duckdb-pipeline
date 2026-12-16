const std = @import("std");
const wire = @import("wire");
const tls = @import("tls");

pub const Client = struct {
    pub fn frame(a: std.mem.Allocator, tag: ?u8, body: []const u8) ![]u8 {
        var out: std.ArrayList(u8) = .empty;
        if (tag) |t| try out.append(a, t);
        var lb: [4]u8 = undefined;
        std.mem.writeInt(u32, &lb, @intCast(body.len + 4), .big);
        try out.appendSlice(a, &lb);
        try out.appendSlice(a, body);
        return out.toOwnedSlice(a);
    }

    pub fn startup(a: std.mem.Allocator, user: []const u8, database: []const u8) ![]u8 {
        var body: std.ArrayList(u8) = .empty;
        var vb: [4]u8 = undefined;
        std.mem.writeInt(u32, &vb, wire.protocol_v3, .big);
        try body.appendSlice(a, &vb);
        try body.appendSlice(a, "user\x00");
        try body.appendSlice(a, user);
        try body.appendSlice(a, "\x00database\x00");
        try body.appendSlice(a, database);
        try body.appendSlice(a, "\x00\x00");
        var out: std.ArrayList(u8) = .empty;
        var lb: [4]u8 = undefined;
        std.mem.writeInt(u32, &lb, @intCast(body.items.len + 4), .big);
        try out.appendSlice(a, &lb);
        try out.appendSlice(a, body.items);
        return out.toOwnedSlice(a);
    }
};

pub const Msg = struct { tag: u8, body: []u8 };

pub fn readMsg(link: tls.Link, a: std.mem.Allocator) !Msg {
    const tag = try link.takeByte();
    const len = try link.takeU32();
    if (len < 4) return error.BadMessage;
    return .{ .tag = tag, .body = try link.take(a, len - 4) };
}

pub fn connectTo(io: std.Io, port: u16) !tls.Link {
    const stream = try (std.Io.net.IpAddress{ .ip4 = try std.Io.net.Ip4Address.parse("127.0.0.1", port) }).connect(io, .{ .mode = .stream });
    return .{ .fd = stream.socket.handle };
}

pub fn login(link: tls.Link, a: std.mem.Allocator, password: []const u8) !Msg {
    return loginDb(link, a, "postgres", password);
}

pub fn loginDb(link: tls.Link, a: std.mem.Allocator, database: []const u8, password: []const u8) !Msg {
    try link.writeAll(try Client.startup(a, "tester", database));
    const ask = try readMsg(link, a);
    try std.testing.expectEqual(@as(u8, 'R'), ask.tag);
    try link.writeAll(try Client.frame(a, 'p', try std.fmt.allocPrint(a, "{s}\x00", .{password})));
    var saw_ok = false;
    while (true) {
        const m = try readMsg(link, a);
        if (m.tag == 'E') return m;
        if (m.tag == 'R' and std.mem.eql(u8, m.body, &.{ 0, 0, 0, 0 })) saw_ok = true;
        if (m.tag == 'Z') {
            try std.testing.expect(saw_ok);
            return m;
        }
    }
}

pub fn runSimple(link: tls.Link, a: std.mem.Allocator, sql: []const u8) ![]Msg {
    try link.writeAll(try Client.frame(a, 'Q', try std.fmt.allocPrint(a, "{s}\x00", .{sql})));
    var msgs: std.ArrayList(Msg) = .empty;
    while (true) {
        const m = try readMsg(link, a);
        try msgs.append(a, m);
        if (m.tag == 'Z') break;
    }
    return msgs.toOwnedSlice(a);
}

pub fn hasTag(msgs: []const Msg, tag: u8) bool {
    for (msgs) |m| if (m.tag == tag) return true;
    return false;
}

pub const LockProbe = struct {
    port: u16,
    ok: bool = false,
    waited_ms: i64 = 0,
    first_error: [256]u8 = undefined,
    first_error_len: usize = 0,
};

pub fn monotonicMs() i64 {
    var ts: std.c.timespec = undefined;
    _ = std.c.clock_gettime(.MONOTONIC, &ts);
    return @as(i64, @intCast(ts.sec)) * 1000 + @divTrunc(@as(i64, @intCast(ts.nsec)), 1_000_000);
}

pub fn rowUpdater(probe: *LockProbe) void {
    const a = std.heap.c_allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const io = std.testing.io;
    const link = connectTo(io, probe.port) catch return;
    _ = loginDb(link, aa, "postgres", "secret") catch return;
    _ = runSimple(link, aa, "BEGIN ISOLATION LEVEL REPEATABLE READ") catch return;
    const start = monotonicMs();
    const msgs = runSimple(link, aa, "UPDATE acc SET bal = 2 WHERE id = 1") catch return;
    probe.waited_ms = monotonicMs() - start;
    for (msgs) |m| {
        if (m.tag == 'E' and probe.first_error_len == 0) {
            probe.first_error_len = @min(m.body.len, probe.first_error.len);
            @memcpy(probe.first_error[0..probe.first_error_len], m.body[0..probe.first_error_len]);
        }
    }
    probe.ok = hasTag(msgs, 'E') and probe.first_error_len > 0 and std.mem.indexOf(u8, probe.first_error[0..probe.first_error_len], "40001") != null;
    _ = runSimple(link, aa, "COMMIT") catch {};
    link.writeAll(Client.frame(aa, 'X', "") catch return) catch {};
}

pub fn cstr(a: std.mem.Allocator, out: *std.ArrayList(u8), text: []const u8) !void {
    try out.appendSlice(a, text);
    try out.append(a, 0);
}

pub fn be16(a: std.mem.Allocator, out: *std.ArrayList(u8), v: u16) !void {
    var b: [2]u8 = undefined;
    std.mem.writeInt(u16, &b, v, .big);
    try out.appendSlice(a, &b);
}

pub fn be32(a: std.mem.Allocator, out: *std.ArrayList(u8), v: u32) !void {
    var b: [4]u8 = undefined;
    std.mem.writeInt(u32, &b, v, .big);
    try out.appendSlice(a, &b);
}

pub fn sendMsg(link: tls.Link, a: std.mem.Allocator, tag: u8, body: []const u8) !void {
    try link.writeAll(try Client.frame(a, tag, body));
}

pub fn tagsUntilReady(link: tls.Link, a: std.mem.Allocator) ![]Msg {
    var msgs: std.ArrayList(Msg) = .empty;
    while (true) {
        const m = try readMsg(link, a);
        try msgs.append(a, m);
        if (m.tag == 'Z') break;
    }
    return msgs.toOwnedSlice(a);
}

pub fn tagSeq(msgs: []const Msg, a: std.mem.Allocator) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    for (msgs) |m| try out.append(a, m.tag);
    return out.toOwnedSlice(a);
}

pub fn extendedExec(link: tls.Link, a: std.mem.Allocator, sql: []const u8, params: []const []const u8) ![]Msg {
    var body: std.ArrayList(u8) = .empty;
    try cstr(a, &body, "");
    try cstr(a, &body, sql);
    try be16(a, &body, 0);
    try sendMsg(link, a, 'P', body.items);

    body.clearRetainingCapacity();
    try cstr(a, &body, "");
    try cstr(a, &body, "");
    try be16(a, &body, 0);
    try be16(a, &body, @intCast(params.len));
    for (params) |v| {
        try be32(a, &body, @intCast(v.len));
        try body.appendSlice(a, v);
    }
    try be16(a, &body, 0);
    try sendMsg(link, a, 'B', body.items);

    body.clearRetainingCapacity();
    try cstr(a, &body, "");
    try be32(a, &body, 0);
    try sendMsg(link, a, 'E', body.items);
    try sendMsg(link, a, 'S', "");
    return tagsUntilReady(link, a);
}

pub const ParamProbe = struct {
    port: u16,
    waited_ms: i64 = 0,
    ok: bool = false,
    error_code: [8]u8 = undefined,
    error_len: usize = 0,
};

pub fn parameterUpdater(probe: *ParamProbe) void {
    const a = std.heap.c_allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const link = connectTo(std.testing.io, probe.port) catch return;
    _ = loginDb(link, aa, "postgres", "secret") catch return;
    _ = runSimple(link, aa, "BEGIN ISOLATION LEVEL REPEATABLE READ") catch return;
    const start = monotonicMs();
    const msgs = extendedExec(link, aa, "UPDATE acc SET bal = $2 WHERE id = $1", &.{ "1", "2" }) catch return;
    probe.waited_ms = monotonicMs() - start;
    for (msgs) |m| {
        if (m.tag == 'E' and m.body.len >= 6) {
            var i: usize = 0;
            while (i + 1 < m.body.len) : (i += 1) {
                if (m.body[i] == 'C' and probe.error_len == 0) {
                    probe.error_len = @min(5, m.body.len - i - 1);
                    @memcpy(probe.error_code[0..probe.error_len], m.body[i + 1 .. i + 1 + probe.error_len]);
                    break;
                }
            }
        }
    }
    probe.ok = std.mem.eql(u8, probe.error_code[0..probe.error_len], "40001");
    _ = runSimple(link, aa, "ROLLBACK") catch {};
    link.writeAll(Client.frame(aa, 'X', "") catch return) catch {};
}

pub fn commandTagIs(msgs: []const Msg, tag: []const u8) bool {
    for (msgs) |m| {
        if (m.tag == 'C' and std.mem.indexOf(u8, m.body, tag) != null) return true;
    }
    return false;
}

pub fn showed(msgs: []const Msg, value: []const u8) bool {
    for (msgs) |m| {
        if (m.tag == 'D' and std.mem.indexOf(u8, m.body, value) != null) return true;
    }
    return false;
}

pub fn terminate(link: tls.Link, a: std.mem.Allocator) void {
    const f = Client.frame(a, 'X', "") catch return;
    link.writeAll(f) catch {};
}
