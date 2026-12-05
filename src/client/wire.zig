const std = @import("std");
const c = @import("c");
const Allocator = std.mem.Allocator;

pub const version: u8 = 1;
pub const op_query: u8 = 1;
pub const status_ok: u8 = 0;
pub const status_err: u8 = 1;
pub const max_frame: usize = 512 << 20;

pub const Error = error{ IoFailed, Protocol, OutOfMemory, RemoteFailed, Unauthorized };

pub const Rows = struct {
    gpa: Allocator,
    ncols: usize = 0,
    nrows: usize = 0,
    cells: []?[]u8 = &.{},

    pub fn deinit(self: *Rows) void {
        for (self.cells) |cell| if (cell) |s| self.gpa.free(s);
        self.gpa.free(self.cells);
        self.cells = &.{};
    }

    pub fn at(self: *const Rows, col: usize, row: usize) ?[]u8 {
        return self.cells[row * self.ncols + col];
    }
};

pub fn writeAll(fd: c_int, buf: []const u8) Error!void {
    var off: usize = 0;
    while (off < buf.len) {
        const n = c.write(fd, @ptrCast(buf.ptr + off), buf.len - off);
        if (n <= 0) return error.IoFailed;
        off += @intCast(n);
    }
}

pub fn readAll(fd: c_int, buf: []u8) Error!void {
    var off: usize = 0;
    while (off < buf.len) {
        const n = c.read(fd, @ptrCast(buf.ptr + off), buf.len - off);
        if (n <= 0) return error.IoFailed;
        off += @intCast(n);
    }
}

fn putU16(list: *std.ArrayList(u8), gpa: Allocator, v: u16) Error!void {
    var b: [2]u8 = undefined;
    std.mem.writeInt(u16, &b, v, .big);
    try list.appendSlice(gpa, &b);
}

fn putU32(list: *std.ArrayList(u8), gpa: Allocator, v: u32) Error!void {
    var b: [4]u8 = undefined;
    std.mem.writeInt(u32, &b, v, .big);
    try list.appendSlice(gpa, &b);
}

pub fn encodeRequest(gpa: Allocator, list: *std.ArrayList(u8), token: []const u8, sql: []const u8) Error!void {
    if (token.len > std.math.maxInt(u16) or sql.len > max_frame) return error.Protocol;
    try list.append(gpa, version);
    try list.append(gpa, op_query);
    try putU16(list, gpa, @intCast(token.len));
    try list.appendSlice(gpa, token);
    try putU32(list, gpa, @intCast(sql.len));
    try list.appendSlice(gpa, sql);
}

pub const Request = struct {
    gpa: Allocator,
    token: []u8,
    sql: []u8,

    pub fn deinit(self: *Request) void {
        self.gpa.free(self.token);
        self.gpa.free(self.sql);
    }
};

pub fn readRequest(gpa: Allocator, fd: c_int) Error!Request {
    var head: [4]u8 = undefined;
    try readAll(fd, &head);
    if (head[0] != version or head[1] != op_query) return error.Protocol;
    const tl = std.mem.readInt(u16, head[2..4], .big);
    const token = try gpa.alloc(u8, tl);
    errdefer gpa.free(token);
    try readAll(fd, token);
    var sl_buf: [4]u8 = undefined;
    try readAll(fd, &sl_buf);
    const sl = std.mem.readInt(u32, &sl_buf, .big);
    if (sl > max_frame) return error.Protocol;
    const sql = try gpa.alloc(u8, sl);
    errdefer gpa.free(sql);
    try readAll(fd, sql);
    return .{ .gpa = gpa, .token = token, .sql = sql };
}

pub fn encodeOk(gpa: Allocator, list: *std.ArrayList(u8), ncols: usize, nrows: usize, cells: anytype) Error!void {
    try list.append(gpa, status_ok);
    try putU32(list, gpa, @intCast(ncols));
    try putU32(list, gpa, @intCast(nrows));
    var i: usize = 0;
    while (i < ncols * nrows) : (i += 1) {
        const cell = cells.at(i);
        if (cell) |s| {
            if (s.len > max_frame) return error.Protocol;
            try putU32(list, gpa, @intCast(s.len));
            try list.appendSlice(gpa, s);
        } else {
            try putU32(list, gpa, std.math.maxInt(u32));
        }
    }
}

pub fn encodeErr(gpa: Allocator, list: *std.ArrayList(u8), msg: []const u8) Error!void {
    try list.append(gpa, status_err);
    const m = msg[0..@min(msg.len, 4096)];
    try putU32(list, gpa, @intCast(m.len));
    try list.appendSlice(gpa, m);
}

pub const Response = union(enum) {
    rows: Rows,
    err: []u8,
};

pub fn readResponse(gpa: Allocator, fd: c_int) Error!Response {
    var st: [1]u8 = undefined;
    try readAll(fd, &st);
    var b4: [4]u8 = undefined;
    if (st[0] == status_err) {
        try readAll(fd, &b4);
        const n = std.mem.readInt(u32, &b4, .big);
        if (n > max_frame) return error.Protocol;
        const msg = try gpa.alloc(u8, n);
        errdefer gpa.free(msg);
        try readAll(fd, msg);
        return .{ .err = msg };
    }
    if (st[0] != status_ok) return error.Protocol;
    try readAll(fd, &b4);
    const ncols: usize = std.mem.readInt(u32, &b4, .big);
    try readAll(fd, &b4);
    const nrows: usize = std.mem.readInt(u32, &b4, .big);
    const total = ncols * nrows;
    if (total > max_frame) return error.Protocol;
    var rows = Rows{ .gpa = gpa, .ncols = ncols, .nrows = nrows };
    errdefer rows.deinit();
    rows.cells = try gpa.alloc(?[]u8, total);
    @memset(rows.cells, null);
    for (rows.cells) |*slot| {
        try readAll(fd, &b4);
        const n = std.mem.readInt(u32, &b4, .big);
        if (n == std.math.maxInt(u32)) continue;
        if (n > max_frame) return error.Protocol;
        const s = try gpa.alloc(u8, n);
        errdefer gpa.free(s);
        try readAll(fd, s);
        slot.* = s;
    }
    return .{ .rows = rows };
}

pub fn connectTcp(host_ip: [4]u8, port: u16) Error!c_int {
    const fd = c.socket(c.AF_INET, c.SOCK_STREAM, 0);
    if (fd < 0) return error.IoFailed;
    errdefer _ = c.close(fd);
    var addr = std.mem.zeroes(c.struct_sockaddr_in);
    addr.sin_family = c.AF_INET;
    addr.sin_port = std.mem.nativeToBig(u16, port);
    @memcpy(std.mem.asBytes(&addr.sin_addr)[0..4], &host_ip);
    if (c.connect(fd, @ptrCast(&addr), @sizeOf(c.struct_sockaddr_in)) != 0) return error.IoFailed;
    return fd;
}

test "khung request/response đi qua socket thật" {
    const gpa = std.testing.allocator;
    var fds: [2]c_int = undefined;
    try std.testing.expect(c.socketpair(c.AF_UNIX, c.SOCK_STREAM, 0, &fds) == 0);
    defer _ = c.close(fds[0]);
    defer _ = c.close(fds[1]);

    var req: std.ArrayList(u8) = .empty;
    defer req.deinit(gpa);
    try encodeRequest(gpa, &req, "tok", "SELECT 1");
    try writeAll(fds[0], req.items);

    var got = try readRequest(gpa, fds[1]);
    defer got.deinit();
    try std.testing.expectEqualStrings("tok", got.token);
    try std.testing.expectEqualStrings("SELECT 1", got.sql);

    const Cells = struct {
        vals: []const ?[]const u8,
        fn at(self: @This(), i: usize) ?[]const u8 {
            return self.vals[i];
        }
    };
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(gpa);
    const cells = Cells{ .vals = &.{ "a", null, "xyz", "" } };
    try encodeOk(gpa, &out, 2, 2, cells);
    try writeAll(fds[1], out.items);

    var resp = try readResponse(gpa, fds[0]);
    defer switch (resp) {
        .rows => |*r| r.deinit(),
        .err => |m| gpa.free(m),
    };
    const rows = switch (resp) {
        .rows => |r| r,
        .err => return error.RemoteFailed,
    };
    try std.testing.expectEqual(@as(usize, 2), rows.ncols);
    try std.testing.expectEqualStrings("a", rows.at(0, 0).?);
    try std.testing.expect(rows.at(1, 0) == null);
    try std.testing.expectEqualStrings("xyz", rows.at(0, 1).?);
    try std.testing.expectEqualStrings("", rows.at(1, 1).?);
}

test "phản hồi lỗi được giữ nguyên nội dung" {
    const gpa = std.testing.allocator;
    var fds: [2]c_int = undefined;
    try std.testing.expect(c.socketpair(c.AF_UNIX, c.SOCK_STREAM, 0, &fds) == 0);
    defer _ = c.close(fds[0]);
    defer _ = c.close(fds[1]);
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(gpa);
    try encodeErr(gpa, &out, "Parser Error: lỗi cú pháp");
    try writeAll(fds[1], out.items);
    var resp = try readResponse(gpa, fds[0]);
    defer switch (resp) {
        .rows => |*r| r.deinit(),
        .err => |m| gpa.free(m),
    };
    try std.testing.expectEqualStrings("Parser Error: lỗi cú pháp", resp.err);
}
