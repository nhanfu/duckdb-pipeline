const std = @import("std");
const c = @import("c");
const Allocator = std.mem.Allocator;

pub const version: u8 = 1;
pub const op_query: u8 = 1;
pub const op_stream: u8 = 2;
pub const op_append: u8 = 3;
pub const op_append_upsert: u8 = 4;
pub const op_append_stream: u8 = 5;
pub const op_append_stream_upsert: u8 = 6;
pub const op_txn: u8 = 7;
pub const frame_rows: u8 = 'R';
pub const frame_batch: u8 = 'B';
pub const frame_end: u8 = 'C';
pub const frame_err: u8 = 'E';
pub const oid_bool: u32 = 16;
pub const stream_batch_bytes: usize = 64 << 10;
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
    return encodeOpRequest(gpa, list, op_query, token, sql);
}

pub fn encodeOpRequest(gpa: Allocator, list: *std.ArrayList(u8), op: u8, token: []const u8, sql: []const u8) Error!void {
    if (token.len > std.math.maxInt(u16) or sql.len > max_frame) return error.Protocol;
    try list.append(gpa, version);
    try list.append(gpa, op);
    try putU16(list, gpa, @intCast(token.len));
    try list.appendSlice(gpa, token);
    try putU32(list, gpa, @intCast(sql.len));
    try list.appendSlice(gpa, sql);
}

pub fn encodeStreamRequest(gpa: Allocator, list: *std.ArrayList(u8), token: []const u8, sql: []const u8, oids: []const u32, typmods: []const i32) Error!void {
    if (token.len > std.math.maxInt(u16) or sql.len > max_frame or oids.len != typmods.len or oids.len > std.math.maxInt(u16)) return error.Protocol;
    try list.append(gpa, version);
    try list.append(gpa, op_stream);
    try putU16(list, gpa, @intCast(token.len));
    try list.appendSlice(gpa, token);
    try putU32(list, gpa, @intCast(sql.len));
    try list.appendSlice(gpa, sql);
    try putU16(list, gpa, @intCast(oids.len));
    for (oids, typmods) |o, t| {
        try putU32(list, gpa, o);
        try putU32(list, gpa, @bitCast(t));
    }
}

pub fn encodeAppendRequest(gpa: Allocator, list: *std.ArrayList(u8), token: []const u8, schema: []const u8, table: []const u8, ncols: usize, rows: []const []const ?[]const u8, upsert: bool, kinds: []const u8) Error!void {
    if (token.len > std.math.maxInt(u16) or ncols > std.math.maxInt(u16) or rows.len > std.math.maxInt(u32)) return error.Protocol;
    if (kinds.len != ncols) return error.Protocol;
    const target_len = schema.len + 1 + table.len;
    if (target_len > max_frame) return error.Protocol;
    try list.append(gpa, version);
    try list.append(gpa, if (upsert) op_append_upsert else op_append);
    try putU16(list, gpa, @intCast(token.len));
    try list.appendSlice(gpa, token);
    try putU32(list, gpa, @intCast(target_len));
    try list.appendSlice(gpa, schema);
    try list.append(gpa, 0);
    try list.appendSlice(gpa, table);
    try putU16(list, gpa, @intCast(ncols));
    try list.appendSlice(gpa, kinds);
    try putU32(list, gpa, @intCast(rows.len));
    var body: std.ArrayList(u8) = .empty;
    defer body.deinit(gpa);
    for (rows) |row| {
        if (row.len != ncols) return error.Protocol;
        for (row) |cell| {
            if (cell) |s| {
                if (s.len > max_frame) return error.Protocol;
                try putU32(&body, gpa, @intCast(s.len));
                try body.appendSlice(gpa, s);
            } else {
                try putU32(&body, gpa, std.math.maxInt(u32));
            }
        }
    }
    if (body.items.len > max_frame) return error.Protocol;
    try putU32(list, gpa, @intCast(body.items.len));
    try list.appendSlice(gpa, body.items);
}

pub const Block = struct {
    gpa: Allocator,
    ncols: usize,
    nrows: usize,
    kinds: []u8,
    data: []u8,
    cells: []?[]const u8,

    pub fn deinit(self: *Block) void {
        self.gpa.free(self.cells);
        self.gpa.free(self.data);
        self.gpa.free(self.kinds);
    }

    pub fn at(self: *const Block, col: usize, row: usize) ?[]const u8 {
        return self.cells[row * self.ncols + col];
    }
};

pub const Request = struct {
    gpa: Allocator,
    op: u8,
    token: []u8,
    sql: []u8,
    oids: []u32,
    typmods: []i32,
    block: ?Block = null,
    stream_kinds: []u8 = &.{},
    stream_ncols: usize = 0,

    pub fn deinit(self: *Request) void {
        self.gpa.free(self.token);
        self.gpa.free(self.sql);
        self.gpa.free(self.oids);
        self.gpa.free(self.typmods);
        if (self.block) |*b| b.deinit();
        if (self.stream_kinds.len > 0) self.gpa.free(self.stream_kinds);
    }
};

pub fn isAppendStreamOp(op: u8) bool {
    return op == op_append_stream or op == op_append_stream_upsert;
}

pub fn encodeAppendStreamHeader(gpa: Allocator, list: *std.ArrayList(u8), token: []const u8, schema: []const u8, table: []const u8, ncols: usize, upsert: bool, kinds: []const u8) Error!void {
    if (token.len > std.math.maxInt(u16) or ncols > std.math.maxInt(u16)) return error.Protocol;
    if (kinds.len != ncols) return error.Protocol;
    const target_len = schema.len + 1 + table.len;
    if (target_len > max_frame) return error.Protocol;
    try list.append(gpa, version);
    try list.append(gpa, if (upsert) op_append_stream_upsert else op_append_stream);
    try putU16(list, gpa, @intCast(token.len));
    try list.appendSlice(gpa, token);
    try putU32(list, gpa, @intCast(target_len));
    try list.appendSlice(gpa, schema);
    try list.append(gpa, 0);
    try list.appendSlice(gpa, table);
    try putU16(list, gpa, @intCast(ncols));
    try list.appendSlice(gpa, kinds);
}

/// Mã hóa một chunk dòng (frame `R`): số dòng rồi các ô, cùng cách mã hóa với thân của append.
pub fn encodeRowsFrame(gpa: Allocator, list: *std.ArrayList(u8), ncols: usize, rows: []const []const ?[]const u8) Error!void {
    list.clearRetainingCapacity();
    try putU32(list, gpa, @intCast(rows.len));
    for (rows) |row| {
        if (row.len != ncols) return error.Protocol;
        for (row) |cell| {
            if (cell) |s| {
                if (s.len > max_frame) return error.Protocol;
                try putU32(list, gpa, @intCast(s.len));
                try list.appendSlice(gpa, s);
            } else {
                try putU32(list, gpa, std.math.maxInt(u32));
            }
        }
    }
    if (list.items.len > max_frame) return error.Protocol;
}

/// Giải mã một frame `R` của append stream thành Block; `kinds` và `ncols` lấy từ header.
/// Block nhận quyền sở hữu `payload`.
pub fn decodeRowsFrame(gpa: Allocator, payload: []u8, ncols: usize, kinds: []const u8) Error!Block {
    errdefer gpa.free(payload);
    if (payload.len < 4) return error.Protocol;
    const nrows: usize = std.mem.readInt(u32, payload[0..4], .big);
    const total = ncols * nrows;
    if (total > max_frame) return error.Protocol;
    const owned_kinds = try gpa.dupe(u8, kinds);
    errdefer gpa.free(owned_kinds);
    const cells = try gpa.alloc(?[]const u8, total);
    errdefer gpa.free(cells);
    var pos: usize = 4;
    for (cells) |*slot| {
        if (pos + 4 > payload.len) return error.Protocol;
        const n = std.mem.readInt(u32, payload[pos..][0..4], .big);
        pos += 4;
        if (n == std.math.maxInt(u32)) {
            slot.* = null;
            continue;
        }
        if (n > payload.len - pos) return error.Protocol;
        slot.* = payload[pos .. pos + n];
        pos += n;
    }
    if (pos != payload.len) return error.Protocol;
    return .{ .gpa = gpa, .ncols = ncols, .nrows = nrows, .kinds = owned_kinds, .data = payload, .cells = cells };
}

pub fn readRequest(gpa: Allocator, fd: c_int) Error!Request {
    var head: [4]u8 = undefined;
    try readAll(fd, &head);
    if (head[0] != version or (head[1] != op_query and head[1] != op_stream and head[1] != op_append and head[1] != op_append_upsert and head[1] != op_txn and !isAppendStreamOp(head[1]))) return error.Protocol;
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
    var req = Request{ .gpa = gpa, .op = head[1], .token = token, .sql = sql, .oids = &.{}, .typmods = &.{} };
    errdefer req.deinit();
    if (isAppendStreamOp(head[1])) {
        var nc_buf: [2]u8 = undefined;
        try readAll(fd, &nc_buf);
        const ncols: usize = std.mem.readInt(u16, &nc_buf, .big);
        const kinds = try gpa.alloc(u8, ncols);
        errdefer gpa.free(kinds);
        try readAll(fd, kinds);
        req.stream_kinds = kinds;
        req.stream_ncols = ncols;
        return req;
    }
    if (head[1] == op_append or head[1] == op_append_upsert) {
        var nc_buf: [2]u8 = undefined;
        try readAll(fd, &nc_buf);
        const ncols: usize = std.mem.readInt(u16, &nc_buf, .big);
        const kinds = try gpa.alloc(u8, ncols);
        errdefer gpa.free(kinds);
        try readAll(fd, kinds);
        try readAll(fd, &sl_buf);
        const nrows: usize = std.mem.readInt(u32, &sl_buf, .big);
        const total = ncols * nrows;
        if (total > max_frame) return error.Protocol;
        try readAll(fd, &sl_buf);
        const body_len: usize = std.mem.readInt(u32, &sl_buf, .big);
        if (body_len > max_frame) return error.Protocol;
        const data = try gpa.alloc(u8, body_len);
        errdefer gpa.free(data);
        try readAll(fd, data);
        const cells = try gpa.alloc(?[]const u8, total);
        errdefer gpa.free(cells);
        var pos: usize = 0;
        for (cells) |*slot| {
            if (pos + 4 > data.len) return error.Protocol;
            const n = std.mem.readInt(u32, data[pos..][0..4], .big);
            pos += 4;
            if (n == std.math.maxInt(u32)) {
                slot.* = null;
                continue;
            }
            if (n > data.len - pos) return error.Protocol;
            slot.* = data[pos .. pos + n];
            pos += n;
        }
        if (pos != data.len) return error.Protocol;
        req.block = .{ .gpa = gpa, .ncols = ncols, .nrows = nrows, .kinds = kinds, .data = data, .cells = cells };
    }
    if (head[1] == op_stream) {
        var n_buf: [2]u8 = undefined;
        try readAll(fd, &n_buf);
        const n = std.mem.readInt(u16, &n_buf, .big);
        req.oids = try gpa.alloc(u32, n);
        req.typmods = try gpa.alloc(i32, n);
        for (req.oids, req.typmods) |*o, *t| {
            try readAll(fd, &sl_buf);
            o.* = std.mem.readInt(u32, &sl_buf, .big);
            try readAll(fd, &sl_buf);
            t.* = @bitCast(std.mem.readInt(u32, &sl_buf, .big));
        }
    }
    return req;
}

pub const Frame = struct {
    gpa: Allocator,
    kind: u8,
    payload: []u8,

    pub fn deinit(self: *Frame) void {
        self.gpa.free(self.payload);
    }
};

pub fn writeFrame(fd: c_int, kind: u8, payload: []const u8) Error!void {
    var head: [5]u8 = undefined;
    head[0] = kind;
    std.mem.writeInt(u32, head[1..5], @intCast(payload.len), .big);
    try writeAll(fd, &head);
    try writeAll(fd, payload);
}

pub fn readFrame(gpa: Allocator, fd: c_int) Error!Frame {
    var head: [5]u8 = undefined;
    try readAll(fd, &head);
    const n = std.mem.readInt(u32, head[1..5], .big);
    if (n > max_frame) return error.Protocol;
    const payload = try gpa.alloc(u8, n);
    errdefer gpa.free(payload);
    try readAll(fd, payload);
    return .{ .gpa = gpa, .kind = head[0], .payload = payload };
}

pub fn appendU32(list: *std.ArrayList(u8), gpa: Allocator, v: u32) Error!void {
    try putU32(list, gpa, v);
}

pub fn appendU16(list: *std.ArrayList(u8), gpa: Allocator, v: u16) Error!void {
    try putU16(list, gpa, v);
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

pub const client_io_timeout_s: c_long = 30;

pub fn connectTcp(host_ip: [4]u8, port: u16) Error!c_int {
    const fd = c.socket(c.AF_INET, c.SOCK_STREAM, 0);
    if (fd < 0) return error.IoFailed;
    errdefer _ = c.close(fd);
    var addr = std.mem.zeroes(c.struct_sockaddr_in);
    addr.sin_family = c.AF_INET;
    addr.sin_port = std.mem.nativeToBig(u16, port);
    @memcpy(std.mem.asBytes(&addr.sin_addr)[0..4], &host_ip);
    if (c.connect(fd, @ptrCast(&addr), @sizeOf(c.struct_sockaddr_in)) != 0) return error.IoFailed;
    const tv = c.struct_timeval{ .tv_sec = client_io_timeout_s, .tv_usec = 0 };
    _ = c.setsockopt(fd, c.SOL_SOCKET, c.SO_RCVTIMEO, &tv, @sizeOf(c.struct_timeval));
    _ = c.setsockopt(fd, c.SOL_SOCKET, c.SO_SNDTIMEO, &tv, @sizeOf(c.struct_timeval));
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

test "yêu cầu stream mang OID và typmod, khung batch đọc đúng" {
    const gpa = std.testing.allocator;
    var fds: [2]c_int = undefined;
    try std.testing.expect(c.socketpair(c.AF_UNIX, c.SOCK_STREAM, 0, &fds) == 0);
    defer _ = c.close(fds[0]);
    defer _ = c.close(fds[1]);
    var req: std.ArrayList(u8) = .empty;
    defer req.deinit(gpa);
    try encodeStreamRequest(gpa, &req, "tok", "SELECT 1, 2", &.{ oid_bool, 23 }, &.{ -1, -1 });
    try writeAll(fds[0], req.items);
    var got = try readRequest(gpa, fds[1]);
    defer got.deinit();
    try std.testing.expectEqual(op_stream, got.op);
    try std.testing.expectEqualSlices(u32, &.{ oid_bool, 23 }, got.oids);
    try std.testing.expectEqualSlices(i32, &.{ -1, -1 }, got.typmods);
    try writeFrame(fds[1], frame_batch, "abc");
    var f = try readFrame(gpa, fds[0]);
    defer f.deinit();
    try std.testing.expectEqual(frame_batch, f.kind);
    try std.testing.expectEqualStrings("abc", f.payload);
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
