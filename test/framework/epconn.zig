//! One kept-open connection to a SQL endpoint, for tests that send many statements.
const std = @import("std");
const Io = std.Io;

pub const Result = struct { kind: u8, payload: []const u8 };

pub const Conn = struct {
    io: Io,
    a: std.mem.Allocator,
    stream: Io.net.Stream,
    rbuf: [1 << 16]u8 = undefined,
    wbuf: [1 << 16]u8 = undefined,
    reader: Io.net.Stream.Reader = undefined,
    writer: Io.net.Stream.Writer = undefined,

    pub fn open(io: Io, a: std.mem.Allocator, sock_path: []const u8) !*Conn {
        const ua = try Io.net.UnixAddress.init(sock_path);
        const self = try a.create(Conn);
        self.* = .{ .io = io, .a = a, .stream = try ua.connect(io) };
        self.reader = self.stream.reader(io, &self.rbuf);
        self.writer = self.stream.writer(io, &self.wbuf);
        const first = try self.recv();
        if (first.kind != 'O') return error.Refused;
        return self;
    }

    pub fn close(self: *Conn) void {
        self.send('X', "") catch {};
        self.stream.close(self.io);
    }

    pub fn send(self: *Conn, kind: u8, payload: []const u8) !void {
        var hdr: [5]u8 = undefined;
        hdr[0] = kind;
        std.mem.writeInt(u32, hdr[1..5], @intCast(payload.len), .big);
        try self.writer.interface.writeAll(&hdr);
        try self.writer.interface.writeAll(payload);
        try self.writer.interface.flush();
    }

    pub fn recv(self: *Conn) !Result {
        var hdr: [5]u8 = undefined;
        try self.reader.interface.readSliceAll(&hdr);
        const n = std.mem.readInt(u32, hdr[1..5], .big);
        const payload = try self.a.alloc(u8, n);
        try self.reader.interface.readSliceAll(payload);
        return .{ .kind = hdr[0], .payload = payload };
    }

    /// Runs one statement and returns its last frame ('C' with the tag, or 'E' with the error).
    pub fn exec(self: *Conn, sql: []const u8) !Result {
        try self.send('Q', sql);
        while (true) {
            const f = try self.recv();
            if (f.kind == 'C' or f.kind == 'E') return f;
            self.a.free(f.payload);
        }
    }

    /// Runs a statement that must succeed and returns its tag.
    pub fn ok(self: *Conn, sql: []const u8) ![]const u8 {
        const r = try self.exec(sql);
        if (r.kind != 'C') {
            std.debug.print("endpoint [{s}]: {s}\n", .{ sql, r.payload });
            return error.StatementFailed;
        }
        return r.payload;
    }
};
