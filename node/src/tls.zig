//! TLS for the read endpoint, through OpenSSL. The server presents a certificate and key from
//! the node's configuration; the client side is used by tests.
const std = @import("std");
const s = @import("sslc");

pub const Error = error{ Init, Cert, Key, Handshake, Io, OutOfMemory };

fn zdup(text: []const u8) ![:0]u8 {
    const z = try std.heap.c_allocator.allocSentinel(u8, text.len, 0);
    @memcpy(z[0..text.len], text);
    return z;
}

pub const Server = struct {
    ctx: *s.SSL_CTX,

    /// `client_ca`, when set, makes a client certificate mandatory and signed by that CA.
    pub fn init(cert_path: []const u8, key_path: []const u8, client_ca: []const u8) Error!Server {
        const ctx = s.SSL_CTX_new(s.TLS_server_method()) orelse return error.Init;
        errdefer s.SSL_CTX_free(ctx);
        _ = s.SSL_CTX_set_min_proto_version(ctx, s.TLS1_2_VERSION);
        if (client_ca.len > 0) {
            const caz = zdup(client_ca) catch return error.OutOfMemory;
            defer std.heap.c_allocator.free(caz);
            if (s.SSL_CTX_load_verify_locations(ctx, caz.ptr, null) != 1) return error.Cert;
            s.SSL_CTX_set_verify(ctx, s.SSL_VERIFY_PEER | s.SSL_VERIFY_FAIL_IF_NO_PEER_CERT, null);
        }
        const cz = zdup(cert_path) catch return error.OutOfMemory;
        defer std.heap.c_allocator.free(cz);
        const kz = zdup(key_path) catch return error.OutOfMemory;
        defer std.heap.c_allocator.free(kz);
        if (s.SSL_CTX_use_certificate_chain_file(ctx, cz.ptr) != 1) return error.Cert;
        if (s.SSL_CTX_use_PrivateKey_file(ctx, kz.ptr, s.SSL_FILETYPE_PEM) != 1) return error.Key;
        if (s.SSL_CTX_check_private_key(ctx) != 1) return error.Key;
        return .{ .ctx = ctx };
    }

    pub fn deinit(self: *Server) void {
        s.SSL_CTX_free(self.ctx);
    }

    /// Runs the server side of the handshake on a connected socket.
    pub fn accept(self: Server, fd: c_int) Error!*s.SSL {
        const ssl = s.SSL_new(self.ctx) orelse return error.Init;
        errdefer s.SSL_free(ssl);
        if (s.SSL_set_fd(ssl, fd) != 1) return error.Io;
        if (s.SSL_accept(ssl) != 1) return error.Handshake;
        return ssl;
    }
};

pub const ClientIdentity = struct { cert: []const u8, key: []const u8 };

pub fn connect(fd: c_int, trust_path: []const u8, host: []const u8, identity: ?ClientIdentity) Error!*s.SSL {
    const ctx = s.SSL_CTX_new(s.TLS_client_method()) orelse return error.Init;
    defer s.SSL_CTX_free(ctx);
    _ = s.SSL_CTX_set_min_proto_version(ctx, s.TLS1_2_VERSION);
    const tz = zdup(trust_path) catch return error.OutOfMemory;
    defer std.heap.c_allocator.free(tz);
    if (s.SSL_CTX_load_verify_locations(ctx, tz.ptr, null) != 1) return error.Cert;
    if (identity) |id| {
        const cz = zdup(id.cert) catch return error.OutOfMemory;
        defer std.heap.c_allocator.free(cz);
        const kz = zdup(id.key) catch return error.OutOfMemory;
        defer std.heap.c_allocator.free(kz);
        if (s.SSL_CTX_use_certificate_chain_file(ctx, cz.ptr) != 1) return error.Cert;
        if (s.SSL_CTX_use_PrivateKey_file(ctx, kz.ptr, s.SSL_FILETYPE_PEM) != 1) return error.Key;
    }
    s.SSL_CTX_set_verify(ctx, s.SSL_VERIFY_PEER, null);
    const ssl = s.SSL_new(ctx) orelse return error.Init;
    errdefer s.SSL_free(ssl);
    const hz = zdup(host) catch return error.OutOfMemory;
    defer std.heap.c_allocator.free(hz);
    if (s.SSL_set1_host(ssl, hz.ptr) != 1) return error.Init;
    if (s.SSL_set_fd(ssl, fd) != 1) return error.Io;
    if (s.SSL_connect(ssl) != 1) return error.Handshake;
    return ssl;
}

pub fn read(ssl: *s.SSL, dst: []u8) isize {
    return s.SSL_read(ssl, dst.ptr, @intCast(dst.len));
}

pub fn write(ssl: *s.SSL, src: []const u8) isize {
    return s.SSL_write(ssl, src.ptr, @intCast(src.len));
}

pub fn free(ssl: *s.SSL) void {
    _ = s.SSL_shutdown(ssl);
    s.SSL_free(ssl);
}

test "the server loads the test certificate and key" {
    var srv = try Server.init("src/fixtures/tls/test-cert.pem", "src/fixtures/tls/test-key.pem", "");
    defer srv.deinit();
}

test "a missing certificate is refused" {
    try std.testing.expectError(error.Cert, Server.init("src/fixtures/tls/none.pem", "src/fixtures/tls/test-key.pem", ""));
}

pub const Ssl = s.SSL;

/// A connection that reads and writes exact byte counts, over TLS when `ssl` is set and over the
/// plain socket otherwise. Used by the endpoint and its tests.
pub const Link = struct {
    fd: c_int,
    ssl: ?*Ssl = null,

    pub fn readExact(self: Link, dst: []u8) !void {
        var off: usize = 0;
        while (off < dst.len) {
            const n: isize = if (self.ssl) |ssl| read(ssl, dst[off..]) else std.c.read(self.fd, dst[off..].ptr, dst.len - off);
            if (n <= 0) return error.Closed;
            off += @intCast(n);
        }
    }

    pub fn writeAll(self: Link, bytes: []const u8) !void {
        var off: usize = 0;
        while (off < bytes.len) {
            const n: isize = if (self.ssl) |ssl| write(ssl, bytes[off..]) else std.c.write(self.fd, bytes[off..].ptr, bytes.len - off);
            if (n <= 0) return error.Closed;
            off += @intCast(n);
        }
    }

    pub fn takeByte(self: Link) !u8 {
        var b: [1]u8 = undefined;
        try self.readExact(&b);
        return b[0];
    }

    pub fn takeU32(self: Link) !u32 {
        var b: [4]u8 = undefined;
        try self.readExact(&b);
        return std.mem.readInt(u32, &b, .big);
    }

    pub fn take(self: Link, a: std.mem.Allocator, n: usize) ![]u8 {
        const b = try a.alloc(u8, n);
        try self.readExact(b);
        return b;
    }
};
