const std = @import("std");

/// Settings of one read node, as read from duck-node.conf. Unknown keys are an error, so a
/// typo cannot silently leave a setting off.
pub const Config = struct {
    read_listen_host: []const u8 = "127.0.0.1",
    read_listen_port: u16 = 6543,
    read_listen_unix: []const u8 = "",
    read_token_file: []const u8 = "",
    read_max_connections: u32 = 64,
    read_idle_timeout_s: u32 = 300,
    read_tls_cert: []const u8 = "",
    read_tls_key: []const u8 = "",
    read_client_ca: []const u8 = "",
    read_unix: []const u8 = "",
    upstream: []const u8 = "",
    data_file: []const u8 = "",
};

pub const ParseError = error{ BadLine, UnknownKey, BadValue, MissingValue, TlsHalfSet, ClientCaWithoutTls };

/// Parses `key = 'value'` lines. `#` starts a comment; blank lines are skipped. A value may be
/// quoted with single quotes or left bare. Values are slices of `text`.
pub fn parse(text: []const u8) ParseError!Config {
    var cfg: Config = .{};
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |raw| {
        const no_comment = if (std.mem.indexOfScalar(u8, raw, '#')) |i| raw[0..i] else raw;
        const line = std.mem.trim(u8, no_comment, " \t\r");
        if (line.len == 0) continue;
        const eq = std.mem.indexOfScalar(u8, line, '=') orelse return error.BadLine;
        const key = std.mem.trim(u8, line[0..eq], " \t");
        var val = std.mem.trim(u8, line[eq + 1 ..], " \t");
        if (val.len >= 2 and val[0] == '\'' and val[val.len - 1] == '\'') {
            val = val[1 .. val.len - 1];
        }
        try setKey(&cfg, key, val);
    }
    if ((cfg.read_tls_cert.len == 0) != (cfg.read_tls_key.len == 0)) return error.TlsHalfSet;
    if (cfg.read_client_ca.len > 0 and cfg.read_tls_cert.len == 0) return error.ClientCaWithoutTls;
    if (cfg.read_max_connections == 0) return error.BadValue;
    return cfg;
}

fn setKey(cfg: *Config, key: []const u8, val: []const u8) ParseError!void {
    if (std.mem.eql(u8, key, "duck.read_listen_host")) {
        cfg.read_listen_host = val;
    } else if (std.mem.eql(u8, key, "duck.read_listen_port")) {
        cfg.read_listen_port = std.fmt.parseInt(u16, val, 10) catch return error.BadValue;
    } else if (std.mem.eql(u8, key, "duck.read_listen_unix")) {
        cfg.read_listen_unix = val;
    } else if (std.mem.eql(u8, key, "duck.read_token_file")) {
        cfg.read_token_file = val;
    } else if (std.mem.eql(u8, key, "duck.read_max_connections")) {
        cfg.read_max_connections = std.fmt.parseInt(u32, val, 10) catch return error.BadValue;
    } else if (std.mem.eql(u8, key, "duck.read_idle_timeout_s")) {
        cfg.read_idle_timeout_s = std.fmt.parseInt(u32, val, 10) catch return error.BadValue;
    } else if (std.mem.eql(u8, key, "duck.read_tls_cert")) {
        cfg.read_tls_cert = val;
    } else if (std.mem.eql(u8, key, "duck.read_tls_key")) {
        cfg.read_tls_key = val;
    } else if (std.mem.eql(u8, key, "duck.read_client_ca")) {
        cfg.read_client_ca = val;
    } else if (std.mem.eql(u8, key, "duck.read_unix")) {
        cfg.read_unix = val;
    } else if (std.mem.eql(u8, key, "duck.upstream")) {
        cfg.upstream = val;
    } else if (std.mem.eql(u8, key, "duck.data_file")) {
        cfg.data_file = val;
    } else {
        return error.UnknownKey;
    }
}

test "example config parses" {
    const cfg = try parse(
        \\# comment
        \\duck.read_listen_host = '0.0.0.0'
        \\duck.read_listen_port = 6543
        \\duck.read_max_connections = 64
        \\duck.read_tls_cert = '/etc/duck/cert.pem'
        \\duck.read_tls_key = '/etc/duck/key.pem'
    );
    try std.testing.expectEqualStrings("0.0.0.0", cfg.read_listen_host);
    try std.testing.expectEqual(@as(u16, 6543), cfg.read_listen_port);
    try std.testing.expectEqual(@as(u32, 64), cfg.read_max_connections);
}

test "an unknown key is an error" {
    try std.testing.expectError(error.UnknownKey, parse("duck.read_prot = 6543\n"));
}

test "a bad port is an error" {
    try std.testing.expectError(error.BadValue, parse("duck.read_listen_port = 70000\n"));
}

test "a line without = is an error" {
    try std.testing.expectError(error.BadLine, parse("duck.read_listen_port 6543\n"));
}

test "TLS needs both the certificate and the key" {
    try std.testing.expectError(error.TlsHalfSet, parse("duck.read_tls_cert = '/x'\n"));
}

test "zero connections is an error" {
    try std.testing.expectError(error.BadValue, parse("duck.read_max_connections = 0\n"));
}
