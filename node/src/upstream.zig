//! Talks to the primary (or a relay) over libpq: the log key and the log records.
const std = @import("std");
const c = @import("pqc");
const record = @import("record.zig");

const gpa = std.heap.c_allocator;

pub const Error = error{ Connect, Query, BadReply, OutOfMemory, BadManifest };

pub const Conn = struct {
    pg: *c.PGconn,

    pub fn open(conninfo: [:0]const u8) Error!Conn {
        const pg = c.PQconnectdb(conninfo.ptr) orelse return error.Connect;
        if (c.PQstatus(pg) != c.CONNECTION_OK) {
            std.debug.print("duck-node: cannot connect to the upstream: {s}", .{std.mem.span(c.PQerrorMessage(pg))});
            c.PQfinish(pg);
            return error.Connect;
        }
        return .{ .pg = pg };
    }

    pub fn close(self: Conn) void {
        c.PQfinish(self.pg);
    }

    /// The primary's log key as hex (the value of duck.encryption_key).
    pub fn keyHex(self: Conn, a: std.mem.Allocator) Error![]u8 {
        const res = c.PQexec(self.pg, "SELECT k FROM duck.encryption_key") orelse return error.Query;
        defer c.PQclear(res);
        if (c.PQresultStatus(res) != c.PGRES_TUPLES_OK or c.PQntuples(res) != 1) return error.Query;
        const v = std.mem.span(c.PQgetvalue(res, 0, 0));
        return a.dupe(u8, v) catch error.OutOfMemory;
    }
};

/// One answer of duck.log_read: the status byte, the upstream's flushed position, and the bytes
/// of records from the requested position.
pub const Chunk = struct {
    status: u8,
    flushed: u64,
    records: []const u8,
};

/// Asks for the records from `from`. The status is 0 (records follow) or 1 (the upstream does not
/// hold this position: a new snapshot is needed) or 2 (a relay has not received it yet).
pub fn logRead(conn: Conn, a: std.mem.Allocator, from: u64, max: u32, name: [:0]const u8) Error!Chunk {
    const p_from = std.fmt.allocPrintSentinel(a, "{d}", .{from}, 0) catch return error.OutOfMemory;
    const p_max = std.fmt.allocPrintSentinel(a, "{d}", .{max}, 0) catch return error.OutOfMemory;
    const params = [_][*c]const u8{ p_from.ptr, p_max.ptr, "0", "0", "0", "0", name.ptr };
    const sql = "SELECT duck.log_read($1::bigint, $2::int, $3::int, $4::bigint, $5::bigint, $6::bigint, $7)";
    const res = c.PQexecParams(conn.pg, sql, 7, null, &params, null, null, 1) orelse return error.Query;
    defer c.PQclear(res);
    if (c.PQresultStatus(res) != c.PGRES_TUPLES_OK or c.PQntuples(res) != 1) {
        std.debug.print("duck-node: log read failed: {s}", .{std.mem.span(c.PQresultErrorMessage(res))});
        return error.Query;
    }
    const n: usize = @intCast(c.PQgetlength(res, 0, 0));
    const p: [*]const u8 = @ptrCast(c.PQgetvalue(res, 0, 0));
    const bytes = try copyOut(a, p[0..n]);
    return parseChunk(bytes);
}

/// Runs a query with text parameters that returns one bytea or text value and copies it out.
pub fn queryBytes(conn: Conn, a: std.mem.Allocator, sql: [:0]const u8, params: []const [:0]const u8) Error![]u8 {
    var ptrs: [8][*c]const u8 = undefined;
    for (params, 0..) |p, i| ptrs[i] = p.ptr;
    const res = c.PQexecParams(conn.pg, sql.ptr, @intCast(params.len), null, &ptrs, null, null, 1) orelse return error.Query;
    defer c.PQclear(res);
    if (c.PQresultStatus(res) != c.PGRES_TUPLES_OK or c.PQntuples(res) != 1) {
        std.debug.print("duck-node: upstream query failed: {s}", .{std.mem.span(c.PQresultErrorMessage(res))});
        return error.Query;
    }
    const n: usize = @intCast(c.PQgetlength(res, 0, 0));
    const p: [*]const u8 = @ptrCast(c.PQgetvalue(res, 0, 0));
    return copyOut(a, p[0..n]);
}

fn copyOut(a: std.mem.Allocator, b: []const u8) Error![]u8 {
    return a.dupe(u8, b) catch error.OutOfMemory;
}

pub fn parseChunk(bytes: []const u8) Error!Chunk {
    if (bytes.len < 9) return error.BadReply;
    return .{
        .status = bytes[0],
        .flushed = std.mem.readInt(u64, bytes[1..9], .little),
        .records = bytes[9..],
    };
}

test "a reply has a status byte, the flushed position, then records" {
    var buf: [9 + 3]u8 = undefined;
    buf[0] = 0;
    std.mem.writeInt(u64, buf[1..9], 42, .little);
    @memcpy(buf[9..12], "abc");
    const ch = try parseChunk(&buf);
    try std.testing.expectEqual(@as(u8, 0), ch.status);
    try std.testing.expectEqual(@as(u64, 42), ch.flushed);
    try std.testing.expectEqualStrings("abc", ch.records);
}

test "a short reply is refused" {
    try std.testing.expectError(error.BadReply, parseChunk("short"));
}

test {
    _ = record;
}
