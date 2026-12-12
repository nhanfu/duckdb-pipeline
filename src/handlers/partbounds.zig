const std = @import("std");
const c = @import("c");
const pgerr = @import("../common/pgerr.zig");
const partmanager = @import("../common/partmanager.zig");
const pghash = @import("../common/pghash.zig");

pub const mark: u8 = 0x01;
const rec: u8 = 0x1e;
const fld: u8 = 0x1f;

pub const End = union(enum) { min, max, value: []const u8 };

pub const Bound = union(enum) {
    default,
    list: struct { nulls: bool, values: []const []const u8 },
    range: struct { lo: End, hi: End },
    hash: struct { modulus: u64, remainder: u64 },
};

pub const Leaf = struct { oid: []const u8, name: []const u8, scan: bool, bound: Bound };

pub const Table = struct {
    oid: []const u8,
    name: []const u8,
    strategy: u8,
    key: []const u8,
    pg_type: []const u8,
    leaves: []Leaf,

    pub fn defaultLeaf(self: *const Table) ?*const Leaf {
        for (self.leaves) |*l| if (l.bound == .default) return l;
        return null;
    }

    pub fn leaf(self: *const Table, name: []const u8) ?*const Leaf {
        for (self.leaves) |*l| if (std.mem.eql(u8, l.name, name)) return l;
        return null;
    }
};

pub const Desc = struct {
    tables: []Table = &.{},

    pub fn find(self: Desc, name: []const u8) ?*const Table {
        for (self.tables) |*t| if (std.ascii.eqlIgnoreCase(t.name, name)) return t;
        return null;
    }

    pub fn leafOwner(self: Desc, name: []const u8) ?*const Table {
        for (self.tables) |*t| if (t.leaf(name) != null) return t;
        return null;
    }
};

pub const Split = struct { desc: ?[]const u8, rest: []const u8 };

pub fn split(payload: []const u8) Split {
    if (payload.len == 0 or payload[0] != mark) return .{ .desc = null, .rest = payload };
    const end = std.mem.indexOfScalarPos(u8, payload, 1, mark) orelse return .{ .desc = null, .rest = payload };
    return .{ .desc = payload[1..end], .rest = payload[end + 1 ..] };
}

fn rangeEnd(f: []const u8) !End {
    if (std.mem.eql(u8, f, "m")) return .min;
    if (std.mem.eql(u8, f, "M")) return .max;
    if (f.len > 0 and f[0] == 'v') return .{ .value = f[1..] };
    return error.BadDesc;
}

pub fn parse(a: std.mem.Allocator, text: []const u8) !Desc {
    var tables: std.ArrayList(Table) = .empty;
    var leaves: std.ArrayList(Leaf) = .empty;
    var recs = std.mem.splitScalar(u8, text, rec);
    while (recs.next()) |r| {
        if (r.len == 0) continue;
        var fields: std.ArrayList([]const u8) = .empty;
        var it = std.mem.splitScalar(u8, r, fld);
        while (it.next()) |f| try fields.append(a, f);
        const fs = fields.items;
        if (std.mem.eql(u8, fs[0], "T")) {
            if (fs.len != 6 or fs[3].len != 1) return error.BadDesc;
            if (tables.items.len > 0) tables.items[tables.items.len - 1].leaves = try leaves.toOwnedSlice(a);
            try tables.append(a, .{ .oid = fs[1], .name = fs[2], .strategy = fs[3][0], .key = fs[4], .pg_type = fs[5], .leaves = &.{} });
            continue;
        }
        if (!std.mem.eql(u8, fs[0], "P") or fs.len < 5 or tables.items.len == 0) return error.BadDesc;
        if (!partmanager.validKey(fs[2])) return error.BadDesc;
        const kind = fs[4];
        const bound: Bound = if (std.mem.eql(u8, kind, "D"))
            .default
        else if (std.mem.eql(u8, kind, "L")) blk: {
            var vals: std.ArrayList([]const u8) = .empty;
            var nulls = false;
            for (fs[5..]) |v| {
                if (std.mem.eql(u8, v, "N")) {
                    nulls = true;
                } else if (v.len > 0 and v[0] == 'v') {
                    try vals.append(a, v[1..]);
                } else return error.BadDesc;
            }
            break :blk .{ .list = .{ .nulls = nulls, .values = vals.items } };
        } else if (std.mem.eql(u8, kind, "R")) blk: {
            if (fs.len != 7) return error.BadDesc;
            break :blk .{ .range = .{ .lo = try rangeEnd(fs[5]), .hi = try rangeEnd(fs[6]) } };
        } else if (std.mem.eql(u8, kind, "H")) blk: {
            if (fs.len != 7) return error.BadDesc;
            break :blk .{ .hash = .{ .modulus = try std.fmt.parseInt(u64, fs[5], 10), .remainder = try std.fmt.parseInt(u64, fs[6], 10) } };
        } else return error.BadDesc;
        try leaves.append(a, .{ .oid = fs[1], .name = fs[2], .scan = std.mem.eql(u8, fs[3], "1"), .bound = bound });
    }
    if (tables.items.len > 0) tables.items[tables.items.len - 1].leaves = try leaves.toOwnedSlice(a);
    return .{ .tables = tables.items };
}

fn literal(q: *std.ArrayList(u8), a: std.mem.Allocator, v: []const u8, ty: []const u8) !void {
    if (std.ascii.eqlIgnoreCase(ty, "BLOB") and std.mem.startsWith(u8, v, "\\x")) {
        for (v[2..]) |ch| if (!std.ascii.isHex(ch)) return error.BadDesc;
        return q.print(a, "from_hex('{s}')", .{v[2..]});
    }
    try q.appendSlice(a, "CAST('");
    for (v) |ch| {
        if (ch == '\'') try q.append(a, '\'');
        try q.append(a, ch);
    }
    try q.print(a, "' AS {s})", .{ty});
}

fn hashFn(pg_type: []const u8) ?[]const u8 {
    const int4 = [_][]const u8{ "smallint", "integer" };
    for (int4) |t| if (std.mem.eql(u8, pg_type, t)) return pghash.int4_name;
    if (std.mem.eql(u8, pg_type, "bigint")) return pghash.int8_name;
    if (std.mem.eql(u8, pg_type, "text") or std.mem.startsWith(u8, pg_type, "character varying")) return pghash.text_name;
    return null;
}

pub fn hashSupported(t: *const Table) bool {
    return t.strategy != 'h' or hashFn(t.pg_type) != null;
}

pub fn routeExpr(a: std.mem.Allocator, t: *const Table, col: []const u8, ty: []const u8) ![]const u8 {
    var q: std.ArrayList(u8) = .empty;
    try q.appendSlice(a, "(CASE");
    var any = false;
    for (t.leaves) |l| {
        switch (l.bound) {
            .default => continue,
            .list => |li| {
                if (li.values.len == 0 and !li.nulls) continue;
                try q.appendSlice(a, " WHEN ");
                if (li.values.len > 0) {
                    try q.print(a, "{s} IN (", .{col});
                    for (li.values, 0..) |v, i| {
                        if (i > 0) try q.appendSlice(a, ", ");
                        try literal(&q, a, v, ty);
                    }
                    try q.append(a, ')');
                }
                if (li.nulls) try q.print(a, "{s}{s} IS NULL", .{ if (li.values.len > 0) " OR " else "", col });
            },
            .range => |r| {
                try q.print(a, " WHEN {s} IS NOT NULL", .{col});
                switch (r.lo) {
                    .min => {},
                    .max => try q.appendSlice(a, " AND false"),
                    .value => |v| {
                        try q.print(a, " AND {s} >= ", .{col});
                        try literal(&q, a, v, ty);
                    },
                }
                switch (r.hi) {
                    .max => {},
                    .min => try q.appendSlice(a, " AND false"),
                    .value => |v| {
                        try q.print(a, " AND {s} < ", .{col});
                        try literal(&q, a, v, ty);
                    },
                }
            },
            .hash => |h| {
                const f = hashFn(t.pg_type) orelse return error.HashType;
                try q.print(a, " WHEN {s}({s}) % {d} = {d}", .{ f, col, h.modulus, h.remainder });
            },
        }
        try q.print(a, " THEN '{s}'", .{l.name});
        any = true;
    }
    if (t.defaultLeaf()) |d| {
        if (!any) return std.fmt.allocPrint(a, "'{s}'", .{d.name});
        try q.print(a, " ELSE '{s}'", .{d.name});
    } else if (!any) return "CAST(NULL AS VARCHAR)";
    try q.appendSlice(a, " END)");
    return q.items;
}

pub const Route = struct {
    table: []const u8,
    key: []const u8,
    native: ?*const Table = null,
    key_type: []const u8 = "VARCHAR",

    pub fn expr(self: Route, a: std.mem.Allocator, col: []const u8) ![]const u8 {
        const t = self.native orelse return std.fmt.allocPrint(a, "CAST({s} AS VARCHAR)", .{col});
        return routeExpr(a, t, col, self.key_type);
    }

    pub fn check(self: Route, a: std.mem.Allocator) ?[]const u8 {
        const t = self.native orelse return null;
        if (!hashSupported(t)) return pgerr.make(a, pgerr.feature_not_supported, std.fmt.allocPrint(a, "duck: HASH partitioning of \"{s}\" by a column of type {s} is not supported; use smallint, integer, bigint, text or varchar", .{ t.name, t.pg_type }) catch "duck: unsupported HASH partition key type", null);
        return null;
    }

    pub fn failing(self: Route, conn: c.duckdb_connection, a: std.mem.Allocator, from: []const u8, col: []const u8) ?[]const u8 {
        const e = self.expr(a, col) catch return "partition: out of memory";
        return self.failingWhere(conn, a, from, col, e);
    }

    pub fn failingWhere(self: Route, conn: c.duckdb_connection, a: std.mem.Allocator, from: []const u8, col: []const u8, routed: []const u8) ?[]const u8 {
        const q = std.fmt.allocPrintSentinel(a, "SELECT CAST({s} AS VARCHAR) FROM {s} WHERE {s} IS NULL LIMIT 1", .{ col, from, routed }, 0) catch return "partition: out of memory";
        var r: c.duckdb_result = undefined;
        defer c.duckdb_destroy_result(&r);
        if (c.duckdb_query(conn, q.ptr, &r) != c.DuckDBSuccess) return std.fmt.allocPrint(a, "partition: cannot route the rows: {s}", .{std.mem.span(c.duckdb_result_error(&r))}) catch "partition: cannot route the rows";
        if (c.duckdb_row_count(&r) == 0) return null;
        if (c.duckdb_value_is_null(&r, 0, 0)) return pgerr.noPartition(a, self.table, self.key, null);
        const v = c.duckdb_value_varchar(&r, 0, 0);
        defer c.duckdb_free(v);
        return pgerr.noPartition(a, self.table, self.key, a.dupe(u8, std.mem.span(v)) catch "?");
    }
};

pub const RouteResult = union(enum) { ok: Route, err: []const u8 };

pub fn routeFor(a: std.mem.Allocator, desc: ?[]const u8, table: []const u8, key: []const u8, key_type: []const u8) RouteResult {
    const text = desc orelse return .{ .ok = .{ .table = table, .key = key, .key_type = key_type } };
    const d = parse(a, text) catch return .{ .err = "partition: invalid partition descriptor" };
    const t = d.find(table) orelse return .{ .ok = .{ .table = table, .key = key, .key_type = key_type } };
    if (!std.ascii.eqlIgnoreCase(t.key, key)) return .{ .err = std.fmt.allocPrint(a, "partition: table {s} is partitioned by {s} in Postgres but by {s} in duck.databases_file", .{ table, t.key, key }) catch "partition: partition key mismatch" };
    const r: Route = .{ .table = t.name, .key = t.key, .native = t, .key_type = key_type };
    if (r.check(a)) |e| return .{ .err = e };
    return .{ .ok = r };
}
