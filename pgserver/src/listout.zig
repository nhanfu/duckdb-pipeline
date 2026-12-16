const std = @import("std");
const c = @import("duckc");

const ListEntry = extern struct {
    offset: u64,
    length: u64,
};

const StringT = extern struct {
    len: u32,
    prefix: [4]u8,
    ptr: [*]const u8,
};

const LIST = @as(u32, @intCast(c.DUCKDB_TYPE_LIST));

pub const Cells = struct {
    nrows: usize,
    cells: []?[]const u8,
};

pub fn hasList(stmt: c.duckdb_prepared_statement) bool {
    const n: usize = @intCast(c.duckdb_prepared_statement_column_count(stmt));
    for (0..n) |i| {
        if (@as(u32, @intCast(c.duckdb_prepared_statement_column_type(stmt, @intCast(i)))) == LIST) return true;
    }
    return false;
}

pub fn execute(stmt: c.duckdb_prepared_statement, res: *c.duckdb_result) c.duckdb_state {
    if (hasList(stmt)) return c.duckdb_execute_prepared_streaming(stmt, res);
    return c.duckdb_execute_prepared(stmt, res);
}

fn writeInt(a: std.mem.Allocator, out: *std.ArrayList(u8), v: anytype) !void {
    try out.appendSlice(a, try std.fmt.allocPrint(a, "{d}", .{v}));
}

fn writeDate(a: std.mem.Allocator, out: *std.ArrayList(u8), days: i32) !void {
    const d = c.duckdb_from_date(.{ .days = days });
    try out.appendSlice(a, try std.fmt.allocPrint(a, "{d:0>4}-{d:0>2}-{d:0>2}", .{ d.year, d.month, d.day }));
}

fn writeTimestamp(a: std.mem.Allocator, out: *std.ArrayList(u8), micros: i64) !void {
    const ts = c.duckdb_from_timestamp(.{ .micros = micros });
    const d = ts.date;
    const t = ts.time;
    try out.appendSlice(a, try std.fmt.allocPrint(a, "{d:0>4}-{d:0>2}-{d:0>2} {d:0>2}:{d:0>2}:{d:0>2}", .{ d.year, d.month, d.day, t.hour, t.min, t.sec }));
    if (t.micros != 0) {
        var frac = try std.fmt.allocPrint(a, "{d:0>6}", .{t.micros});
        while (frac.len > 0 and frac[frac.len - 1] == '0') frac = frac[0 .. frac.len - 1];
        try out.append(a, '.');
        try out.appendSlice(a, frac);
    }
}

fn writeDecimal(a: std.mem.Allocator, out: *std.ArrayList(u8), lt: c.duckdb_logical_type, data: *anyopaque, idx: usize) !void {
    const scale: u32 = c.duckdb_decimal_scale(lt);
    const internal: u32 = @intCast(c.duckdb_decimal_internal_type(lt));
    const v: i128 = switch (internal) {
        3 => @as([*]const i16, @ptrCast(@alignCast(data)))[idx],
        4 => @as([*]const i32, @ptrCast(@alignCast(data)))[idx],
        5 => @as([*]const i64, @ptrCast(@alignCast(data)))[idx],
        else => blk: {
            const h = @as([*]const extern struct { lower: u64, upper: i64 }, @ptrCast(@alignCast(data)))[idx];
            break :blk (@as(i128, h.upper) << 64) | @as(i128, h.lower);
        },
    };
    const neg = v < 0;
    var abs: u128 = if (neg) @intCast(-v) else @intCast(v);
    if (neg) try out.append(a, '-');
    var p: u128 = 1;
    for (0..scale) |_| p *= 10;
    const int_part = abs / p;
    abs %= p;
    try out.appendSlice(a, try std.fmt.allocPrint(a, "{d}", .{int_part}));
    if (scale > 0) {
        try out.append(a, '.');
        try out.appendSlice(a, try std.fmt.allocPrint(a, "{d:0>[1]}", .{ abs, scale }));
    }
}

fn writeScalar(a: std.mem.Allocator, out: *std.ArrayList(u8), vec: c.duckdb_vector, lt: c.duckdb_logical_type, idx: usize) !void {
    const tid: u32 = @intCast(c.duckdb_get_type_id(lt));
    const data = c.duckdb_vector_get_data(vec) orelse return error.UnsupportedValueType;
    switch (tid) {
        1 => try out.append(a, if (@as([*]const bool, @ptrCast(@alignCast(data)))[idx]) 't' else 'f'),
        2 => try writeInt(a, out, @as([*]const i8, @ptrCast(@alignCast(data)))[idx]),
        3 => try writeInt(a, out, @as([*]const i16, @ptrCast(@alignCast(data)))[idx]),
        4 => try writeInt(a, out, @as([*]const i32, @ptrCast(@alignCast(data)))[idx]),
        5 => try writeInt(a, out, @as([*]const i64, @ptrCast(@alignCast(data)))[idx]),
        6 => try writeInt(a, out, @as([*]const u8, @ptrCast(@alignCast(data)))[idx]),
        7 => try writeInt(a, out, @as([*]const u16, @ptrCast(@alignCast(data)))[idx]),
        8 => try writeInt(a, out, @as([*]const u32, @ptrCast(@alignCast(data)))[idx]),
        9 => try writeInt(a, out, @as([*]const u64, @ptrCast(@alignCast(data)))[idx]),
        10 => try out.appendSlice(a, try std.fmt.allocPrint(a, "{d}", .{@as([*]const f32, @ptrCast(@alignCast(data)))[idx]})),
        11 => try out.appendSlice(a, try std.fmt.allocPrint(a, "{d}", .{@as([*]const f64, @ptrCast(@alignCast(data)))[idx]})),
        12 => try writeTimestamp(a, out, @as([*]const i64, @ptrCast(@alignCast(data)))[idx]),
        13 => try writeDate(a, out, @as([*]const i32, @ptrCast(@alignCast(data)))[idx]),
        16 => {
            const h = @as([*]const extern struct { lower: u64, upper: i64 }, @ptrCast(@alignCast(data)))[idx];
            const v: i128 = (@as(i128, h.upper) << 64) | @as(i128, h.lower);
            try out.appendSlice(a, try std.fmt.allocPrint(a, "{d}", .{v}));
        },
        17 => {
            const s = @as([*]const StringT, @ptrCast(@alignCast(data)))[idx];
            const bytes: []const u8 = if (s.len <= 12)
                @as([*]const u8, @ptrCast(&@as([*]const StringT, @ptrCast(@alignCast(data)))[idx]))[4 .. 4 + s.len]
            else
                s.ptr[0..s.len];
            try out.appendSlice(a, bytes);
        },
        19 => try writeDecimal(a, out, lt, data, idx),
        else => return error.UnsupportedValueType,
    }
}

fn writeElement(a: std.mem.Allocator, out: *std.ArrayList(u8), vec: c.duckdb_vector, lt: c.duckdb_logical_type, idx: usize) !void {
    const tid: u32 = @intCast(c.duckdb_get_type_id(lt));
    if (tid == LIST) return error.UnsupportedValueType;
    var raw: std.ArrayList(u8) = .empty;
    try writeScalar(a, &raw, vec, lt, idx);
    const quote = raw.items.len == 0 or std.ascii.eqlIgnoreCase(raw.items, "NULL") or std.mem.indexOfAny(u8, raw.items, "{},\"\\ \t\n\r") != null;
    if (!quote) return out.appendSlice(a, raw.items);
    try out.append(a, '"');
    for (raw.items) |ch| {
        if (ch == '"' or ch == '\\') try out.append(a, '\\');
        try out.append(a, ch);
    }
    try out.append(a, '"');
}

fn writeValue(a: std.mem.Allocator, out: *std.ArrayList(u8), vec: c.duckdb_vector, lt: c.duckdb_logical_type, idx: usize) !void {
    const tid: u32 = @intCast(c.duckdb_get_type_id(lt));
    if (tid != LIST) return writeScalar(a, out, vec, lt, idx);
    var child_lt = c.duckdb_list_type_child_type(lt);
    defer c.duckdb_destroy_logical_type(&child_lt);
    const entries: [*]const ListEntry = @ptrCast(@alignCast(c.duckdb_vector_get_data(vec) orelse return error.UnsupportedValueType));
    const e = entries[idx];
    const child = c.duckdb_list_vector_get_child(vec);
    const child_validity = c.duckdb_vector_get_validity(child);
    try out.append(a, '{');
    var k: u64 = 0;
    while (k < e.length) : (k += 1) {
        if (k > 0) try out.append(a, ',');
        const ci: usize = @intCast(e.offset + k);
        if (child_validity != null and !c.duckdb_validity_row_is_valid(child_validity, ci)) {
            try out.appendSlice(a, "NULL");
            continue;
        }
        try writeElement(a, out, child, child_lt, ci);
    }
    try out.append(a, '}');
}

pub fn collect(a: std.mem.Allocator, res: *c.duckdb_result, ncols: usize) !Cells {
    const types = try a.alloc(c.duckdb_logical_type, ncols);
    for (0..ncols) |i| types[i] = c.duckdb_column_logical_type(res, @intCast(i));
    defer for (types) |*t| c.duckdb_destroy_logical_type(t);
    var cells: std.ArrayList(?[]const u8) = .empty;
    var nrows: usize = 0;
    while (true) {
        var chunk = c.duckdb_stream_fetch_chunk(res.*);
        if (chunk == null) break;
        defer c.duckdb_destroy_data_chunk(&chunk);
        const size: usize = @intCast(c.duckdb_data_chunk_get_size(chunk));
        if (size == 0) break;
        for (0..size) |r| {
            for (0..ncols) |col| {
                const vec = c.duckdb_data_chunk_get_vector(chunk, @intCast(col));
                const validity = c.duckdb_vector_get_validity(vec);
                if (validity != null and !c.duckdb_validity_row_is_valid(validity, r)) {
                    try cells.append(a, null);
                    continue;
                }
                var buf: std.ArrayList(u8) = .empty;
                try writeValue(a, &buf, vec, types[col], r);
                try cells.append(a, buf.items);
            }
        }
        nrows += size;
    }
    return .{ .nrows = nrows, .cells = cells.items };
}
