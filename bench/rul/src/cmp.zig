//! Stage 2 of the Rul plan: filters on DOUBLE (x > y, x < y, x = y, AND, OR) as Rul kernels.
//!
//! DuckDB compares DOUBLE with a total order: NaN equals NaN and is greater than every other value,
//! +inf included; -0.0 equals 0.0. An IEEE compare says false whenever a NaN is involved, so each
//! function comes in two forms:
//!   *_ieee   the bare SIMD compare, timed only, to see what the NaN rule costs (not bit-exact);
//!   the rest follow DuckDB, with the NaN rule inside the Rul kernel (see kernels/gen.py).
//! A Rul C export cannot hand back a mask, so the Rul kernel writes 1.0/0.0 into a DOUBLE scratch
//! buffer and the shim turns that into DuckDB's BOOLEAN (one byte, 0 or 1). That pass counts
//! against Rul. The Zig baseline writes the BOOLEAN bytes directly.

const std = @import("std");
const c = @import("c");
const m = @import("main.zig");

const Res = c.rul_abi_result_t;
const ro = [*c]const c.rul_slice_t;
const rw = [*c]c.rul_slice_mut_t;
const Fn2 = *const fn (ro, ro, rw, i64) callconv(.c) Res;
const Fn3 = *const fn (ro, ro, ro, rw, i64) callconv(.c) Res;

const OpId = enum { gt_ieee, lt_ieee, eq_ieee, gt, lt, eq, between, outside };

const Op = struct {
    id: OpId,
    arity: usize,
    /// DuckDB's own expression; $1 $2 $3 are the arguments.
    builtin: []const u8,
    rul: *const anyopaque,
    /// false for *_ieee, which differ from DuckDB on NaN by design.
    exact: bool = true,
};

const ops = [_]Op{
    .{ .id = .gt, .arity = 2, .builtin = "$1 > $2", .rul = @ptrCast(&c.rul_gt_f64) },
    .{ .id = .lt, .arity = 2, .builtin = "$1 < $2", .rul = @ptrCast(&c.rul_lt_f64) },
    .{ .id = .eq, .arity = 2, .builtin = "$1 = $2", .rul = @ptrCast(&c.rul_eq_f64) },
    .{ .id = .between, .arity = 3, .builtin = "($1 > $2 AND $1 < $3)", .rul = @ptrCast(&c.rul_between_f64) },
    .{ .id = .outside, .arity = 3, .builtin = "($1 < $2 OR $1 > $3)", .rul = @ptrCast(&c.rul_outside_f64) },
    .{ .id = .gt_ieee, .arity = 2, .builtin = "$1 > $2", .rul = @ptrCast(&c.rul_gt_ieee_f64), .exact = false },
    .{ .id = .lt_ieee, .arity = 2, .builtin = "$1 < $2", .rul = @ptrCast(&c.rul_lt_ieee_f64), .exact = false },
    .{ .id = .eq_ieee, .arity = 2, .builtin = "$1 = $2", .rul = @ptrCast(&c.rul_eq_ieee_f64), .exact = false },
};

// ---------------------------------------------------------------- reference and Zig baseline

fn dgt(a: f64, b: f64) bool {
    if (std.math.isNan(a)) return !std.math.isNan(b);
    return a > b; // b NaN: false
}
fn deq(a: f64, b: f64) bool {
    if (std.math.isNan(a) or std.math.isNan(b)) return std.math.isNan(a) and std.math.isNan(b);
    return a == b;
}

const W = 8;
const V = @Vector(W, f64);
const B = @Vector(W, u8);
const one: B = @splat(1);
const zero: B = @splat(0);

inline fn b8(mk: @Vector(W, bool)) B {
    return @select(u8, mk, one, zero);
}
inline fn vgt(x: V, y: V) B {
    return b8(x > y) | (b8(x != x) & b8(y == y));
}
inline fn vlt(x: V, y: V) B {
    return b8(x < y) | (b8(x == x) & b8(y != y));
}
inline fn veq(x: V, y: V) B {
    return b8(x == y) | (b8(x != x) & b8(y != y));
}

fn evalVec(comptime id: OpId, x: V, y: V, z: V) B {
    return switch (id) {
        .gt_ieee => b8(x > y),
        .lt_ieee => b8(x < y),
        .eq_ieee => b8(x == y),
        .gt => vgt(x, y),
        .lt => vlt(x, y),
        .eq => veq(x, y),
        .between => vgt(x, y) & vlt(x, z),
        .outside => vlt(x, y) | vgt(x, z),
    };
}

fn evalOne(id: OpId, x: f64, y: f64, z: f64) bool {
    return switch (id) {
        .gt_ieee => x > y,
        .lt_ieee => x < y,
        .eq_ieee => x == y,
        .gt => dgt(x, y),
        .lt => dgt(y, x),
        .eq => deq(x, y),
        .between => dgt(x, y) and dgt(z, x),
        .outside => dgt(y, x) or dgt(x, z),
    };
}

fn zigLoopT(comptime id: OpId, in: [3][*]const f64, out: [*]u8, n: usize) void {
    var i: usize = 0;
    while (i + W <= n) : (i += W) {
        const x: V = in[0][i..][0..W].*;
        const y: V = in[1][i..][0..W].*;
        const z: V = in[2][i..][0..W].*;
        out[i..][0..W].* = evalVec(id, x, y, z);
    }
    while (i < n) : (i += 1) out[i] = @intFromBool(evalOne(id, in[0][i], in[1][i], in[2][i]));
}

/// The same work with Rul's output shape (1.0/0.0 as DOUBLE), to split the gap into what the
/// 8-byte output costs and what Rul's code costs.
fn zigLoopF64T(comptime id: OpId, in: [3][*]const f64, out: [*]f64, n: usize) void {
    const of: V = @splat(1.0);
    const zf: V = @splat(0.0);
    var i: usize = 0;
    while (i + W <= n) : (i += W) {
        const x: V = in[0][i..][0..W].*;
        const y: V = in[1][i..][0..W].*;
        const z: V = in[2][i..][0..W].*;
        out[i..][0..W].* = @select(f64, evalVec(id, x, y, z) != zero, of, zf);
    }
    while (i < n) : (i += 1) out[i] = if (evalOne(id, in[0][i], in[1][i], in[2][i])) 1.0 else 0.0;
}

fn zigLoopF64(id: OpId, in: [3][*]const f64, out: [*]f64, n: usize) void {
    switch (id) {
        inline else => |t| zigLoopF64T(t, in, out, n),
    }
}

fn zigLoop(id: OpId, in: [3][*]const f64, out: [*]u8, n: usize) void {
    switch (id) {
        inline else => |t| zigLoopT(t, in, out, n),
    }
}

// ---------------------------------------------------------------- Rul

fn callRul(oi: usize, in: [3][*]const f64, out: [*]f64, n: usize) i32 {
    const len = n * 8;
    const a = [3]c.rul_slice_t{
        .{ .ptr = in[0], .byte_len = len },
        .{ .ptr = in[1], .byte_len = len },
        .{ .ptr = in[2], .byte_len = len },
    };
    var o = c.rul_slice_mut_t{ .ptr = out, .byte_len = len };
    const r: Res = if (ops[oi].arity == 2)
        @as(Fn2, @ptrCast(ops[oi].rul))(&a[0], &a[1], &o, @intCast(n))
    else
        @as(Fn3, @ptrCast(ops[oi].rul))(&a[0], &a[1], &a[2], &o, @intCast(n));
    return r.status;
}

/// The shim's own pass: 1.0/0.0 from the Rul kernel into BOOLEAN bytes.
fn toBool(src: [*]const f64, dst: [*]u8, n: usize) void {
    const zf: V = @splat(0);
    var i: usize = 0;
    while (i + W <= n) : (i += W) {
        const v: V = src[i..][0..W].*;
        dst[i..][0..W].* = b8(v != zf);
    }
    while (i < n) : (i += 1) dst[i] = @intFromBool(src[i] != 0);
}

/// Rul kernel plus the shim pass. tmp holds n DOUBLEs.
fn rulBool(oi: usize, in: [3][*]const f64, tmp: [*]f64, out: [*]u8, n: usize) i32 {
    const st = callRul(oi, in, tmp, n);
    if (st != 0) return st;
    toBool(tmp, out, n);
    return 0;
}

// ---------------------------------------------------------------- DuckDB functions

const Kind = enum { rul, zig };
const Impl = struct { kind: Kind, op: usize };
var impls: [ops.len * 2]Impl = undefined;
const VEC = 2048; // DuckDB's vector size

fn cmpCb(info: c.duckdb_function_info, input: c.duckdb_data_chunk, output: c.duckdb_vector) callconv(.c) void {
    const impl: *const Impl = @ptrCast(@alignCast(c.duckdb_scalar_function_get_extra_info(info)));
    const n: usize = @intCast(c.duckdb_data_chunk_get_size(input));
    if (n == 0) return;
    const op = ops[impl.op];
    var in: [3][*]const f64 = undefined;
    var masks: [3]?[*]u64 = .{ null, null, null };
    for (0..3) |k| {
        const v = c.duckdb_data_chunk_get_vector(input, @min(k, op.arity - 1));
        in[k] = @ptrCast(@alignCast(c.duckdb_vector_get_data(v)));
        if (k < op.arity) masks[k] = c.duckdb_vector_get_validity(v);
    }
    const out: [*]u8 = @ptrCast(c.duckdb_vector_get_data(output));
    switch (impl.kind) {
        .rul => {
            var tmp: [VEC]f64 = undefined;
            const st = if (n > VEC) 71 else rulBool(impl.op, in, &tmp, out, n);
            if (st != 0) {
                var buf: [64]u8 = undefined;
                const msg = std.fmt.bufPrintSentinel(&buf, "rul kernel failed with status {d}", .{st}, 0) catch "rul kernel failed";
                c.duckdb_scalar_function_set_error(info, msg.ptr);
                return;
            }
        },
        .zig => zigLoop(op.id, in, out, n),
    }
    if (masks[0] == null and masks[1] == null and masks[2] == null) return;
    c.duckdb_vector_ensure_validity_writable(output);
    const om = c.duckdb_vector_get_validity(output);
    if (op.arity == 2) {
        // NULL in, NULL out.
        for (0..2) |k| {
            if (masks[k]) |mk| {
                for (0..(n + 63) / 64) |w| om[w] &= mk[w];
            }
        }
        return;
    }
    // AND / OR with three-valued logic, for rows where an input is NULL: a false side makes AND
    // false and a true side makes OR true, even when the other side is NULL.
    const all: u64 = ~@as(u64, 0);
    for (0..(n + 63) / 64) |w| {
        // Skip 64 rows at a time where no input is NULL.
        var word = all;
        for (masks) |mk| {
            if (mk) |p| word &= p[w];
        }
        if (word == all) continue;
        for (w * 64..@min(n, w * 64 + 64)) |r| {
            nullRow(op.id, masks, in, out, om, r);
        }
    }
}

/// One row where some input is NULL, for AND / OR.
fn nullRow(id: OpId, masks: [3]?[*]u64, in: [3][*]const f64, out: [*]u8, om: [*]u64, r: usize) void {
    var valid: [3]bool = undefined;
    for (0..3) |k| valid[k] = masks[k] == null or c.duckdb_validity_row_is_valid(masks[k], r);
    if (valid[0] and valid[1] and valid[2]) return;
    const x = in[0][r];
    const pv = valid[0] and valid[1];
    const qv = valid[0] and valid[2];
    var res: ?bool = null;
    if (id == .between) {
        const p = pv and dgt(x, in[1][r]);
        const q = qv and dgt(in[2][r], x);
        if ((pv and !p) or (qv and !q)) res = false else if (pv and qv) res = true;
    } else {
        const p = pv and dgt(in[1][r], x);
        const q = qv and dgt(x, in[2][r]);
        if ((pv and p) or (qv and q)) res = true else if (pv and qv) res = false;
    }
    if (res) |b| out[r] = @intFromBool(b) else c.duckdb_validity_set_row_invalid(om, r);
}

fn fnName(buf: []u8, kind: Kind, oi: usize) ![:0]const u8 {
    return std.fmt.bufPrintSentinel(buf, "{s}_{s}", .{ @tagName(kind), @tagName(ops[oi].id) }, 0);
}

pub fn register(con: c.duckdb_connection) !void {
    const dbl = c.duckdb_create_logical_type(c.DUCKDB_TYPE_DOUBLE);
    const boolean = c.duckdb_create_logical_type(c.DUCKDB_TYPE_BOOLEAN);
    defer {
        var t1 = dbl;
        var t2 = boolean;
        c.duckdb_destroy_logical_type(&t1);
        c.duckdb_destroy_logical_type(&t2);
    }
    for (0..ops.len) |oi| {
        for ([_]Kind{ .rul, .zig }, 0..) |kind, k| {
            const slot = oi * 2 + k;
            impls[slot] = .{ .kind = kind, .op = oi };
            var buf: [32]u8 = undefined;
            const name = try fnName(&buf, kind, oi);
            var f = c.duckdb_create_scalar_function();
            defer c.duckdb_destroy_scalar_function(&f);
            c.duckdb_scalar_function_set_name(f, name.ptr);
            for (0..ops[oi].arity) |_| c.duckdb_scalar_function_add_parameter(f, dbl);
            c.duckdb_scalar_function_set_return_type(f, boolean);
            // NULL rows reach the callback: AND/OR can be non-NULL with a NULL side.
            c.duckdb_scalar_function_set_special_handling(f);
            c.duckdb_scalar_function_set_function(f, cmpCb);
            c.duckdb_scalar_function_set_extra_info(f, &impls[slot], null);
            if (c.duckdb_register_scalar_function(con, f) != c.DuckDBSuccess) return error.Register;
        }
    }
}

fn expr(a: std.mem.Allocator, oi: usize, prefix: ?[]const u8, args: []const []const u8) ![]const u8 {
    const op = ops[oi];
    if (prefix) |p| {
        var s: []const u8 = try std.fmt.allocPrint(a, "{s}_{s}({s}", .{ p, @tagName(op.id), args[0] });
        for (args[1..op.arity]) |x| s = try std.fmt.allocPrint(a, "{s}, {s}", .{ s, x });
        return std.fmt.allocPrint(a, "{s})", .{s});
    }
    var s: []const u8 = op.builtin;
    for (0..op.arity) |k| {
        var tag: [2]u8 = .{ '$', '1' + @as(u8, @intCast(k)) };
        s = try std.mem.replaceOwned(u8, a, s, &tag, args[k]);
    }
    return s;
}

// ---------------------------------------------------------------- checks

/// Lengths around the SIMD edges, against the scalar reference; a guard byte catches writes past n.
fn tailCheck(big: std.mem.Allocator) !usize {
    const cap = 4096 + 16;
    var bufs: [3][]f64 = undefined;
    for (&bufs) |*b| b.* = try big.alloc(f64, cap);
    defer for (bufs) |b| big.free(b);
    const tmp = try big.alloc(f64, cap);
    defer big.free(tmp);
    const out = try big.alloc(u8, cap);
    defer big.free(out);
    const pool = [_]f64{ 0.0, -0.0, 1.0, -1.0, 0.5, std.math.nan(f64), -std.math.nan(f64), std.math.inf(f64), -std.math.inf(f64), 1e-310 };
    var prng = std.Random.DefaultPrng.init(11);
    const rnd = prng.random();
    for (bufs) |b| {
        for (b) |*x| x.* = if (rnd.boolean()) pool[rnd.uintLessThan(usize, pool.len)] else rnd.float(f64) * 2 - 1;
    }
    const in = [3][*]const f64{ bufs[0].ptr, bufs[1].ptr, bufs[2].ptr };
    var bad: usize = 0;
    for (0..ops.len) |oi| {
        var n: usize = 0;
        while (n <= 4096) : (n += if (n < 70 or (n >= 2040 and n < 2056)) 1 else 997) {
            @memset(out, 0xAA);
            if (rulBool(oi, in, tmp.ptr, out.ptr, n) != 0) return error.RulTrap;
            for (0..n) |i| {
                if (out[i] != @intFromBool(evalOne(ops[oi].id, in[0][i], in[1][i], in[2][i]))) bad += 1;
            }
            for (n..cap) |i| {
                if (out[i] != 0xAA) bad += 1;
            }
            // The Zig baseline against the same reference.
            @memset(out, 0xAA);
            zigLoop(ops[oi].id, in, out.ptr, n);
            for (0..n) |i| {
                if (out[i] != @intFromBool(evalOne(ops[oi].id, in[0][i], in[1][i], in[2][i]))) bad += 1;
            }
        }
    }
    return bad;
}

/// Every pair (and triple) of special values through DuckDB: built-in vs rul_ vs zig_.
fn probe(a: std.mem.Allocator, con: c.duckdb_connection) !usize {
    const vals = [_][]const u8{ "NULL::DOUBLE", "0.0::DOUBLE", "'-0.0'::DOUBLE", "1.0::DOUBLE", "-1.0::DOUBLE", "0.5::DOUBLE", "'nan'::DOUBLE", "'-nan'::DOUBLE", "'inf'::DOUBLE", "'-inf'::DOUBLE", "1e-310::DOUBLE", "1.7976931348623157e308::DOUBLE" };
    var bad: usize = 0;
    var cases: usize = 0;
    for (0..ops.len) |oi| {
        if (!ops[oi].exact) continue;
        const ar = ops[oi].arity;
        const nb3: usize = if (ar == 3) vals.len else 1;
        for (vals) |x| for (vals) |y| for (0..nb3) |zi| {
            const args = [_][]const u8{ x, y, vals[zi] };
            var got: [3][]const u8 = undefined;
            for ([_]?[]const u8{ null, "rul", "zig" }, 0..) |p, k| {
                const e = try expr(a, oi, p, &args);
                got[k] = try cell(a, con, try std.fmt.allocPrint(a, "SELECT ({s})::VARCHAR", .{e}));
            }
            cases += 1;
            if (!std.mem.eql(u8, got[0], got[1]) or !std.mem.eql(u8, got[0], got[2])) {
                if (bad < 10) std.debug.print("  {s}({s}, {s}{s}{s}): built-in {s}, rul {s}, zig {s}\n", .{ @tagName(ops[oi].id), x, y, if (ar == 3) ", " else "", if (ar == 3) vals[zi] else "", got[0], got[1], got[2] });
                bad += 1;
            }
        };
    }
    std.debug.print("special values: {d} cases, {d} differ\n", .{ cases, bad });
    return bad;
}

fn cell(a: std.mem.Allocator, con: c.duckdb_connection, sql: []const u8) ![]const u8 {
    var res: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&res);
    const z = try a.dupeSentinel(u8, sql, 0);
    if (c.duckdb_query(con, z.ptr, &res) != c.DuckDBSuccess) {
        std.debug.print("query failed: {s}\n  {s}\n", .{ sql, c.duckdb_result_error(&res) });
        return error.Query;
    }
    if (c.duckdb_value_is_null(&res, 0, 0)) return "NULL";
    const v = c.duckdb_value_varchar(&res, 0, 0);
    defer c.duckdb_free(v);
    return a.dupe(u8, std.mem.span(v));
}

/// The queries of stage 2: each expression of `cases`, on table tc, over all rows.
const Case = struct { oi: usize, args: [3][]const u8 };
fn queryCases() [7]Case {
    return .{
        .{ .oi = 0, .args = .{ "x", "y", "" } },
        .{ .oi = 0, .args = .{ "x", "0.5", "" } },
        .{ .oi = 1, .args = .{ "x", "y", "" } },
        .{ .oi = 2, .args = .{ "x", "y", "" } },
        .{ .oi = 3, .args = .{ "x", "-0.5", "0.5" } },
        .{ .oi = 3, .args = .{ "x", "y", "z" } },
        .{ .oi = 4, .args = .{ "x", "y", "z" } },
    };
}

/// Every row: built-in vs rul_ vs zig_ on value and NULL, and the row set of WHERE.
fn bitExact(a: std.mem.Allocator, con: c.duckdb_connection, rows: usize) !usize {
    try m.exec(con, "SET threads = 1");
    var total: usize = 0;
    for (queryCases()) |cs| {
        var e: [3][]const u8 = undefined;
        for ([_]?[]const u8{ null, "rul", "zig" }, 0..) |p, k| e[k] = try expr(a, cs.oi, p, &cs.args);
        const sql = try std.fmt.allocPrintSentinel(a, "SELECT {s}, {s}, {s} FROM tc", .{ e[0], e[1], e[2] }, 0);
        var res: c.duckdb_result = undefined;
        defer c.duckdb_destroy_result(&res);
        if (c.duckdb_query(con, sql.ptr, &res) != c.DuckDBSuccess) {
            std.debug.print("query failed: {s}\n  {s}\n", .{ sql, c.duckdb_result_error(&res) });
            return error.Query;
        }
        var bad = [2]usize{ 0, 0 };
        var seen: usize = 0;
        var trues: usize = 0;
        var nulls: usize = 0;
        while (true) {
            var ch = c.duckdb_fetch_chunk(res);
            if (ch == null) break;
            defer c.duckdb_destroy_data_chunk(&ch);
            const n: usize = @intCast(c.duckdb_data_chunk_get_size(ch));
            if (n == 0) break;
            var d: [3][*]const u8 = undefined;
            var mk: [3]?[*]u64 = undefined;
            for (0..3) |k| {
                const v = c.duckdb_data_chunk_get_vector(ch, k);
                d[k] = @ptrCast(c.duckdb_vector_get_data(v));
                mk[k] = c.duckdb_vector_get_validity(v);
            }
            for (0..n) |r| {
                var cellv: [3]?u8 = undefined;
                for (0..3) |k| cellv[k] = if (mk[k] == null or c.duckdb_validity_row_is_valid(mk[k], r)) d[k][r] else null;
                if (cellv[0] == null) nulls += 1 else if (cellv[0].? == 1) trues += 1;
                for (1..3) |k| {
                    if (!std.meta.eql(cellv[k], cellv[0])) bad[k - 1] += 1;
                }
            }
            seen += n;
        }
        if (seen != rows) return error.RowCount;
        // WHERE keeps the same rows: compare count and an order-free sum of row ids.
        var where: [3][]const u8 = undefined;
        for (0..3) |k| where[k] = try cell(a, con, try std.fmt.allocPrint(a, "SELECT count(*) || ' ' || sum(hash(rowid)::HUGEINT) FROM tc WHERE {s}", .{e[k]}));
        const wbad: usize = @intFromBool(!std.mem.eql(u8, where[0], where[1])) + @intFromBool(!std.mem.eql(u8, where[0], where[2]));
        std.debug.print("{s:<34} true {d:>9} NULL {d:>7} | rul {d} zig {d} mismatched rows | WHERE row sets differ: {d}\n", .{ e[0], trues, nulls, bad[0], bad[1], wbad });
        total += bad[0] + bad[1] + wbad;
    }
    return total;
}

// ---------------------------------------------------------------- timing

fn timing(a: std.mem.Allocator, io: std.Io, con: c.duckdb_connection, rows: usize, reps: usize, threads: usize) !void {
    std.debug.print("\n-- In DuckDB, {d} rows, threads={d}, median (p95) of {d} runs, ms\n", .{ rows, threads, reps });
    try m.exec(con, try std.fmt.allocPrint(a, "SET threads = {d}", .{threads}));
    const scratch = try a.alloc(f64, reps);
    const base = try m.timeQuery(io, con, "SELECT count(x), count(y), count(z) FROM tc", reps, scratch);
    std.debug.print("reading the columns alone: {d:.2} ms\n", .{base.med});
    std.debug.print("{s:<9} {s:<34} {s:>15} {s:>15} {s:>15} | {s:>8} {s:>8}\n", .{ "form", "built-in expression", "built-in", "rul_", "zig_", "zig/rul", "bi/rul" });
    var list: [9]Case = undefined;
    for (queryCases(), 0..) |cs, k| list[k] = cs;
    // The bare IEEE compare, to see what DuckDB's NaN rule costs each side.
    list[7] = .{ .oi = 5, .args = .{ "x", "y", "" } };
    list[8] = .{ .oi = 7, .args = .{ "x", "y", "" } };
    for ([_][]const u8{ "count_if", "WHERE" }) |form| {
        for (list) |cs| {
            var st: [3]m.Stat = undefined;
            var e0: []const u8 = undefined;
            for ([_]?[]const u8{ null, "rul", "zig" }, 0..) |p, k| {
                const e = try expr(a, cs.oi, p, &cs.args);
                if (k == 0) e0 = e;
                const sql = if (form[0] == 'c')
                    try std.fmt.allocPrint(a, "SELECT count_if({s}) FROM tc", .{e})
                else
                    try std.fmt.allocPrint(a, "SELECT count(*) FROM tc WHERE {s}", .{e});
                st[k] = try m.timeQuery(io, con, sql, reps, scratch);
            }
            var cells: [3][]const u8 = undefined;
            for (st, 0..) |s, k| cells[k] = try std.fmt.allocPrint(a, "{d:.2} ({d:.2})", .{ s.med, s.p95 });
            const label = if (ops[cs.oi].exact) e0 else try std.fmt.allocPrint(a, "{s} [IEEE]", .{e0});
            std.debug.print("{s:<9} {s:<34} {s:>15} {s:>15} {s:>15} | {d:>7.2}x {d:>7.2}x\n", .{ form, label, cells[0], cells[1], cells[2], st[2].med / st[1].med, st[0].med / st[1].med });
        }
    }
}

/// The kernels alone, outside DuckDB. "rul" is the kernel (1.0/0.0 out) minus an empty call of the
/// same arity; "rul+shim" adds the pass to BOOLEAN bytes, which is what DuckDB needs.
fn kernelOnly(io: std.Io, big: std.mem.Allocator, reps: usize) !void {
    std.debug.print("\n-- Kernel only, no DuckDB: ns per row, median of {d} (>1x means Rul is faster)\n", .{reps});
    const max_len: usize = 1 << 20;
    var bufs: [3][]f64 = undefined;
    for (&bufs) |*b| b.* = try big.alloc(f64, max_len);
    defer for (bufs) |b| big.free(b);
    const tmp = try big.alloc(f64, max_len);
    defer big.free(tmp);
    const out = try big.alloc(u8, max_len);
    defer big.free(out);
    var prng = std.Random.DefaultPrng.init(5);
    for (bufs) |b| {
        for (b, 0..) |*x, i| x.* = if (i % 97 == 0) std.math.nan(f64) else prng.random().float(f64) * 2 - 1;
    }
    const in = [3][*]const f64{ bufs[0].ptr, bufs[1].ptr, bufs[2].ptr };
    const scratch = try big.alloc(f64, reps);
    defer big.free(scratch);

    var noop: [2]f64 = undefined;
    for (0..2) |k| {
        const ar = k + 2;
        const sa = c.rul_slice_t{ .ptr = in[0], .byte_len = 2048 * 8 };
        const sb = c.rul_slice_t{ .ptr = in[1], .byte_len = 2048 * 8 };
        const sd = c.rul_slice_t{ .ptr = in[2], .byte_len = 2048 * 8 };
        var o = c.rul_slice_mut_t{ .ptr = tmp.ptr, .byte_len = 2048 * 8 };
        const iters: usize = 1 << 20;
        for (0..reps) |r| {
            const t0 = m.nowNs(io);
            for (0..iters) |_| {
                const st = if (ar == 2) c.rul_noop2_f64(&sa, &sb, &o, 2048).status else c.rul_noop3_f64(&sa, &sb, &sd, &o, 2048).status;
                if (st != 0) return error.RulTrap;
            }
            scratch[r] = @as(f64, @floatFromInt(m.nowNs(io) - t0)) / @as(f64, @floatFromInt(iters));
        }
        noop[k] = m.stat(scratch).med;
    }
    std.debug.print("empty Rul call: {d:.1} ns with 2 inputs, {d:.1} ns with 3\n", .{ noop[0], noop[1] });
    std.debug.print("{s:<8} {s:>8} {s:>9} {s:>10} {s:>10} {s:>8} {s:>9} | {s:>10} {s:>14} {s:>15} {s:>17}\n", .{ "op", "len", "rul", "rul-call", "rul+shim", "zig", "zig f64", "zig/rul", "zig/rul-call", "zig/(rul+shim)", "zig f64/rul-call" });
    for (0..ops.len) |oi| for ([_]usize{ 2048, 16384, 65536, max_len }) |len| {
        const reps_in: usize = @max(1, (32 << 20) / len);
        var med: [4]f64 = undefined;
        for (0..4) |k| {
            for (0..reps) |r| {
                const t0 = m.nowNs(io);
                for (0..reps_in) |_| {
                    switch (k) {
                        0 => if (callRul(oi, in, tmp.ptr, len) != 0) return error.RulTrap,
                        1 => if (rulBool(oi, in, tmp.ptr, out.ptr, len) != 0) return error.RulTrap,
                        2 => zigLoop(ops[oi].id, in, out.ptr, len),
                        else => zigLoopF64(ops[oi].id, in, tmp.ptr, len),
                    }
                    std.mem.doNotOptimizeAway(out[len - 1]);
                    std.mem.doNotOptimizeAway(tmp[len - 1]);
                }
                scratch[r] = @as(f64, @floatFromInt(m.nowNs(io) - t0)) / @as(f64, @floatFromInt(reps_in * len));
            }
            med[k] = m.stat(scratch).med;
        }
        const call = noop[ops[oi].arity - 2] / @as(f64, @floatFromInt(len));
        const kern = med[0] - call;
        std.debug.print("{s:<8} {d:>8} {d:>9.3} {d:>10.3} {d:>10.3} {d:>8.3} {d:>9.3} | {d:>9.2}x {d:>13.2}x {d:>14.2}x {d:>16.2}x\n", .{ @tagName(ops[oi].id), len, med[0], kern, med[1] - call, med[2], med[3], med[2] / med[0], med[2] / kern, med[2] / (med[1] - call), med[3] / kern });
    };
}

/// Runs stage 2. Returns the number of mismatches (0 means bit-exact).
pub fn run(a: std.mem.Allocator, io: std.Io, big: std.mem.Allocator, con: c.duckdb_connection, rows: usize, reps: usize, cpus: usize) !usize {
    std.debug.print("\n==== Stage 2: filters on DOUBLE ====\n", .{});
    const tail_bad = try tailCheck(big);
    std.debug.print("tail mismatches (rul and zig vs reference, incl. writes past n): {d}\n", .{tail_bad});
    const probe_bad = try probe(a, con);

    // Fixed data. Special values every 1000th row (NaN, ±inf, ±0, NULL); a third of the rest from
    // a 9-value grid so that = and the bounds are hit exactly; the rest spread over [-1, 1).
    try m.exec(con, "SELECT setseed(0.17)");
    try m.exec(con, try std.fmt.allocPrint(a,
        \\CREATE OR REPLACE TABLE tc AS SELECT
        \\  CASE i % 1000 WHEN 0 THEN NULL WHEN 1 THEN 'nan' WHEN 2 THEN '-nan' WHEN 3 THEN 'inf'
        \\       WHEN 4 THEN '-inf' WHEN 5 THEN 0.0 WHEN 6 THEN '-0.0' WHEN 7 THEN 0.5 WHEN 8 THEN -0.5
        \\       ELSE CASE WHEN i % 3 = 0 THEN (i % 9) * 0.25 - 1 ELSE random() * 2 - 1 END END::DOUBLE AS x,
        \\  CASE i % 1000 WHEN 10 THEN 'nan' WHEN 11 THEN NULL WHEN 12 THEN 'inf' WHEN 13 THEN '-0.0'
        \\       WHEN 14 THEN 0.0 WHEN 1 THEN 'nan' WHEN 3 THEN 'inf'
        \\       ELSE CASE WHEN i % 3 = 0 THEN ((i / 3) % 9) * 0.25 - 1 ELSE random() * 2 - 1 END END::DOUBLE AS y,
        \\  CASE WHEN i % 777 = 5 THEN NULL WHEN i % 1000 = 20 THEN 'nan' WHEN i % 1000 = 21 THEN '-inf'
        \\       ELSE random() * 2 - 1 END::DOUBLE AS z
        \\FROM range({d}) r(i)
    , .{rows}));
    std.debug.print("\n-- Bit-exact over tc, threads=1: value and NULL of every row, then the WHERE row set\n", .{});
    const bad = try bitExact(a, con, rows);
    try timing(a, io, con, rows, reps, 1);
    if (cpus > 1) try timing(a, io, con, rows, reps, cpus);
    try kernelOnly(io, big, reps);
    return bad + tail_bad + probe_bad;
}
