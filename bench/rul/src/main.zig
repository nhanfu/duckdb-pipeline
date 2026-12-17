//! Rul vs DuckDB harness for the plan "Plan thay thế module DuckDB bằng Rul": stages 0 to 4.
//!
//! Each DOUBLE op in `ops` is registered in DuckDB 2.0.1 twice:
//!   rul_<op>  calls the Rul kernel (librulk.so, C ABI) once per data chunk
//!   zig_<op>  a 4-wide SIMD Zig loop, the C-speed baseline that pays the same shim cost
//! and both are compared with DuckDB's own expression for the op (`builtin`):
//!   1. SIMD tail check: kernel vs scalar reference for lengths 0..70 and 2040..2056
//!   2. special values (NaN, inf, -0.0, subnormal, DBL_MAX, x/0) through SQL, raw bits or error text
//!   3. bit-exact check over table t (`rows` rows, x/y/z columns, NULLs, threads=1), raw u64 bits + NULL mask
//!   4. timing inside DuckDB: SELECT sum(f(..)) FROM t, 1 thread and all threads, median and p95
//!   5. kernel only, outside DuckDB: ns per element at 2048 (one chunk) and 4M, and the cost of an empty call
//!   6. more than 64 threads calling the Rul library at once (its context pool has 64 slots)
const std = @import("std");
const c = @import("c");
const hash = @import("hash.zig");
const cmp = @import("cmp.zig");
const agg = @import("agg.zig");

const ro = [*c]const c.rul_slice_t;
const rw = [*c]c.rul_slice_mut_t;
const Res = c.rul_abi_result_t;
const Fn1 = *const fn (ro, rw, i64) callconv(.c) Res;
const Fn2 = *const fn (ro, ro, rw, i64) callconv(.c) Res;
const Fn3 = *const fn (ro, ro, ro, rw, i64) callconv(.c) Res;

const Op = struct {
    name: []const u8,
    arity: usize,
    /// DuckDB's own expression; $1 $2 $3 are the arguments.
    builtin: []const u8,
    rul: *const anyopaque,
    /// least/greatest: NULL-skipping and NaN rules fixed after the kernel.
    least_greatest: bool = false,
};

const ops = [_]Op{
    .{ .name = "sqrt", .arity = 1, .builtin = "sqrt($1)", .rul = @ptrCast(&c.rul_sqrt_f64) },
    .{ .name = "abs", .arity = 1, .builtin = "abs($1)", .rul = @ptrCast(&c.rul_abs_f64) },
    .{ .name = "floor", .arity = 1, .builtin = "floor($1)", .rul = @ptrCast(&c.rul_floor_f64) },
    .{ .name = "ceil", .arity = 1, .builtin = "ceil($1)", .rul = @ptrCast(&c.rul_ceil_f64) },
    .{ .name = "add", .arity = 2, .builtin = "$1 + $2", .rul = @ptrCast(&c.rul_add_f64) },
    .{ .name = "sub", .arity = 2, .builtin = "$1 - $2", .rul = @ptrCast(&c.rul_sub_f64) },
    .{ .name = "mul", .arity = 2, .builtin = "$1 * $2", .rul = @ptrCast(&c.rul_mul_f64) },
    .{ .name = "div", .arity = 2, .builtin = "$1 / $2", .rul = @ptrCast(&c.rul_div_f64) },
    .{ .name = "min", .arity = 2, .builtin = "least($1, $2)", .rul = @ptrCast(&c.rul_min_f64), .least_greatest = true },
    .{ .name = "max", .arity = 2, .builtin = "greatest($1, $2)", .rul = @ptrCast(&c.rul_max_f64), .least_greatest = true },
    .{ .name = "muladd", .arity = 3, .builtin = "$1 * $2 + $3", .rul = @ptrCast(&c.rul_muladd_f64) },
};

/// Calls the Rul kernel of op `oi` on n rows. Returns the Rul status (0 = ok).
fn callRul(oi: usize, in: [3][*]const f64, out: [*]f64, n: usize) i32 {
    const len = n * 8;
    const a = [3]c.rul_slice_t{
        .{ .ptr = in[0], .byte_len = len },
        .{ .ptr = in[1], .byte_len = len },
        .{ .ptr = in[2], .byte_len = len },
    };
    var o = c.rul_slice_mut_t{ .ptr = out, .byte_len = len };
    const r: Res = switch (ops[oi].arity) {
        1 => @as(Fn1, @ptrCast(ops[oi].rul))(&a[0], &o, @intCast(n)),
        2 => @as(Fn2, @ptrCast(ops[oi].rul))(&a[0], &a[1], &o, @intCast(n)),
        3 => @as(Fn3, @ptrCast(ops[oi].rul))(&a[0], &a[1], &a[2], &o, @intCast(n)),
        else => unreachable,
    };
    return r.status;
}

/// Scalar/vector reference with the same IEEE semantics as the Rul kernels.
/// min/max are minpd/maxpd with swapped operands (y, x): equal values keep x, as DuckDB does;
/// NaN is fixed afterwards by `leastGreatestFix`.
fn ref(comptime oi: usize, a: anytype, b: @TypeOf(a), d: @TypeOf(a)) @TypeOf(a) {
    const name = ops[oi].name;
    const scalar = @TypeOf(a) == f64;
    if (comptime std.mem.eql(u8, name, "sqrt")) return @sqrt(a);
    if (comptime std.mem.eql(u8, name, "abs")) return @abs(a);
    if (comptime std.mem.eql(u8, name, "floor")) return @floor(a);
    if (comptime std.mem.eql(u8, name, "ceil")) return @ceil(a);
    if (comptime std.mem.eql(u8, name, "add")) return a + b;
    if (comptime std.mem.eql(u8, name, "sub")) return a - b;
    if (comptime std.mem.eql(u8, name, "mul")) return a * b;
    if (comptime std.mem.eql(u8, name, "div")) return a / b;
    if (comptime std.mem.eql(u8, name, "min")) return if (scalar) (if (b < a) b else a) else @select(f64, b < a, b, a);
    if (comptime std.mem.eql(u8, name, "max")) return if (scalar) (if (b > a) b else a) else @select(f64, b > a, b, a);
    if (comptime std.mem.eql(u8, name, "muladd")) return a * b + d;
    @compileError("no reference for " ++ name);
}

/// The C-speed baseline: 4 doubles per step (AVX2 width, as in Rul's kernels) and a scalar tail.
/// LLVM does not vectorize the plain loop here, so the vector form is written out.
fn zigLoop(oi: usize, in: [3][*]const f64, out: [*]f64, n: usize) void {
    switch (oi) {
        inline 0...ops.len - 1 => |o| {
            const V = @Vector(4, f64);
            var i: usize = 0;
            while (i + 4 <= n) : (i += 4) {
                const a: V = in[0][i..][0..4].*;
                const b: V = in[1][i..][0..4].*;
                const d: V = in[2][i..][0..4].*;
                const r: V = ref(o, a, b, d);
                out[i..][0..4].* = r;
            }
            while (i < n) : (i += 1) out[i] = ref(o, in[0][i], in[1][i], in[2][i]);
        },
        else => unreachable,
    }
}

fn zigScalar(oi: usize, in: [3][*]const f64, out: [*]f64, n: usize) void {
    switch (oi) {
        inline 0...ops.len - 1 => |o| for (0..n) |i| {
            out[i] = ref(o, in[0][i], in[1][i], in[2][i]);
        },
        else => unreachable,
    }
}

const Kind = enum { rul, zig };
const Impl = struct { kind: Kind, op: usize };
var impls: [ops.len * 2]Impl = undefined;

fn scalarCb(info: c.duckdb_function_info, input: c.duckdb_data_chunk, output: c.duckdb_vector) callconv(.c) void {
    const impl: *const Impl = @ptrCast(@alignCast(c.duckdb_scalar_function_get_extra_info(info)));
    const n: usize = @intCast(c.duckdb_data_chunk_get_size(input));
    if (n == 0) return;
    const ar = ops[impl.op].arity;
    var in: [3][*]const f64 = undefined;
    for (0..3) |k| {
        const v = c.duckdb_data_chunk_get_vector(input, @min(k, ar - 1));
        in[k] = @ptrCast(@alignCast(c.duckdb_vector_get_data(v)));
    }
    const out: [*]f64 = @ptrCast(@alignCast(c.duckdb_vector_get_data(output)));
    switch (impl.kind) {
        .rul => {
            const st = callRul(impl.op, in, out, n);
            if (st != 0) {
                var buf: [64]u8 = undefined;
                const msg = std.fmt.bufPrintSentinel(&buf, "rul kernel failed with status {d}", .{st}, 0) catch "rul kernel failed";
                c.duckdb_scalar_function_set_error(info, msg.ptr);
                return;
            }
        },
        .zig => zigLoop(impl.op, in, out, n),
    }
    if (ops[impl.op].least_greatest) {
        leastGreatestFix(impl.op, input, output, in, out, n);
        return;
    }
    // NULL in, NULL out: AND of the input masks.
    var have_mask = false;
    for (0..ar) |k| {
        const m = c.duckdb_vector_get_validity(c.duckdb_data_chunk_get_vector(input, k));
        if (m == null) continue;
        if (!have_mask) {
            c.duckdb_vector_ensure_validity_writable(output);
            have_mask = true;
        }
        const om = c.duckdb_vector_get_validity(output);
        for (0..(n + 63) / 64) |w| om[w] &= m[w];
    }
}

/// DuckDB's least/greatest differ from minpd/maxpd in two ways, fixed here after the kernel:
///   NaN is the largest value: least(NaN, 1) = 1, greatest(1, NaN) = NaN;
///   NULL is skipped: least(NULL, 1) = 1; the result is NULL only when both are NULL.
fn leastGreatestFix(oi: usize, input: c.duckdb_data_chunk, output: c.duckdb_vector, in: [3][*]const f64, out: [*]f64, n: usize) void {
    const is_min = std.mem.eql(u8, ops[oi].name, "min");
    const V = @Vector(4, f64);
    var i: usize = 0;
    while (i + 4 <= n) : (i += 4) {
        const a: V = in[0][i..][0..4].*;
        const b: V = in[1][i..][0..4].*;
        const r: V = out[i..][0..4].*;
        // least: a NaN and b not -> b.  greatest: b NaN and a not -> b.
        const pick_b = if (is_min) (a != a) & (b == b) else (b != b) & (a == a);
        out[i..][0..4].* = @select(f64, pick_b, b, r);
    }
    while (i < n) : (i += 1) {
        const a = in[0][i];
        const b = in[1][i];
        const pick_b = if (is_min) std.math.isNan(a) and !std.math.isNan(b) else std.math.isNan(b) and !std.math.isNan(a);
        if (pick_b) out[i] = b;
    }
    const ma = c.duckdb_vector_get_validity(c.duckdb_data_chunk_get_vector(input, 0));
    const mb = c.duckdb_vector_get_validity(c.duckdb_data_chunk_get_vector(input, 1));
    if (ma == null and mb == null) return;
    for (0..n) |r| {
        const va = ma == null or c.duckdb_validity_row_is_valid(ma, r);
        const vb = mb == null or c.duckdb_validity_row_is_valid(mb, r);
        if (va and vb) continue;
        if (va) {
            out[r] = in[0][r];
        } else if (vb) {
            out[r] = in[1][r];
        } else {
            c.duckdb_vector_ensure_validity_writable(output);
            c.duckdb_validity_set_row_invalid(c.duckdb_vector_get_validity(output), r);
        }
    }
}

fn registerAll(con: c.duckdb_connection) !void {
    const dbl = c.duckdb_create_logical_type(c.DUCKDB_TYPE_DOUBLE);
    defer {
        var t = dbl;
        c.duckdb_destroy_logical_type(&t);
    }
    for (ops, 0..) |op, i| {
        for ([_]Kind{ .rul, .zig }, 0..) |kind, k| {
            const slot = i * 2 + k;
            impls[slot] = .{ .kind = kind, .op = i };
            var buf: [32]u8 = undefined;
            const name = try std.fmt.bufPrintSentinel(&buf, "{s}_{s}", .{ @tagName(kind), op.name }, 0);
            var f = c.duckdb_create_scalar_function();
            c.duckdb_scalar_function_set_name(f, name.ptr);
            for (0..op.arity) |_| c.duckdb_scalar_function_add_parameter(f, dbl);
            c.duckdb_scalar_function_set_return_type(f, dbl);
            c.duckdb_scalar_function_set_function(f, scalarCb);
            c.duckdb_scalar_function_set_extra_info(f, &impls[slot], null);
            const st = c.duckdb_register_scalar_function(con, f);
            c.duckdb_destroy_scalar_function(&f);
            if (st != c.DuckDBSuccess) {
                std.debug.print("cannot register {s}\n", .{name});
                return error.Register;
            }
        }
    }
}

pub fn exec(con: c.duckdb_connection, sql: []const u8) !void {
    var buf: [4096]u8 = undefined;
    const z = try std.fmt.bufPrintSentinel(&buf, "{s}", .{sql}, 0);
    var res: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&res);
    if (c.duckdb_query(con, z.ptr, &res) != c.DuckDBSuccess) {
        std.debug.print("query failed: {s}\n  {s}\n", .{ sql, c.duckdb_result_error(&res) });
        return error.Query;
    }
}

/// SQL for one call: built-in (null prefix) or one of our functions, on the given argument texts.
fn callSql(a: std.mem.Allocator, oi: usize, prefix: ?[]const u8, args: []const []const u8) ![]const u8 {
    const op = ops[oi];
    if (prefix) |p| {
        var s = try std.fmt.allocPrint(a, "{s}_{s}(", .{ p, op.name });
        for (args[0..op.arity], 0..) |x, k| s = try std.fmt.allocPrint(a, "{s}{s}{s}", .{ s, if (k == 0) "" else ", ", x });
        return std.fmt.allocPrint(a, "{s})", .{s});
    }
    var s: []const u8 = op.builtin;
    const marks = [_][]const u8{ "$1", "$2", "$3" };
    for (args[0..op.arity], 0..) |x, k| s = try std.mem.replaceOwned(u8, a, s, marks[k], x);
    return s;
}

/// One DOUBLE column, fully fetched: raw values and a per-row valid flag.
const Column = struct {
    vals: []f64,
    valid: []bool,
    len: usize,
};

/// Runs `sql` (one DOUBLE column) and fetches every row. Returns null and the error text on failure.
fn fetchColumn(a: std.mem.Allocator, con: c.duckdb_connection, sql: []const u8, cap: usize, err_out: *[]const u8) !?Column {
    const z = try a.dupeSentinel(u8, sql, 0);
    defer a.free(z);
    var res: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&res);
    if (c.duckdb_query(con, z.ptr, &res) != c.DuckDBSuccess) {
        err_out.* = try a.dupe(u8, std.mem.span(c.duckdb_result_error(&res)));
        return null;
    }
    var col = Column{ .vals = try a.alloc(f64, cap), .valid = try a.alloc(bool, cap), .len = 0 };
    while (true) {
        var ch = c.duckdb_fetch_chunk(res);
        if (ch == null) break;
        defer c.duckdb_destroy_data_chunk(&ch);
        const n: usize = @intCast(c.duckdb_data_chunk_get_size(ch));
        if (n == 0) break;
        const v = c.duckdb_data_chunk_get_vector(ch, 0);
        const data: [*]const f64 = @ptrCast(@alignCast(c.duckdb_vector_get_data(v)));
        const mask = c.duckdb_vector_get_validity(v);
        if (col.len + n > cap) return error.TooManyRows;
        for (0..n) |i| {
            col.vals[col.len + i] = data[i];
            col.valid[col.len + i] = mask == null or c.duckdb_validity_row_is_valid(mask, i);
        }
        col.len += n;
    }
    const e = c.duckdb_result_error(&res);
    if (e != null) {
        err_out.* = try a.dupe(u8, std.mem.span(e));
        return null;
    }
    return col;
}

fn freeColumn(a: std.mem.Allocator, col: Column) void {
    a.free(col.vals);
    a.free(col.valid);
}

fn bits(x: f64) u64 {
    return @bitCast(x);
}

// ---------------------------------------------------------------- 1. SIMD tail

fn tailCheck(big: std.mem.Allocator) !usize {
    std.debug.print("\n== 1. SIMD tail: Rul kernel vs scalar reference, lengths 0..70 and 2040..2056 ==\n", .{});
    const max = 2056;
    var bufs: [3][]f64 = undefined;
    var prng = std.Random.DefaultPrng.init(7);
    for (&bufs) |*b| {
        b.* = try big.alloc(f64, max);
        for (b.*) |*x| x.* = (prng.random().float(f64) * 2 - 1) * 1e3;
    }
    defer for (bufs) |b| big.free(b);
    const got = try big.alloc(f64, max + 8);
    defer big.free(got);
    const want = try big.alloc(f64, max + 8);
    defer big.free(want);
    var bad: usize = 0;
    const in = [3][*]const f64{ bufs[0].ptr, bufs[1].ptr, bufs[2].ptr };
    for (ops, 0..) |op, oi| {
        var op_bad: usize = 0;
        var n: usize = 0;
        while (n <= max) : (n = if (n == 70) 2040 else n + 1) {
            @memset(got, -7.25); // sentinel: must survive past n
            @memset(want, -7.25);
            if (callRul(oi, in, got.ptr, n) != 0) {
                op_bad += 1;
                continue;
            }
            zigScalar(oi, in, want.ptr, n);
            for (0..n + 8) |i| {
                if (bits(got[i]) != bits(want[i])) {
                    if (op_bad < 3) std.debug.print("  {s} n={d} i={d}: {x:0>16} want {x:0>16}\n", .{ op.name, n, i, bits(got[i]), bits(want[i]) });
                    op_bad += 1;
                }
            }
        }
        if (op_bad != 0) std.debug.print("{s}: {d} bad values\n", .{ op.name, op_bad });
        bad += op_bad;
    }
    std.debug.print("tail mismatches (incl. writes past n): {d}\n", .{bad});
    return bad;
}

// ---------------------------------------------------------------- 2. special values

const specials = [_][]const u8{
    "0.0",                "'-0.0'",                    "1.0",                      "-1.0",
    "2.5",                "-2.5",                      "0.5",                      "-0.5",
    "1e300",              "'4.9406564584124654e-324'", "'1.7976931348623157e308'", "'2.2250738585072014e-308'",
    "'nan'",              "'-nan'",                    "'inf'",                    "'-inf'",
    "4503599627370497.0", "-4503599627370497.5",       "1e-310",
};
/// Second arguments for binary ops, third arguments for muladd.
const partners = [_][]const u8{ "0.0", "'-0.0'", "1.0", "-2.5", "'nan'", "'inf'", "'-inf'", "1e300" };
const thirds = [_][]const u8{ "0.0", "'-0.0'", "'nan'", "'-inf'" };

/// Result of one SQL cell as text: hex bits, NULL, or the error.
fn cellText(a: std.mem.Allocator, con: c.duckdb_connection, expr: []const u8) ![]const u8 {
    const sql = try std.fmt.allocPrint(a, "SELECT {s}", .{expr});
    var err: []const u8 = "";
    const col = try fetchColumn(a, con, sql, 4, &err) orelse {
        const nl = std.mem.indexOfScalar(u8, err, '\n') orelse err.len;
        return std.fmt.allocPrint(a, "ERROR {s}", .{err[0..@min(nl, 60)]});
    };
    if (!col.valid[0]) return "NULL";
    return std.fmt.allocPrint(a, "{x:0>16} ({e})", .{ bits(col.vals[0]), col.vals[0] });
}

fn probe(a: std.mem.Allocator, con: c.duckdb_connection) !usize {
    std.debug.print("\n== 2. Special values through SQL: built-in vs rul_ (only differences are listed) ==\n", .{});
    var diffs: usize = 0;
    for (ops, 0..) |op, oi| {
        var cases: usize = 0;
        var op_diffs: usize = 0;
        for (specials) |s1| {
            const p2: []const []const u8 = if (op.arity >= 2) &partners else &.{"0"};
            for (p2) |s2| {
                const p3: []const []const u8 = if (op.arity == 3) &thirds else &.{"0"};
                for (p3) |s3| {
                    var args: [3][]const u8 = undefined;
                    for ([_][]const u8{ s1, s2, s3 }, 0..) |s, k| args[k] = try std.fmt.allocPrint(a, "CAST({s} AS DOUBLE)", .{s});
                    const bi = try cellText(a, con, try callSql(a, oi, null, &args));
                    const rl = try cellText(a, con, try callSql(a, oi, "rul", &args));
                    cases += 1;
                    if (!std.mem.eql(u8, bi, rl)) {
                        op_diffs += 1;
                        if (op_diffs <= 8) {
                            std.debug.print("  {s}({s}", .{ op.name, s1 });
                            if (op.arity >= 2) std.debug.print(", {s}", .{s2});
                            if (op.arity == 3) std.debug.print(", {s}", .{s3});
                            std.debug.print("): built-in {s} | rul {s}\n", .{ bi, rl });
                        }
                    }
                }
            }
        }
        std.debug.print("{s:<7} {d:>4} cases, {d} differences\n", .{ op.name, cases, op_diffs });
        diffs += op_diffs;
    }
    std.debug.print("special-value differences: {d}\n", .{diffs});
    return diffs;
}

// ---------------------------------------------------------------- 3. bulk bit-exact

fn bitExact(big: std.mem.Allocator, a: std.mem.Allocator, con: c.duckdb_connection, rows: usize) !usize {
    std.debug.print("\n== 3. Bit-exact over table t, {d} rows, threads=1, raw bits + NULL mask ==\n", .{rows});
    try exec(con, "SET threads = 1");
    const args = [_][]const u8{ "x", "y", "z" };
    var total_bad: usize = 0;
    for (ops, 0..) |op, oi| {
        var cols: [3]Column = undefined;
        var hashes: [3]u64 = undefined;
        for ([_]?[]const u8{ null, "rul", "zig" }, 0..) |prefix, k| {
            const sql = try std.fmt.allocPrint(a, "SELECT {s} FROM t", .{try callSql(a, oi, prefix, &args)});
            var err: []const u8 = "";
            cols[k] = (try fetchColumn(big, con, sql, rows, &err)) orelse {
                std.debug.print("{s}: {s}\n", .{ sql, err });
                return error.Query;
            };
            var h = std.hash.Wyhash.init(0);
            for (0..cols[k].len) |i| {
                const v: u64 = if (cols[k].valid[i]) bits(cols[k].vals[i]) else 0;
                h.update(std.mem.asBytes(&v));
                h.update(std.mem.asBytes(&cols[k].valid[i]));
            }
            hashes[k] = h.final();
        }
        defer for (cols) |cl| freeColumn(big, cl);
        for (1..3) |k| {
            var bad: usize = 0;
            if (cols[k].len != cols[0].len) bad += 1;
            for (0..@min(cols[k].len, cols[0].len)) |i| {
                const vb = cols[0].valid[i];
                const ok = vb == cols[k].valid[i] and (!vb or bits(cols[0].vals[i]) == bits(cols[k].vals[i]));
                if (!ok) {
                    if (bad < 3) std.debug.print("  {s} row {d}: built-in {x:0>16} {s} {x:0>16}\n", .{ op.name, i, bits(cols[0].vals[i]), if (k == 1) "rul" else "zig", bits(cols[k].vals[i]) });
                    bad += 1;
                }
            }
            if (k == 1) total_bad += bad;
            std.debug.print("{s:<7} vs {s}_: {d} mismatched rows, hash {x:0>16} vs {x:0>16}\n", .{ op.name, if (k == 1) "rul" else "zig", bad, hashes[0], hashes[k] });
        }
    }
    return total_bad;
}

// ---------------------------------------------------------------- 4. timing in DuckDB

pub fn nowNs(io: std.Io) i128 {
    return @intCast(std.Io.Clock.awake.now(io).nanoseconds);
}

pub const Stat = struct { med: f64, p95: f64 };

pub fn stat(xs: []f64) Stat {
    std.mem.sort(f64, xs, {}, std.sort.asc(f64));
    const p95_i = @min(xs.len - 1, (xs.len * 95 + 99) / 100 - 1);
    const med = if (xs.len % 2 == 1) xs[xs.len / 2] else (xs[xs.len / 2 - 1] + xs[xs.len / 2]) / 2;
    return .{ .med = med, .p95 = xs[p95_i] };
}

/// 3 warm-up runs, then `reps` timed runs.
pub fn timeQuery(io: std.Io, con: c.duckdb_connection, sql: []const u8, reps: usize, scratch: []f64) !Stat {
    for (0..3) |_| try exec(con, sql);
    for (0..reps) |r| {
        const t0 = nowNs(io);
        try exec(con, sql);
        scratch[r] = @as(f64, @floatFromInt(nowNs(io) - t0)) / 1e6;
    }
    return stat(scratch[0..reps]);
}

fn timing(a: std.mem.Allocator, io: std.Io, con: c.duckdb_connection, rows: usize, reps: usize, threads: usize) !void {
    std.debug.print("\n== 4. In DuckDB: SELECT sum(f(..)) FROM t, {d} rows, threads={d}, median (p95) of {d} runs, ms ==\n", .{ rows, threads, reps });
    try exec(con, try std.fmt.allocPrint(a, "SET threads = {d}", .{threads}));
    const scratch = try a.alloc(f64, reps);
    const args = [_][]const u8{ "x", "y", "z" };
    const base = try timeQuery(io, con, "SELECT sum(x), sum(y), sum(z) FROM t", reps, scratch);
    std.debug.print("reading and summing the columns alone: {d:.2} ms\n", .{base.med});
    std.debug.print("{s:<7} {s:>16} {s:>16} {s:>16} | {s:>9} {s:>9}\n", .{ "op", "built-in", "rul_", "zig_", "zig/rul", "bi/rul" });
    for (0..ops.len) |oi| {
        var st: [3]Stat = undefined;
        for ([_]?[]const u8{ null, "rul", "zig" }, 0..) |prefix, k| {
            const sql = try std.fmt.allocPrint(a, "SELECT sum({s}) FROM t", .{try callSql(a, oi, prefix, &args)});
            st[k] = try timeQuery(io, con, sql, reps, scratch);
        }
        var cells: [3][]const u8 = undefined;
        for (st, 0..) |s, k| cells[k] = try std.fmt.allocPrint(a, "{d:.2} ({d:.2})", .{ s.med, s.p95 });
        std.debug.print("{s:<7} {s:>16} {s:>16} {s:>16} | {d:>8.2}x {d:>8.2}x\n", .{ ops[oi].name, cells[0], cells[1], cells[2], st[2].med / st[1].med, st[0].med / st[1].med });
    }
}

// ---------------------------------------------------------------- 5. kernel only

/// Cost of one Rul call that does no work, with `arity` input buffers of 2048 rows.
fn noopNs(io: std.Io, arity: usize, in: [3][*]const f64, out: [*]f64, iters: usize) !f64 {
    // Rul refuses two slots that point at the same buffer, so each input gets its own.
    const a = c.rul_slice_t{ .ptr = in[0], .byte_len = 2048 * 8 };
    const b = c.rul_slice_t{ .ptr = in[1], .byte_len = 2048 * 8 };
    const d = c.rul_slice_t{ .ptr = in[2], .byte_len = 2048 * 8 };
    var o = c.rul_slice_mut_t{ .ptr = out, .byte_len = 2048 * 8 };
    const t0 = nowNs(io);
    for (0..iters) |_| {
        const st = switch (arity) {
            1 => c.rul_noop_f64(&a, &o, 2048).status,
            2 => c.rul_noop2_f64(&a, &b, &o, 2048).status,
            else => c.rul_noop3_f64(&a, &b, &d, &o, 2048).status,
        };
        if (st != 0) return error.RulTrap;
    }
    return @as(f64, @floatFromInt(nowNs(io) - t0)) / @as(f64, @floatFromInt(iters));
}

fn kernelOnly(io: std.Io, big: std.mem.Allocator, reps: usize) !void {
    std.debug.print("\n== 5. Kernel only, no DuckDB: ns per element, median of {d} (>1x means Rul is faster) ==\n", .{reps});
    const max_len: usize = 4 << 20;
    var bufs: [3][]f64 = undefined;
    var prng = std.Random.DefaultPrng.init(42);
    for (&bufs) |*b| {
        b.* = try big.alloc(f64, max_len);
        for (b.*) |*x| x.* = (prng.random().float(f64) + 0.5) * 1e3;
    }
    defer for (bufs) |b| big.free(b);
    const out = try big.alloc(f64, max_len);
    defer big.free(out);
    const in = [3][*]const f64{ bufs[0].ptr, bufs[1].ptr, bufs[2].ptr };
    const scratch = try big.alloc(f64, reps);
    defer big.free(scratch);

    // Cost of one call that does no work, per number of input buffers (ABI checks, context pool, landing pad).
    var noops: [3]f64 = undefined;
    for (0..3) |k| {
        for (0..reps) |r| scratch[r] = try noopNs(io, k + 1, in, out.ptr, 1 << 20);
        noops[k] = stat(scratch).med;
    }
    std.debug.print("empty Rul call, ns: 1 input {d:.1}, 2 inputs {d:.1}, 3 inputs {d:.1}\n", .{ noops[0], noops[1], noops[2] });

    std.debug.print("rul_ = whole call; rul_-call = rul_ minus the empty call, i.e. the kernel alone\n", .{});
    std.debug.print("{s:<7} {s:>8} {s:>9} {s:>10} {s:>9} {s:>8} {s:>13} {s:>10}\n", .{ "op", "len", "rul_", "rul_-call", "zig_", "zig/rul", "zig/rul-call", "call share" });
    for (ops, 0..) |op, oi| {
        for ([_]usize{ 2048, 16384, 65536, max_len }) |len| {
            const iters: usize = @max(1, (32 << 20) / len);
            var med: [2]f64 = undefined;
            for (0..2) |k| {
                for (0..reps) |r| {
                    const t0 = nowNs(io);
                    for (0..iters) |_| {
                        if (k == 0) {
                            if (callRul(oi, in, out.ptr, len) != 0) return error.RulTrap;
                        } else zigLoop(oi, in, out.ptr, len);
                        std.mem.doNotOptimizeAway(out[len - 1]);
                    }
                    scratch[r] = @as(f64, @floatFromInt(nowNs(io) - t0)) / @as(f64, @floatFromInt(iters * len));
                }
                med[k] = stat(scratch).med;
            }
            const call_per_elem = noops[op.arity - 1] / @as(f64, @floatFromInt(len));
            const kern = med[0] - call_per_elem;
            std.debug.print("{s:<7} {d:>8} {d:>9.3} {d:>10.3} {d:>9.3} {d:>7.2}x {d:>12.2}x {d:>9.1}%\n", .{ op.name, len, med[0], kern, med[1], med[1] / med[0], med[1] / kern, call_per_elem / med[0] * 100 });
        }
    }
}

// ---------------------------------------------------------------- 6. many threads

fn manyThreads(a: std.mem.Allocator, con: c.duckdb_connection) !void {
    std.debug.print("\n== 6. 100 DuckDB threads calling Rul (its context pool has 64 slots) ==\n", .{});
    try exec(con, "SET threads = 100");
    var err: []const u8 = "";
    const sql = "SELECT count(*)::DOUBLE FROM t WHERE rul_mul(x, y) IS DISTINCT FROM x * y OR rul_sqrt(x) IS DISTINCT FROM sqrt(x)";
    if (try fetchColumn(a, con, sql, 4, &err)) |col| {
        std.debug.print("rows that differ with threads=100: {d}\n", .{col.vals[0]});
    } else std.debug.print("ERROR: {s}\n", .{err});
}

pub fn main(init: std.process.Init) !void {
    const arena = init.arena.allocator();
    const big = std.heap.page_allocator;
    const argv = try init.minimal.args.toSlice(arena);
    const rows: usize = if (argv.len > 1) try std.fmt.parseInt(usize, argv[1], 10) else 1_000_000;
    const reps: usize = if (argv.len > 2) try std.fmt.parseInt(usize, argv[2], 10) else 10;
    // Third argument: which stages to run, e.g. "1" or "4"; all of them by default.
    const stages: []const u8 = if (argv.len > 3) argv[3] else "1234";

    var db: c.duckdb_database = null;
    if (c.duckdb_open(null, &db) != c.DuckDBSuccess) return error.Open;
    defer c.duckdb_close(&db);
    var con: c.duckdb_connection = null;
    if (c.duckdb_connect(db, &con) != c.DuckDBSuccess) return error.Connect;
    defer c.duckdb_disconnect(&con);

    const cpus = std.Thread.getCpuCount() catch 1;
    std.debug.print("DuckDB {s}, rows={d}, reps={d}, cpus={d}\n", .{ c.duckdb_library_version(), rows, reps, cpus });
    try registerAll(con);
    try hash.register(con);
    try cmp.register(con);
    try agg.register(con);

    if (std.mem.indexOfScalar(u8, stages, '1') == null) {
        var any_bad = false;
        if (std.mem.indexOfScalar(u8, stages, '2') != null) {
            const cbad = try cmp.run(arena, init.io, big, con, rows, reps, cpus);
            std.debug.print("\nRESULT stage 2: mismatches {d}\n", .{cbad});
            any_bad = any_bad or cbad != 0;
        }
        if (std.mem.indexOfScalar(u8, stages, '3') != null) {
            const abad = try agg.run(arena, init.io, big, con, rows, reps, cpus);
            std.debug.print("\nRESULT stage 3: mismatches {d}\n", .{abad});
            any_bad = any_bad or abad != 0;
        }
        if (std.mem.indexOfScalar(u8, stages, '4') != null) {
            const hbad = try hash.run(arena, init.io, big, con, rows, reps, cpus);
            std.debug.print("\nRESULT stage 4: mismatches {d}\n", .{hbad});
            any_bad = any_bad or hbad != 0;
        }
        if (any_bad) std.process.exit(1);
        return;
    }

    const tail_bad = try tailCheck(big);
    const probe_diffs = try probe(arena, con);

    // Fixed seed. x: signed values over 40 decades, every 1000th row NULL, halves, integers near 2^52.
    // y: same spread, 0.0 and -0.0 every 1000th row (division by zero), some NULLs. z: another spread.
    try exec(con, "SELECT setseed(0.42)");
    try exec(con, try std.fmt.allocPrint(arena,
        \\CREATE TABLE t AS SELECT
        \\  CASE WHEN i % 1000 = 0 THEN NULL
        \\       WHEN i % 1000 = 1 THEN (i % 97) - 48.5
        \\       WHEN i % 1000 = 2 THEN 4503599627370496.0 + (i % 7) - 3.5
        \\       ELSE (random() * 2 - 1) * pow(10, floor(random() * 40) - 20) END::DOUBLE AS x,
        \\  CASE WHEN i % 1000 = 3 THEN 0.0 WHEN i % 1000 = 4 THEN -0.0 WHEN i % 777 = 5 THEN NULL
        \\       ELSE (random() * 2 - 1) * pow(10, floor(random() * 40) - 20) END::DOUBLE AS y,
        \\  ((random() * 2 - 1) * pow(10, floor(random() * 20) - 10))::DOUBLE AS z
        \\FROM range({d}) r(i)
    , .{rows}));

    const bad = try bitExact(big, arena, con, rows);
    try timing(arena, init.io, con, rows, reps, 1);
    if (cpus > 1) try timing(arena, init.io, con, rows, reps, cpus);
    try kernelOnly(init.io, big, reps);
    try manyThreads(arena, con);

    var cbad: usize = 0;
    if (std.mem.indexOfScalar(u8, stages, '2') != null) cbad = try cmp.run(arena, init.io, big, con, rows, reps, cpus);
    var abad: usize = 0;
    if (std.mem.indexOfScalar(u8, stages, '3') != null) abad = try agg.run(arena, init.io, big, con, rows, reps, cpus);
    var hbad: usize = 0;
    if (std.mem.indexOfScalar(u8, stages, '4') != null) hbad = try hash.run(arena, init.io, big, con, rows, reps, cpus);

    std.debug.print("\nRESULT stage 1: tail mismatches {d}, special-value differences {d}, bulk mismatched rows {d}\n", .{ tail_bad, probe_diffs, bad });
    if (std.mem.indexOfScalar(u8, stages, '2') != null) std.debug.print("RESULT stage 2: mismatches {d}\n", .{cbad});
    if (std.mem.indexOfScalar(u8, stages, '3') != null) std.debug.print("RESULT stage 3: mismatches {d}\n", .{abad});
    if (std.mem.indexOfScalar(u8, stages, '4') != null) std.debug.print("RESULT stage 4: mismatches {d}\n", .{hbad});
    if (bad != 0 or tail_bad != 0 or cbad != 0 or abad != 0 or hbad != 0) std.process.exit(1);
}
