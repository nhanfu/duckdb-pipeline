//! Stage 3 of the Rul plan: min, max, sum and avg over DOUBLE as DuckDB aggregate functions.
//!
//! Each DuckDB chunk (up to 2048 rows) goes to one Rul reduction (ReduceMin, ReduceMax, ReduceSum),
//! and the shim folds the per-chunk result into the aggregate state.
//!
//! What DuckDB 2.0.1 does, and what the shim adds around the Rul kernel:
//!   - min/max order NaN above +inf and treat NaN = NaN. When values tie (0.0 and -0.0, two NaNs
//!     with different signs), the row read last wins. Rul's ReduceMin/Max skip NaN and keep an
//!     arbitrary one of two tied zeros. So: a chunk result of 0 makes the shim look back for the
//!     last zero; a result of +inf (or NaN) makes it redo the chunk in plain Zig, with DuckDB's rule.
//!     The max kernel returns +inf as soon as the chunk holds a NaN, so those chunks are redone.
//!   - sum adds the rows one by one. Rul's ReduceSum has a fixed 8-lane order instead, so it cannot
//!     match DuckDB bit for bit. It must match a Zig sum written with the same 8 lanes, and its error
//!     against an exact sum is compared with DuckDB's error.
//!   - NULL rows are skipped. Rul has no NULL, so in a chunk with NULLs the shim copies the column
//!     and puts a neutral value in each NULL row (0.0 for sum, +inf for min, -inf for max).
//!   - With GROUP BY, DuckDB hands one state per row. That path is plain Zig, row by row.
//! SQL names: rul_agg_min, rul_agg_max, rul_agg_sum, rul_agg_avg (rul_min/rul_max are stage 1's
//! scalar functions). The zig_agg_* functions run through the same shim, with a Zig loop in place of the Rul kernel.

const std = @import("std");
const c = @import("c");
const m = @import("main.zig");

const Agg = enum { sum, avg, min, max };
const Kind = enum { rul, zig };
const Impl = struct { kind: Kind, agg: Agg };
const aggs = [_]Agg{ .sum, .avg, .min, .max };
var impls: [aggs.len * 2]Impl = undefined;

const VEC = 2048; // DuckDB's vector size
const inf = std.math.inf(f64);

/// The aggregate state. cnt counts the non-NULL rows; cnt = 0 gives NULL.
const State = extern struct { val: f64, cnt: u64 };

/// How often the shim's slow paths ran (for the report; not part of the timing).
const Counters = struct {
    copied: std.atomic.Value(u64) = .init(0), // chunk had NULLs: copied with neutral values
    zero: std.atomic.Value(u64) = .init(0), // result 0: looked back for the last zero
    redo: std.atomic.Value(u64) = .init(0), // NaN or +inf: chunk redone in Zig
    grouped: std.atomic.Value(u64) = .init(0), // one state per row (GROUP BY): row by row in Zig
    chunks: std.atomic.Value(u64) = .init(0),
    fn reset(s: *Counters) void {
        inline for (.{ "copied", "zero", "redo", "grouped", "chunks" }) |f| @field(s, f).store(0, .monotonic);
    }
    fn print(s: *Counters) void {
        std.debug.print("  shim paths: chunks {d}, copied for NULLs {d}, zero look-back {d}, redone in Zig {d}, grouped {d}\n", .{ s.chunks.load(.monotonic), s.copied.load(.monotonic), s.zero.load(.monotonic), s.redo.load(.monotonic), s.grouped.load(.monotonic) });
    }
};
var counters: Counters = .{};
/// Off during timing, so the counters' shared cache line does not slow the threads.
var counting: bool = true;

fn bump(f: *std.atomic.Value(u64)) void {
    if (counting) _ = f.fetchAdd(1, .monotonic);
}

// ---------------------------------------------------------------- DuckDB's order

/// a < b in DuckDB's DOUBLE order: NaN is above everything and equal to itself.
fn duckLt(a: f64, b: f64) bool {
    if (std.math.isNan(a)) return false;
    if (std.math.isNan(b)) return true;
    return a < b;
}

/// Folds one value into a min/max state the way DuckDB does: a tie replaces (the later row wins).
fn take(agg: Agg, cur: f64, x: f64) bool {
    return if (agg == .min) !duckLt(cur, x) else !duckLt(x, cur);
}

fn validRow(mask: ?[*]const u64, r: usize) bool {
    const mk = mask orelse return true;
    return (mk[r >> 6] >> @intCast(r & 63)) & 1 == 1;
}

/// The reference: DuckDB's min/max over the valid rows, row by row. null when no row is valid.
fn duckMinMax(agg: Agg, data: [*]const f64, mask: ?[*]const u64, n: usize) ?f64 {
    var have = false;
    var best: f64 = 0;
    for (0..n) |r| {
        if (!validRow(mask, r)) continue;
        if (!have or take(agg, best, data[r])) best = data[r];
        have = true;
    }
    return if (have) best else null;
}

// ---------------------------------------------------------------- the reductions

fn rulReduce(f: anytype, p: [*]const f64, n: usize) f64 {
    const s = c.rul_slice_t{ .ptr = p, .byte_len = n * 8 };
    const r = f(&s, @intCast(n));
    if (r.status != 0) std.debug.panic("rul reduction failed with status {d}", .{r.status});
    return @bitCast(r.bits);
}

const V8 = @Vector(8, f64);

/// Rul's ReduceSum order, written in Zig: acc[k & 7] += x[k], then the fixed fold.
fn zigSum8(p: [*]const f64, n: usize) f64 {
    var acc: V8 = @splat(0.0);
    var k: usize = 0;
    while (k + 8 <= n) : (k += 8) acc += p[k..][0..8].*;
    var a: [8]f64 = acc;
    while (k < n) : (k += 1) a[k & 7] += p[k];
    return (((a[0] + a[1]) + (a[2] + a[3])) + (a[4] + a[5])) + (a[6] + a[7]);
}

/// Smallest value, NaN skipped; +inf when there is none (like ReduceMin).
fn zigMin(p: [*]const f64, n: usize) f64 {
    var acc = [4]V8{ @splat(inf), @splat(inf), @splat(inf), @splat(inf) };
    var k: usize = 0;
    while (k + 32 <= n) : (k += 32) {
        inline for (0..4) |j| acc[j] = @min(acc[j], @as(V8, p[k + 8 * j ..][0..8].*));
    }
    var r = @reduce(.Min, @min(@min(acc[0], acc[1]), @min(acc[2], acc[3])));
    while (k < n) : (k += 1) r = @min(r, p[k]);
    return r;
}

/// Largest value, NaN skipped, then +inf if a NaN was seen (like the Rul max kernel).
fn zigMax(p: [*]const f64, n: usize) f64 {
    var acc = [4]V8{ @splat(-inf), @splat(-inf), @splat(-inf), @splat(-inf) };
    var nan = [4]@Vector(8, bool){ @splat(false), @splat(false), @splat(false), @splat(false) };
    var k: usize = 0;
    while (k + 32 <= n) : (k += 32) {
        inline for (0..4) |j| {
            const x: V8 = p[k + 8 * j ..][0..8].*;
            acc[j] = @max(acc[j], x);
            nan[j] = @select(bool, x != x, @as(@Vector(8, bool), @splat(true)), nan[j]);
        }
    }
    var r = @reduce(.Max, @max(@max(acc[0], acc[1]), @max(acc[2], acc[3])));
    var any = @reduce(.Or, nan[0]) or @reduce(.Or, nan[1]) or @reduce(.Or, nan[2]) or @reduce(.Or, nan[3]);
    while (k < n) : (k += 1) {
        r = @max(r, p[k]);
        any = any or std.math.isNan(p[k]);
    }
    return if (any) inf else r;
}

fn reduce(kind: Kind, agg: Agg, p: [*]const f64, n: usize) f64 {
    return switch (kind) {
        .rul => switch (agg) {
            .sum, .avg => rulReduce(c.rul_rsum_f64, p, n),
            .min => rulReduce(c.rul_rmin_f64, p, n),
            .max => rulReduce(c.rul_rmax_f64, p, n),
        },
        .zig => switch (agg) {
            .sum, .avg => zigSum8(p, n),
            .min => zigMin(p, n),
            .max => zigMax(p, n),
        },
    };
}

/// Turns a chunk's min/max from the kernel into DuckDB's answer. buf holds the chunk with neutral
/// values in NULL rows; data/mask is the chunk as DuckDB gave it. At least one row is valid.
fn fixMinMax(agg: Agg, r: f64, buf: [*]const f64, data: [*]const f64, mask: ?[*]const u64, n: usize) f64 {
    if (std.math.isNan(r) or r == inf) {
        bump(&counters.redo);
        return duckMinMax(agg, data, mask, n).?;
    }
    if (r == 0) {
        // Every row is >= 0 (min) or <= 0 (max), so DuckDB keeps the last zero, with its sign.
        bump(&counters.zero);
        var i = n;
        while (i > 0) {
            i -= 1;
            if (buf[i] == 0) return buf[i];
        }
        unreachable;
    }
    return r;
}

/// One chunk into one state: the whole path of rul_*/zig_* for an aggregate without GROUP BY.
/// Also used by the checks outside DuckDB.
fn chunkInto(kind: Kind, agg: Agg, st: *State, data: [*]const f64, mask: ?[*]const u64, n: usize, tmp: *[VEC]f64) void {
    var valid = n;
    var buf = data;
    if (mask) |mk| {
        var cnt: usize = 0;
        const words = n / 64;
        for (0..words) |w| cnt += @popCount(mk[w]);
        if (n % 64 != 0) cnt += @popCount(mk[words] & ((@as(u64, 1) << @intCast(n % 64)) - 1));
        valid = cnt;
        if (valid == 0) return;
        if (valid < n) {
            bump(&counters.copied);
            const neutral: f64 = switch (agg) {
                .sum, .avg => 0.0,
                .min => inf,
                .max => -inf,
            };
            for (0..n) |r| tmp[r] = if (validRow(mk, r)) data[r] else neutral;
            buf = tmp;
        }
    }
    const raw = reduce(kind, agg, buf, n);
    switch (agg) {
        .sum, .avg => st.val += raw,
        .min, .max => {
            const r = fixMinMax(agg, raw, buf, data, mask, n);
            if (st.cnt == 0 or take(agg, st.val, r)) st.val = r;
        },
    }
    st.cnt += valid;
}

// ---------------------------------------------------------------- DuckDB callbacks

fn stateSize(_: c.duckdb_function_info) callconv(.c) c.idx_t {
    return @sizeOf(State);
}

fn stateInit(_: c.duckdb_function_info, s: c.duckdb_aggregate_state) callconv(.c) void {
    const st: *State = @ptrCast(@alignCast(s));
    st.* = .{ .val = 0, .cnt = 0 };
}

threadlocal var tmp_buf: [VEC]f64 align(64) = undefined;

fn allSame(states: [*]const c.duckdb_aggregate_state, n: usize) bool {
    const p: [*]const usize = @ptrCast(states);
    const first: @Vector(8, usize) = @splat(p[0]);
    var k: usize = 0;
    while (k + 8 <= n) : (k += 8) {
        if (@reduce(.Or, @as(@Vector(8, usize), p[k..][0..8].*) != first)) return false;
    }
    while (k < n) : (k += 1) {
        if (p[k] != p[0]) return false;
    }
    return true;
}

fn update(info: c.duckdb_function_info, input: c.duckdb_data_chunk, states: [*c]c.duckdb_aggregate_state) callconv(.c) void {
    const impl: *const Impl = @ptrCast(@alignCast(c.duckdb_aggregate_function_get_extra_info(info)));
    const n: usize = @intCast(c.duckdb_data_chunk_get_size(input));
    if (n == 0) return;
    const v = c.duckdb_data_chunk_get_vector(input, 0);
    const data: [*]const f64 = @ptrCast(@alignCast(c.duckdb_vector_get_data(v)));
    const mask: ?[*]const u64 = c.duckdb_vector_get_validity(v);
    bump(&counters.chunks);
    if (n > VEC or !allSame(states, n)) {
        // GROUP BY: one state per row. Plain Zig, DuckDB's rule (sum adds row by row here).
        bump(&counters.grouped);
        for (0..n) |r| {
            if (!validRow(mask, r)) continue;
            const st: *State = @ptrCast(@alignCast(states[r]));
            const x = data[r];
            switch (impl.agg) {
                .sum, .avg => st.val += x,
                .min, .max => if (st.cnt == 0 or take(impl.agg, st.val, x)) {
                    st.val = x;
                },
            }
            st.cnt += 1;
        }
        return;
    }
    const st: *State = @ptrCast(@alignCast(states[0]));
    chunkInto(impl.kind, impl.agg, st, data, mask, n, &tmp_buf);
}

fn combine(info: c.duckdb_function_info, source: [*c]c.duckdb_aggregate_state, target: [*c]c.duckdb_aggregate_state, count: c.idx_t) callconv(.c) void {
    const impl: *const Impl = @ptrCast(@alignCast(c.duckdb_aggregate_function_get_extra_info(info)));
    for (0..@intCast(count)) |i| {
        const s: *const State = @ptrCast(@alignCast(source[i]));
        const t: *State = @ptrCast(@alignCast(target[i]));
        if (s.cnt == 0) continue;
        if (t.cnt == 0) {
            t.* = s.*;
            continue;
        }
        switch (impl.agg) {
            .sum, .avg => t.val += s.val,
            .min, .max => if (take(impl.agg, t.val, s.val)) {
                t.val = s.val;
            },
        }
        t.cnt += s.cnt;
    }
}

fn finalize(info: c.duckdb_function_info, source: [*c]c.duckdb_aggregate_state, result: c.duckdb_vector, count: c.idx_t, offset: c.idx_t) callconv(.c) void {
    const impl: *const Impl = @ptrCast(@alignCast(c.duckdb_aggregate_function_get_extra_info(info)));
    const out: [*]f64 = @ptrCast(@alignCast(c.duckdb_vector_get_data(result)));
    for (0..@intCast(count)) |i| {
        const s: *const State = @ptrCast(@alignCast(source[i]));
        const ri: usize = @intCast(offset + i);
        if (s.cnt == 0) {
            c.duckdb_vector_ensure_validity_writable(result);
            c.duckdb_validity_set_row_invalid(c.duckdb_vector_get_validity(result), ri);
            continue;
        }
        out[ri] = if (impl.agg == .avg) s.val / @as(f64, @floatFromInt(s.cnt)) else s.val;
    }
}

pub fn register(con: c.duckdb_connection) !void {
    const dbl = c.duckdb_create_logical_type(c.DUCKDB_TYPE_DOUBLE);
    defer {
        var t = dbl;
        c.duckdb_destroy_logical_type(&t);
    }
    for ([_]Kind{ .rul, .zig }, 0..) |kind, ki| for (aggs, 0..) |agg, ai| {
        const slot = ki * aggs.len + ai;
        impls[slot] = .{ .kind = kind, .agg = agg };
        var buf: [32]u8 = undefined;
        const name = try std.fmt.bufPrintSentinel(&buf, "{s}_agg_{s}", .{ @tagName(kind), @tagName(agg) }, 0);
        var f = c.duckdb_create_aggregate_function();
        defer c.duckdb_destroy_aggregate_function(&f);
        c.duckdb_aggregate_function_set_name(f, name.ptr);
        c.duckdb_aggregate_function_add_parameter(f, dbl);
        c.duckdb_aggregate_function_set_return_type(f, dbl);
        c.duckdb_aggregate_function_set_functions(f, stateSize, stateInit, update, combine, finalize);
        c.duckdb_aggregate_function_set_extra_info(f, &impls[slot], null);
        if (c.duckdb_register_aggregate_function(con, f) != c.DuckDBSuccess) {
            std.debug.print("cannot register {s}\n", .{name});
            return error.Register;
        }
    };
}

// ---------------------------------------------------------------- checks

fn bits(x: f64) u64 {
    return @bitCast(x);
}

/// Outside DuckDB: lengths around the SIMD edges. rul and zig sums must agree bit for bit; the
/// shim's min/max must equal DuckDB's rule (duckMinMax) on data with NaN, ±inf, ±0 and NULLs.
fn tailCheck(big: std.mem.Allocator) !usize {
    const cap = 4096;
    const data = try big.alloc(f64, cap);
    defer big.free(data);
    const maskw = try big.alloc(u64, cap / 64);
    defer big.free(maskw);
    var tmp: [VEC]f64 = undefined;
    var prng = std.Random.DefaultPrng.init(11);
    const rnd = prng.random();
    const specials = [_]f64{ 0.0, -0.0, std.math.nan(f64), -std.math.nan(f64), inf, -inf, 1.0, -1.0 };
    var bad: usize = 0;
    var cases: usize = 0;
    var tail_nan_sign: usize = 0;
    // mode 0: plain values; 1: specials sprinkled in; 2: specials only; 3: zeros only, mixed signs.
    for (0..4) |mode| for ([_]bool{ false, true }) |with_null| {
        var n: usize = 0;
        while (n <= VEC) : (n += if (n < 70 or (n >= 2030 and n < 2048)) 1 else 331) {
            for (data[0..n]) |*x| x.* = switch (mode) {
                0 => (rnd.float(f64) * 2 - 1) * std.math.pow(f64, 10, @floatFromInt(rnd.intRangeAtMost(i32, -8, 8))),
                1 => if (rnd.uintLessThan(u32, 20) == 0) specials[rnd.uintLessThan(usize, specials.len)] else rnd.float(f64) * 2 - 1,
                2 => specials[rnd.uintLessThan(usize, specials.len)],
                else => if (rnd.boolean()) 0.0 else -0.0,
            };
            for (maskw) |*w| w.* = if (with_null) rnd.int(u64) | rnd.int(u64) else ~@as(u64, 0);
            const mask: ?[*]const u64 = if (with_null) maskw.ptr else null;
            // Raw sums: the same 8-lane order, so the same bits.
            const rs = rulReduce(c.rul_rsum_f64, data.ptr, n);
            const zs = zigSum8(data.ptr, n);
            if (std.math.isNan(rs) and std.math.isNan(zs) and bits(rs) != bits(zs)) {
                tail_nan_sign += 1;
            } else if (bits(rs) != bits(zs)) {
                if (bad < 10) std.debug.print("  raw sum differs, mode {d}, n {d}\n", .{ mode, n });
                bad += 1;
            }
            for ([_]Agg{ .min, .max }) |agg| {
                const want = duckMinMax(agg, data.ptr, mask, n);
                for ([_]Kind{ .rul, .zig }) |kind| {
                    var st = State{ .val = 0, .cnt = 0 };
                    chunkInto(kind, agg, &st, data.ptr, mask, n, &tmp);
                    const got: ?f64 = if (st.cnt == 0) null else st.val;
                    cases += 1;
                    const same = if (want == null) got == null else (got != null and bits(got.?) == bits(want.?));
                    if (!same) {
                        if (bad < 10) std.debug.print("  {s}_{s} mode {d} n {d} nulls {}: got {?x} want {?x}\n", .{ @tagName(kind), @tagName(agg), mode, n, with_null, if (got) |g| bits(g) else null, if (want) |w| bits(w) else null });
                        bad += 1;
                    }
                }
            }
        }
    };
    std.debug.print("outside DuckDB: {d} min/max cases against DuckDB's rule, raw sums rul vs zig; {d} differ (plus {d} raw sums where both are NaN with a different sign)\n", .{ cases, bad, tail_nan_sign });
    return bad;
}

const Cell = struct { null: bool, v: f64 };

/// Runs a one-row query and returns its DOUBLE columns.
fn row(a: std.mem.Allocator, con: c.duckdb_connection, sql: []const u8, out: []Cell) !void {
    const z = try a.dupeSentinel(u8, sql, 0);
    defer a.free(z);
    var res: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&res);
    if (c.duckdb_query(con, z.ptr, &res) != c.DuckDBSuccess) {
        std.debug.print("query failed: {s}\n  {s}\n", .{ sql, c.duckdb_result_error(&res) });
        return error.Query;
    }
    var ch = c.duckdb_fetch_chunk(res);
    if (ch == null) return error.NoRow;
    defer c.duckdb_destroy_data_chunk(&ch);
    for (out, 0..) |*o, k| {
        const v = c.duckdb_data_chunk_get_vector(ch, k);
        const d: [*]const f64 = @ptrCast(@alignCast(c.duckdb_vector_get_data(v)));
        const mk = c.duckdb_vector_get_validity(v);
        o.* = .{ .null = mk != null and !c.duckdb_validity_row_is_valid(mk, 0), .v = d[0] };
    }
}

fn sameCell(x: Cell, y: Cell) bool {
    return x.null == y.null and (x.null or bits(x.v) == bits(y.v));
}

/// For sum/avg against DuckDB on tiny inputs: the same bits, except that two NaNs count as equal
/// (which NaN comes out depends on the order of the additions). Returns 0 same, 1 NaN sign only, 2 differ.
fn sumDiff(x: Cell, y: Cell) u2 {
    if (sameCell(x, y)) return 0;
    if (!x.null and !y.null and std.math.isNan(x.v) and std.math.isNan(y.v)) return 1;
    return 2;
}

const agg_sql = "min(x), rul_agg_min(x), zig_agg_min(x), max(x), rul_agg_max(x), zig_agg_max(x), sum(x), rul_agg_sum(x), zig_agg_sum(x), avg(x), rul_agg_avg(x), zig_agg_avg(x)";

const Tally = struct { cases: usize = 0, minmax: usize = 0, rulzig: usize = 0, rz_nan_sign: usize = 0, sum: usize = 0, nan_sign: usize = 0 };

/// Compares one query's 12 columns. min/max: all three the same bits. sum/avg: rul = zig bits,
/// and against DuckDB when `sum_exact` (inputs where the order of the additions cannot matter).
fn judge(t: *Tally, label: []const u8, r: [12]Cell, sum_exact: bool) void {
    t.cases += 1;
    var bad = false;
    for ([_]usize{ 0, 3 }) |k| {
        if (!sameCell(r[k], r[k + 1]) or !sameCell(r[k], r[k + 2])) {
            t.minmax += 1;
            bad = true;
        }
    }
    for ([_]usize{ 6, 9 }) |k| {
        switch (sumDiff(r[k + 1], r[k + 2])) {
            0 => {},
            1 => t.rz_nan_sign += 1,
            else => {
                t.rulzig += 1;
                bad = true;
            },
        }
        if (sum_exact) switch (sumDiff(r[k], r[k + 1])) {
            0 => {},
            1 => t.nan_sign += 1,
            else => {
                t.sum += 1;
                bad = true;
            },
        };
    }
    if (bad and t.minmax + t.rulzig + t.sum <= 12) {
        std.debug.print("  {s}:", .{label});
        for (r) |x| if (x.null) std.debug.print(" NULL", .{}) else std.debug.print(" {x}", .{bits(x.v)});
        std.debug.print("\n", .{});
    }
}

fn printTally(name: []const u8, t: Tally) void {
    std.debug.print("{s}: {d} queries; min/max differ {d}; rul vs zig sum/avg differ {d} (plus {d} NaN sign only); sum/avg vs DuckDB differ {d} (plus {d} NaN sign only)\n", .{ name, t.cases, t.minmax, t.rulzig, t.rz_nan_sign, t.sum, t.nan_sign });
}

/// Every sequence of 0 to 3 values from a set of special values, through DuckDB, threads=1.
fn probe(a: std.mem.Allocator, con: c.duckdb_connection) !Tally {
    try m.exec(con, "SET threads = 1");
    const vals = [_][]const u8{ "NULL", "0.0", "'-0.0'", "'nan'", "'-nan'", "'inf'", "'-inf'", "1.0", "-1.0", "2.5" };
    var t: Tally = .{};
    var r: [12]Cell = undefined;
    try row(a, con, "SELECT " ++ agg_sql ++ " FROM (SELECT 1.0::DOUBLE AS x WHERE false)", &r);
    judge(&t, "no rows", r, true);
    for (1..4) |len| {
        var idx = [3]usize{ 0, 0, 0 };
        while (true) {
            var sb: std.ArrayList(u8) = .empty;
            try sb.appendSlice(a, "SELECT " ++ agg_sql ++ " FROM (VALUES ");
            for (0..len) |k| try sb.print(a, "{s}({s}::DOUBLE)", .{ if (k > 0) ", " else "", vals[idx[k]] });
            try sb.appendSlice(a, ") t(x)");
            try row(a, con, sb.items, &r);
            judge(&t, sb.items[sb.items.len - 60 ..], r, true);
            // next sequence
            var k: usize = 0;
            while (k < len) : (k += 1) {
                idx[k] += 1;
                if (idx[k] < vals.len) break;
                idx[k] = 0;
            }
            if (k == len) break;
        }
    }
    printTally("special values, 0 to 3 rows", t);
    return t;
}

/// Longer inputs over several chunks, threads=1: ties of ±0 and NaN that fall on different
/// chunks, all-NULL chunks, then GROUP BY (the row-by-row path).
fn chunkCases(a: std.mem.Allocator, con: c.duckdb_connection) !Tally {
    try m.exec(con, "SET threads = 1");
    try m.exec(con,
        \\CREATE OR REPLACE TABLE tk AS SELECT i,
        \\  CASE WHEN i % 2 = 0 THEN 0.0::DOUBLE ELSE '-0.0'::DOUBLE END AS z,
        \\  CASE WHEN i % 3 = 0 THEN '-0.0'::DOUBLE WHEN i % 3 = 1 THEN 0.0::DOUBLE ELSE i::DOUBLE END AS zp,
        \\  CASE WHEN i % 3 = 0 THEN '-0.0'::DOUBLE WHEN i % 3 = 1 THEN 0.0::DOUBLE ELSE -i::DOUBLE END AS zn,
        \\  CASE WHEN i % 997 = 5 THEN (CASE WHEN i % 2 = 0 THEN 'nan'::DOUBLE ELSE '-nan'::DOUBLE END) ELSE i * 0.5 - 2000 END::DOUBLE AS n1,
        \\  CASE WHEN i % 2 = 0 THEN 'nan'::DOUBLE ELSE '-nan'::DOUBLE END AS n2,
        \\  CASE i % 3 WHEN 0 THEN 'inf'::DOUBLE WHEN 1 THEN 'nan'::DOUBLE ELSE '-inf'::DOUBLE END AS n3,
        \\  CASE i % 4 WHEN 0 THEN 'inf'::DOUBLE WHEN 1 THEN '-inf'::DOUBLE ELSE i::DOUBLE END AS n4,
        \\  CASE WHEN i % 7 = 0 THEN i * 1.25 ELSE NULL END::DOUBLE AS u1,
        \\  CASE WHEN i BETWEEN 2048 AND 4095 THEN NULL ELSE i * 1.5 - 7000 END::DOUBLE AS u2,
        \\  NULL::DOUBLE AS u3,
        \\  CASE WHEN i % 5 = 0 THEN NULL WHEN i % 5 = 1 THEN '-0.0'::DOUBLE WHEN i % 5 = 2 THEN 0.0::DOUBLE ELSE i::DOUBLE END AS u4
        \\FROM range(10000) r(i)
    );
    const cols = [_][]const u8{ "z", "zp", "zn", "n1", "n2", "n3", "n4", "u1", "u2", "u3", "u4" };
    const ends = [_]usize{ 1, 2, 3, 2047, 2048, 2049, 4095, 4096, 4097, 9999, 10000 };
    var t: Tally = .{};
    var r: [12]Cell = undefined;
    for (cols) |col| for (ends) |e| {
        const sql = try std.fmt.allocPrint(a, "SELECT {s} FROM (SELECT {s} AS x FROM tk WHERE i < {d})", .{ agg_sql, col, e });
        try row(a, con, sql, &r);
        // Sums of these columns are exact (integers, halves, ±0, ±inf, NaN), so any order gives the same value.
        judge(&t, sql, r, true);
    };
    printTally("chunk edges (11 columns x 11 lengths, up to 10000 rows)", t);
    return t;
}

/// GROUP BY over the big table: every group, every column, built-in against rul_/zig_.
fn grouped(a: std.mem.Allocator, con: c.duckdb_connection) !usize {
    try m.exec(con, "SET threads = 1");
    const sql = "SELECT count(*) FILTER (WHERE min IS DISTINCT FROM rmin OR min::VARCHAR <> rmin::VARCHAR OR max::VARCHAR <> rmax::VARCHAR OR max IS DISTINCT FROM rmax OR s IS DISTINCT FROM rs OR s::VARCHAR <> rs::VARCHAR OR s IS DISTINCT FROM zs), count(*) FROM (SELECT g, min(xs) AS min, rul_agg_min(xs) AS rmin, max(xs) AS max, rul_agg_max(xs) AS rmax, sum(xs) AS s, rul_agg_sum(xs) AS rs, zig_agg_sum(xs) AS zs FROM ta GROUP BY g)";
    var res: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&res);
    const z = try a.dupeSentinel(u8, sql, 0);
    if (c.duckdb_query(con, z.ptr, &res) != c.DuckDBSuccess) {
        std.debug.print("query failed: {s}\n", .{c.duckdb_result_error(&res)});
        return error.Query;
    }
    const diff: usize = @intCast(c.duckdb_value_int64(&res, 0, 0));
    const groups: usize = @intCast(c.duckdb_value_int64(&res, 1, 0));
    std.debug.print("GROUP BY g over ta.xs (row-by-row path): {d} groups, {d} differ from the built-ins\n", .{ groups, diff });
    return diff;
}

/// Exact-enough sums (f128) of column `col` over the prefixes i < k*rows/parts, k = 1..parts.
fn refSums(a: std.mem.Allocator, con: c.duckdb_connection, col: []const u8, rows: usize, parts: usize) ![]f128 {
    const sql = try std.fmt.allocPrintSentinel(a, "SELECT i, {s} FROM ta", .{col}, 0);
    var res: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&res);
    if (c.duckdb_query(con, sql.ptr, &res) != c.DuckDBSuccess) return error.Query;
    const part = try a.alloc(f128, parts);
    @memset(part, 0);
    const step = rows / parts;
    while (true) {
        var ch = c.duckdb_fetch_chunk(res);
        if (ch == null) break;
        defer c.duckdb_destroy_data_chunk(&ch);
        const n: usize = @intCast(c.duckdb_data_chunk_get_size(ch));
        if (n == 0) break;
        const iv: [*]const i64 = @ptrCast(@alignCast(c.duckdb_vector_get_data(c.duckdb_data_chunk_get_vector(ch, 0))));
        const xv = c.duckdb_data_chunk_get_vector(ch, 1);
        const x: [*]const f64 = @ptrCast(@alignCast(c.duckdb_vector_get_data(xv)));
        const mk = c.duckdb_vector_get_validity(xv);
        for (0..n) |r| {
            if (mk != null and !c.duckdb_validity_row_is_valid(mk, r)) continue;
            const p: usize = @intCast(@divTrunc(iv[r], @as(i64, @intCast(step))));
            if (p < parts) part[p] += x[r];
        }
    }
    for (1..parts) |k| part[k] += part[k - 1];
    return part;
}

/// The bulk checks over ta, threads=1: min/max bit for bit, rul_sum = zig_sum bit for bit, and the
/// error of each sum against an f128 sum on 16 prefixes of every column.
fn bulk(a: std.mem.Allocator, con: c.duckdb_connection, rows: usize) !usize {
    try m.exec(con, "SET threads = 1");
    const cols = [_][]const u8{ "xm", "xp", "xn", "xc", "xz" };
    var bad: usize = 0;
    std.debug.print("\n-- Bulk over ta ({d} rows), threads=1\n", .{rows});
    std.debug.print("{s:<4} {s:>10} | {s:>11} {s:>11} {s:>11} {s:>11} | {s:>12} {s:>13}\n", .{ "col", "rows", "min/max", "rul=zig", "rul err", "DuckDB err", "rul<=DuckDB", "rul/DuckDB" });
    const parts = 16;
    for (cols) |col| {
        const ref = try refSums(a, con, col, rows, parts);
        var mm_bad: usize = 0;
        var rz_bad: usize = 0;
        var rul_le: usize = 0;
        const ratio = try a.alloc(f64, parts);
        var max_rul: f64 = 0;
        var max_duck: f64 = 0;
        counters.reset();
        for (0..parts) |k| {
            const lim = (k + 1) * (rows / parts);
            var r: [12]Cell = undefined;
            try row(a, con, try std.fmt.allocPrint(a, "SELECT {s} FROM (SELECT {s} AS x FROM ta WHERE i < {d})", .{ agg_sql, col, lim }), &r);
            for ([_]usize{ 0, 3 }) |j| {
                if (!sameCell(r[j], r[j + 1]) or !sameCell(r[j], r[j + 2])) mm_bad += 1;
            }
            for ([_]usize{ 7, 10 }) |j| {
                if (!sameCell(r[j], r[j + 1])) rz_bad += 1;
            }
            // Error of each sum, in units of the last place of the exact sum.
            const exact: f64 = @floatCast(ref[k]);
            const ulp = std.math.floatEps(f64) * @max(@abs(exact), std.math.floatMin(f64));
            const e_duck: f64 = @floatCast(@abs(@as(f128, r[6].v) - ref[k]) / @as(f128, ulp));
            const e_rul: f64 = @floatCast(@abs(@as(f128, r[7].v) - ref[k]) / @as(f128, ulp));
            if (e_rul <= e_duck) rul_le += 1;
            ratio[k] = if (e_duck == 0) (if (e_rul == 0) 1 else inf) else e_rul / e_duck;
            max_rul = @max(max_rul, e_rul);
            max_duck = @max(max_duck, e_duck);
        }
        const med = m.stat(ratio).med;
        std.debug.print("{s:<4} {d:>10} | {d:>11} {d:>11} {d:>8.1} ulp {d:>8.1} ulp | {d:>7}/{d:<4} {d:>12.2}x\n", .{ col, rows, mm_bad, rz_bad, max_rul, max_duck, rul_le, parts, med });
        counters.print();
        bad += mm_bad + rz_bad;
    }
    std.debug.print("(err: largest error over the 16 prefixes; rul/DuckDB: median ratio of the two errors)\n", .{});
    return bad;
}

fn timing(a: std.mem.Allocator, io: std.Io, con: c.duckdb_connection, rows: usize, reps: usize, threads: usize) !void {
    std.debug.print("\n-- In DuckDB: SELECT f(x) FROM ta, {d} rows, threads={d}, median (p95) of {d} runs, ms\n", .{ rows, threads, reps });
    try m.exec(con, try std.fmt.allocPrint(a, "SET threads = {d}", .{threads}));
    const scratch = try a.alloc(f64, reps);
    std.debug.print("{s:<4} {s:<4} {s:>15} {s:>15} {s:>15} | {s:>8} {s:>8}\n", .{ "col", "f", "built-in", "rul_", "zig_", "zig/rul", "bi/rul" });
    for ([_][]const u8{ "xm", "xn" }) |col| {
        const base = try m.timeQuery(io, con, try std.fmt.allocPrint(a, "SELECT count({s}) FROM ta", .{col}), reps, scratch);
        std.debug.print("{s:<4} reading the column alone (count): {d:.2} ms\n", .{ col, base.med });
        for (aggs) |agg| {
            var st: [3]m.Stat = undefined;
            for ([_][]const u8{ "", "rul_agg_", "zig_agg_" }, 0..) |p, k| {
                st[k] = try m.timeQuery(io, con, try std.fmt.allocPrint(a, "SELECT {s}{s}({s}) FROM ta", .{ p, @tagName(agg), col }), reps, scratch);
            }
            var cells: [3][]const u8 = undefined;
            for (st, 0..) |s, k| cells[k] = try std.fmt.allocPrint(a, "{d:.2} ({d:.2})", .{ s.med, s.p95 });
            std.debug.print("{s:<4} {s:<4} {s:>15} {s:>15} {s:>15} | {d:>7.2}x {d:>7.2}x\n", .{ col, @tagName(agg), cells[0], cells[1], cells[2], st[2].med / st[1].med, st[0].med / st[1].med });
        }
    }
}

/// The reductions alone, outside DuckDB, without the shim. "rul-call" takes off an empty call.
fn kernelOnly(io: std.Io, big: std.mem.Allocator, reps: usize) !void {
    std.debug.print("\n-- Kernel only, no DuckDB: ns per row, median of {d} (>1x means Rul is faster)\n", .{reps});
    const max_len: usize = 1 << 20;
    const buf = try big.alloc(f64, max_len);
    defer big.free(buf);
    var prng = std.Random.DefaultPrng.init(3);
    for (buf) |*x| x.* = (prng.random().float(f64) * 2 - 1) * 1000;
    const scratch = try big.alloc(f64, reps);
    defer big.free(scratch);
    const s = c.rul_slice_t{ .ptr = buf.ptr, .byte_len = 2048 * 8 };
    const iters: usize = 1 << 20;
    for (0..reps) |r| {
        const t0 = m.nowNs(io);
        for (0..iters) |_| {
            const res = c.rul_rnoop_f64(&s, 2048);
            if (res.status != 0) return error.RulTrap;
            std.mem.doNotOptimizeAway(res.bits);
        }
        scratch[r] = @as(f64, @floatFromInt(m.nowNs(io) - t0)) / @as(f64, @floatFromInt(iters));
    }
    const noop = m.stat(scratch).med;
    std.debug.print("empty Rul call returning an f64: {d:.1} ns\n", .{noop});
    std.debug.print("{s:<4} {s:>8} {s:>9} {s:>10} {s:>8} | {s:>9} {s:>14}\n", .{ "op", "len", "rul", "rul-call", "zig", "zig/rul", "zig/rul-call" });
    for ([_]Agg{ .sum, .min, .max }) |agg| for ([_]usize{ 2048, 16384, 65536, max_len }) |len| {
        const reps_in: usize = @max(1, (32 << 20) / len);
        var med: [2]f64 = undefined;
        for ([_]Kind{ .rul, .zig }, 0..) |kind, k| {
            for (0..reps) |r| {
                const t0 = m.nowNs(io);
                for (0..reps_in) |_| std.mem.doNotOptimizeAway(reduce(kind, agg, buf.ptr, len));
                scratch[r] = @as(f64, @floatFromInt(m.nowNs(io) - t0)) / @as(f64, @floatFromInt(reps_in * len));
            }
            med[k] = m.stat(scratch).med;
        }
        const kern = med[0] - noop / @as(f64, @floatFromInt(len));
        std.debug.print("{s:<4} {d:>8} {d:>9.3} {d:>10.3} {d:>8.3} | {d:>8.2}x {d:>13.2}x\n", .{ @tagName(agg), len, med[0], kern, med[1], med[1] / med[0], med[1] / kern });
    };
}

/// Runs stage 3. Returns the number of mismatches that fail the gate (0 means it passes).
pub fn run(a: std.mem.Allocator, io: std.Io, big: std.mem.Allocator, con: c.duckdb_connection, rows: usize, reps: usize, cpus: usize) !usize {
    std.debug.print("\n==== Stage 3: min, max, sum, avg over DOUBLE ====\n", .{});
    counting = true;
    const tail_bad = try tailCheck(big);
    const pt = try probe(a, con);
    const ct = try chunkCases(a, con);

    // Fixed data. xm: signed, 14 decades. xp: [0, 1). xn: xm with a NULL every 1000th row.
    // xc: pairs that nearly cancel, so the sum is small next to the rows. xz: small integers, so
    // min = 0 in every chunk (the zero look-back), with a -0.0 now and then. xs: like xm, for GROUP BY.
    try m.exec(con, "SELECT setseed(0.33)");
    try m.exec(con, try std.fmt.allocPrint(a,
        \\CREATE OR REPLACE TABLE ta AS SELECT i, i % 97 AS g,
        \\  ((random() * 2 - 1) * pow(10, floor(random() * 14) - 5))::DOUBLE AS xm,
        \\  random()::DOUBLE AS xp,
        \\  CASE WHEN i % 1000 = 0 THEN NULL ELSE (random() * 2 - 1) * pow(10, floor(random() * 14) - 5) END::DOUBLE AS xn,
        \\  (CASE WHEN i % 2 = 0 THEN 1 ELSE -1 END * (1e6 + floor(i / 2)) + random() * 1e-3)::DOUBLE AS xc,
        \\  CASE WHEN i % 4999 = 3 THEN '-0.0'::DOUBLE ELSE floor(random() * 50)::DOUBLE END AS xz,
        \\  ((random() * 2 - 1) * pow(10, floor(random() * 14) - 5))::DOUBLE AS xs
        \\FROM range({d}) r(i)
    , .{rows}));
    counters.reset();
    const gbad = try grouped(a, con);
    counters.print();
    const bbad = try bulk(a, con, rows);
    counting = false;
    try timing(a, io, con, rows, reps, 1);
    if (cpus > 1) try timing(a, io, con, rows, reps, cpus);
    try kernelOnly(io, big, reps);
    counting = true;
    return tail_bad + pt.minmax + pt.rulzig + pt.sum + ct.minmax + ct.rulzig + ct.sum + gbad + bbad;
}
