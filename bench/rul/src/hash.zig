//! Stage 4 of the Rul plan: DuckDB's hash(BIGINT) as a Rul kernel.
//!
//! DuckDB 2.0.1 hashes a BIGINT with the MurmurHash64 finaliser and gives NULL a fixed hash, so
//! hash() never returns NULL. Rul only has a scalar loop for i64 (no SIMD), which makes this the
//! test of Rul's scalar code path.

const std = @import("std");
const c = @import("c");
const m = @import("main.zig");

const MURMUR_M: u64 = 0xd6e8feb86659fd93;
/// What DuckDB 2.0.1 returns for hash(NULL).
pub const NULL_HASH: u64 = 0xbf58476d1ce4e5b9;

pub inline fn murmur(x0: u64) u64 {
    var x = x0;
    x ^= x >> 32;
    x *%= MURMUR_M;
    x ^= x >> 32;
    x *%= MURMUR_M;
    x ^= x >> 32;
    return x;
}

/// The "C" baseline: a plain loop, compiled by LLVM for this CPU.
fn zigHash(in: []const u64, out: []u64) void {
    for (in, out) |x, *o| o.* = murmur(x);
}

/// unrolled: the Rul loop written with 4 rows per iteration, to see how much of the gap is loop overhead.
fn rulHash(in: [*]const u64, out: [*]u64, n: usize, unrolled: bool) i32 {
    const a = c.rul_slice_t{ .ptr = in, .byte_len = n * 8 };
    var o = c.rul_slice_mut_t{ .ptr = out, .byte_len = n * 8 };
    const r = if (unrolled) c.rul_hash4_i64(&a, &o, @intCast(n)) else c.rul_hash_i64(&a, &o, @intCast(n));
    return r.status;
}

const Kind = enum { rul, rul4, zig };
var kinds = [_]Kind{ .rul, .rul4, .zig };
const fn_names = [_][*:0]const u8{ "rul_hash", "rul_hash4", "zig_hash" };

fn hashCb(info: c.duckdb_function_info, input: c.duckdb_data_chunk, output: c.duckdb_vector) callconv(.c) void {
    const kind: *const Kind = @ptrCast(@alignCast(c.duckdb_scalar_function_get_extra_info(info)));
    const n: usize = @intCast(c.duckdb_data_chunk_get_size(input));
    if (n == 0) return;
    const v = c.duckdb_data_chunk_get_vector(input, 0);
    const in: [*]const u64 = @ptrCast(@alignCast(c.duckdb_vector_get_data(v)));
    const out: [*]u64 = @ptrCast(@alignCast(c.duckdb_vector_get_data(output)));
    switch (kind.*) {
        .rul, .rul4 => {
            const st = rulHash(in, out, n, kind.* == .rul4);
            if (st != 0) {
                var buf: [64]u8 = undefined;
                const msg = std.fmt.bufPrintSentinel(&buf, "rul kernel failed with status {d}", .{st}, 0) catch "rul kernel failed";
                c.duckdb_scalar_function_set_error(info, msg.ptr);
                return;
            }
        },
        .zig => zigHash(in[0..n], out[0..n]),
    }
    // hash() is never NULL: a NULL input gets the fixed NULL hash (the data under it is garbage).
    const mask = c.duckdb_vector_get_validity(v);
    if (mask == null) return;
    for (0..n) |r| {
        if (!c.duckdb_validity_row_is_valid(mask, r)) out[r] = NULL_HASH;
    }
}

pub fn register(con: c.duckdb_connection) !void {
    const bigint = c.duckdb_create_logical_type(c.DUCKDB_TYPE_BIGINT);
    const ubigint = c.duckdb_create_logical_type(c.DUCKDB_TYPE_UBIGINT);
    defer {
        var t1 = bigint;
        var t2 = ubigint;
        c.duckdb_destroy_logical_type(&t1);
        c.duckdb_destroy_logical_type(&t2);
    }
    for (fn_names, 0..) |name, k| {
        var f = c.duckdb_create_scalar_function();
        defer c.duckdb_destroy_scalar_function(&f);
        c.duckdb_scalar_function_set_name(f, name);
        c.duckdb_scalar_function_add_parameter(f, bigint);
        c.duckdb_scalar_function_set_return_type(f, ubigint);
        // NULL rows reach the callback, like the built-in, so it can give them NULL_HASH.
        c.duckdb_scalar_function_set_special_handling(f);
        c.duckdb_scalar_function_set_function(f, hashCb);
        c.duckdb_scalar_function_set_extra_info(f, &kinds[k], null);
        if (c.duckdb_register_scalar_function(con, f) != c.DuckDBSuccess) return error.Register;
    }
}

/// Lengths around the loop's edges, compared with the Zig reference; a guard value catches writes past n.
fn tailCheck(big: std.mem.Allocator) !usize {
    const cap = 4096 + 8;
    const in = try big.alloc(u64, cap);
    defer big.free(in);
    const out = try big.alloc(u64, cap);
    defer big.free(out);
    var prng = std.Random.DefaultPrng.init(7);
    for (in) |*x| x.* = prng.random().int(u64);
    in[0] = 0;
    in[1] = @bitCast(@as(i64, -1));
    in[2] = @bitCast(@as(i64, std.math.minInt(i64)));
    in[3] = @bitCast(@as(i64, std.math.maxInt(i64)));
    var bad: usize = 0;
    for ([_]bool{ false, true }) |unrolled| {
        var n: usize = 0;
        while (n <= 4096) : (n += if (n < 70 or (n >= 2040 and n < 2056)) 1 else 997) {
            @memset(out, 0xdeadbeef);
            if (rulHash(in.ptr, out.ptr, n, unrolled) != 0) return error.RulTrap;
            for (0..n) |i| {
                if (out[i] != murmur(in[i])) bad += 1;
            }
            for (n..cap) |i| {
                if (out[i] != 0xdeadbeef) bad += 1;
            }
        }
    }
    // Over the loop bound (1,000,000 iterations) the kernel must trap rather than stop early.
    const big_in = try big.alloc(u64, 1_000_001);
    defer big.free(big_in);
    const big_out = try big.alloc(u64, 1_000_001);
    defer big.free(big_out);
    @memset(big_in, 1);
    const st = rulHash(big_in.ptr, big_out.ptr, big_in.len, false);
    std.debug.print("call with 1,000,001 rows (over the loop bound): status {d}\n", .{st});
    if (st == 0) bad += 1;
    return bad;
}

const First = struct { k: ?i64, vals: [4]u64 };

/// Every row of th: built-in hash(k), rul_hash(k), zig_hash(k), compared bit for bit in the same row.
fn bitExact(a: std.mem.Allocator, con: c.duckdb_connection, rows: usize) !usize {
    try m.exec(con, "SET threads = 1");
    const sql = "SELECT hash(k), rul_hash(k), rul_hash4(k), zig_hash(k), k FROM th";
    const names = [_][]const u8{ "hash", "rul_hash", "rul_hash4", "zig_hash" };
    var res: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&res);
    if (c.duckdb_query(con, sql, &res) != c.DuckDBSuccess) {
        std.debug.print("query failed: {s}\n", .{c.duckdb_result_error(&res)});
        return error.Query;
    }
    var bad = [4]usize{ 0, 0, 0, 0 };
    var nulls: usize = 0;
    var seen: usize = 0;
    var first: ?First = null;
    var h = [4]std.hash.Wyhash{ .init(0), .init(0), .init(0), .init(0) };
    while (true) {
        var ch = c.duckdb_fetch_chunk(res);
        if (ch == null) break;
        defer c.duckdb_destroy_data_chunk(&ch);
        const n: usize = @intCast(c.duckdb_data_chunk_get_size(ch));
        if (n == 0) break;
        var cols: [4][*]const u64 = undefined;
        for (0..4) |k| {
            const v = c.duckdb_data_chunk_get_vector(ch, k);
            cols[k] = @ptrCast(@alignCast(c.duckdb_vector_get_data(v)));
            // hash() must never be NULL.
            const mask = c.duckdb_vector_get_validity(v);
            if (mask != null) {
                for (0..n) |r| {
                    if (!c.duckdb_validity_row_is_valid(mask, r)) bad[k] += 1;
                }
            }
            h[k].update(std.mem.sliceAsBytes(cols[k][0..n]));
        }
        const kv = c.duckdb_data_chunk_get_vector(ch, 4);
        const kd: [*]const i64 = @ptrCast(@alignCast(c.duckdb_vector_get_data(kv)));
        const km = c.duckdb_vector_get_validity(kv);
        for (0..n) |r| {
            const kval: ?i64 = if (km == null or c.duckdb_validity_row_is_valid(km, r)) kd[r] else null;
            if (kval == null) nulls += 1;
            for (1..4) |k| {
                if (cols[k][r] != cols[0][r]) {
                    bad[k] += 1;
                    if (first == null) first = .{ .k = kval, .vals = .{ cols[0][r], cols[1][r], cols[2][r], cols[3][r] } };
                }
            }
        }
        seen += n;
    }
    std.debug.print("rows {d} (NULL {d}) of {d}\n", .{ seen, nulls, rows });
    const h0 = h[0].final();
    for (1..4) |k| std.debug.print("hash vs {s:<10}: {d} mismatched rows, hash {x:0>16} vs {x:0>16}\n", .{ names[k], bad[k], h0, h[k].final() });
    if (bad[0] != 0) std.debug.print("built-in hash returned {d} NULLs\n", .{bad[0]});
    if (first) |f| std.debug.print("first mismatch: k={?d} built-in {x} rul {x} rul4 {x} zig {x}\n", .{ f.k, f.vals[0], f.vals[1], f.vals[2], f.vals[3] });
    _ = a;
    if (seen != rows) return error.RowCount;
    return bad[0] + bad[1] + bad[2];
}

fn timing(a: std.mem.Allocator, io: std.Io, con: c.duckdb_connection, rows: usize, reps: usize, threads: usize) !void {
    std.debug.print("\n-- In DuckDB: SELECT bit_xor(f(k)) FROM th, {d} rows, threads={d}, median (p95) of {d} runs, ms\n", .{ rows, threads, reps });
    try m.exec(con, try std.fmt.allocPrint(a, "SET threads = {d}", .{threads}));
    const scratch = try a.alloc(f64, reps);
    const base = try m.timeQuery(io, con, "SELECT bit_xor(k) FROM th", reps, scratch);
    std.debug.print("reading the column alone: {d:.2} ms\n", .{base.med});
    const fs = [_][]const u8{ "hash", "rul_hash", "rul_hash4", "zig_hash" };
    var st: [4]m.Stat = undefined;
    for (fs, 0..) |f, k| st[k] = try m.timeQuery(io, con, try std.fmt.allocPrint(a, "SELECT bit_xor({s}(k)) FROM th", .{f}), reps, scratch);
    for (fs, 0..) |f, k| {
        std.debug.print("{s:<10} {d:>8.2} ({d:.2})", .{ f, st[k].med, st[k].p95 });
        if (k > 0) std.debug.print("   zig/this {d:.2}x, built-in/this {d:.2}x", .{ st[3].med / st[k].med, st[0].med / st[k].med });
        std.debug.print("\n", .{});
    }
}

/// The kernel alone, outside DuckDB, with and without the cost of the call.
fn kernelOnly(io: std.Io, big: std.mem.Allocator, reps: usize) !void {
    std.debug.print("\n-- Kernel only, no DuckDB: ns per element, median of {d} (>1x means Rul is faster)\n", .{reps});
    const max_len: usize = 1_000_000; // the Rul loop bound
    const in = try big.alloc(u64, max_len);
    defer big.free(in);
    const out = try big.alloc(u64, max_len);
    defer big.free(out);
    var prng = std.Random.DefaultPrng.init(42);
    for (in) |*x| x.* = prng.random().int(u64);
    const scratch = try big.alloc(f64, reps);
    defer big.free(scratch);

    const a = c.rul_slice_t{ .ptr = in.ptr, .byte_len = 2048 * 8 };
    var o = c.rul_slice_mut_t{ .ptr = out.ptr, .byte_len = 2048 * 8 };
    const iters: usize = 1 << 20;
    for (0..reps) |r| {
        const t0 = m.nowNs(io);
        for (0..iters) |_| {
            if (c.rul_noop_i64(&a, &o, 2048).status != 0) return error.RulTrap;
        }
        scratch[r] = @as(f64, @floatFromInt(m.nowNs(io) - t0)) / @as(f64, @floatFromInt(iters));
    }
    const noop = m.stat(scratch).med;
    std.debug.print("empty Rul call with one i64 input: {d:.1} ns\n", .{noop});
    std.debug.print("{s:<6} {s:>8} {s:>9} {s:>10} {s:>9} {s:>8} {s:>13} {s:>10}\n", .{ "rul", "len", "rul_", "rul_-call", "zig_", "zig/rul", "zig/rul-call", "call share" });
    for ([_]bool{ false, true }) |unrolled| for ([_]usize{ 2048, 16384, 65536, max_len }) |len| {
        const reps_in: usize = @max(1, (32 << 20) / len);
        var med: [2]f64 = undefined;
        for (0..2) |k| {
            for (0..reps) |r| {
                const t0 = m.nowNs(io);
                for (0..reps_in) |_| {
                    if (k == 0) {
                        if (rulHash(in.ptr, out.ptr, len, unrolled) != 0) return error.RulTrap;
                    } else zigHash(in[0..len], out[0..len]);
                    std.mem.doNotOptimizeAway(out[len - 1]);
                }
                scratch[r] = @as(f64, @floatFromInt(m.nowNs(io) - t0)) / @as(f64, @floatFromInt(reps_in * len));
            }
            med[k] = m.stat(scratch).med;
        }
        const call = noop / @as(f64, @floatFromInt(len));
        const kern = med[0] - call;
        std.debug.print("{s:<6} {d:>8} {d:>9.3} {d:>10.3} {d:>9.3} {d:>7.2}x {d:>12.2}x {d:>9.1}%\n", .{ if (unrolled) "x4" else "plain", len, med[0], kern, med[1], med[1] / med[0], med[1] / kern, call / med[0] * 100 });
    };
}

/// Runs stage 4. Returns the number of mismatches (0 means bit-exact).
pub fn run(a: std.mem.Allocator, io: std.Io, big: std.mem.Allocator, con: c.duckdb_connection, rows: usize, reps: usize, cpus: usize) !usize {
    std.debug.print("\n==== Stage 4: hash(BIGINT) ====\n", .{});
    const tail_bad = try tailCheck(big);
    std.debug.print("tail mismatches (incl. writes past n): {d}\n", .{tail_bad});

    // Fixed data, no random(): edge values every 1000th row, NULLs, and the rest spread over all
    // 64-bit patterns (hash(i) gives them, split into positive and negative halves).
    try m.exec(con, try std.fmt.allocPrint(a,
        \\CREATE OR REPLACE TABLE th AS SELECT
        \\  CASE i % 1000 WHEN 0 THEN NULL WHEN 1 THEN 0 WHEN 2 THEN -1 WHEN 3 THEN 1
        \\       WHEN 4 THEN 9223372036854775807 WHEN 5 THEN -9223372036854775808
        \\       WHEN 6 THEN (i % 4096) - 2048
        \\       ELSE (hash(i) >> 1)::BIGINT * (1 - 2 * (hash(i + 1) & 1)::BIGINT) END::BIGINT AS k
        \\FROM range({d}) r(i)
    , .{rows}));
    std.debug.print("\n-- Bit-exact over th, threads=1, raw bits, NULL rows included\n", .{});
    const bad = try bitExact(a, con, rows);
    try timing(a, io, con, rows, reps, 1);
    if (cpus > 1) try timing(a, io, con, rows, reps, cpus);
    try kernelOnly(io, big, reps);
    return bad + tail_bad;
}
