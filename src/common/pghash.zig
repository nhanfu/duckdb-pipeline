const std = @import("std");
const c = @import("c");

pub const int4_name = "duck_pg_hash_int4";
pub const int8_name = "duck_pg_hash_int8";
pub const text_name = "duck_pg_hash_text";

const partition_seed: u64 = 0x7A5B22367996DCFD;
const combine_const: u64 = 0x49a0f4dd15e5a8e3;

fn rot(x: u32, k: u5) u32 {
    return std.math.rotl(u32, x, k);
}

fn mix(a: *u32, b: *u32, cc: *u32) void {
    a.* -%= cc.*;
    a.* ^= rot(cc.*, 4);
    cc.* +%= b.*;
    b.* -%= a.*;
    b.* ^= rot(a.*, 6);
    a.* +%= cc.*;
    cc.* -%= b.*;
    cc.* ^= rot(b.*, 8);
    b.* +%= a.*;
    a.* -%= cc.*;
    a.* ^= rot(cc.*, 16);
    cc.* +%= b.*;
    b.* -%= a.*;
    b.* ^= rot(a.*, 19);
    a.* +%= cc.*;
    cc.* -%= b.*;
    cc.* ^= rot(b.*, 4);
    b.* +%= a.*;
}

fn final(a: *u32, b: *u32, cc: *u32) void {
    cc.* ^= b.*;
    cc.* -%= rot(b.*, 14);
    a.* ^= cc.*;
    a.* -%= rot(cc.*, 11);
    b.* ^= a.*;
    b.* -%= rot(a.*, 25);
    cc.* ^= b.*;
    cc.* -%= rot(b.*, 16);
    a.* ^= cc.*;
    a.* -%= rot(cc.*, 4);
    b.* ^= a.*;
    b.* -%= rot(a.*, 14);
    cc.* ^= b.*;
    cc.* -%= rot(b.*, 24);
}

pub fn hashUint32(k: u32, seed: u64) u64 {
    var a: u32 = 0x9e3779b9 +% 4 +% 3923095;
    var b = a;
    var cc = a;
    if (seed != 0) {
        a +%= @truncate(seed >> 32);
        b +%= @truncate(seed);
        mix(&a, &b, &cc);
    }
    a +%= k;
    final(&a, &b, &cc);
    return (@as(u64, b) << 32) | cc;
}

fn load32(p: []const u8) u32 {
    return std.mem.readInt(u32, p[0..4], .little);
}

pub fn hashBytes(k: []const u8, seed: u64) u64 {
    var len: u32 = @intCast(k.len);
    var a: u32 = 0x9e3779b9 +% len +% 3923095;
    var b = a;
    var cc = a;
    if (seed != 0) {
        a +%= @truncate(seed >> 32);
        b +%= @truncate(seed);
        mix(&a, &b, &cc);
    }
    var p = k;
    while (len >= 12) {
        a +%= load32(p[0..4]);
        b +%= load32(p[4..8]);
        cc +%= load32(p[8..12]);
        mix(&a, &b, &cc);
        p = p[12..];
        len -= 12;
    }
    if (len >= 11) cc +%= @as(u32, p[10]) << 24;
    if (len >= 10) cc +%= @as(u32, p[9]) << 16;
    if (len >= 9) cc +%= @as(u32, p[8]) << 8;
    if (len >= 8) {
        b +%= load32(p[4..8]);
        a +%= load32(p[0..4]);
    } else {
        if (len >= 7) b +%= @as(u32, p[6]) << 16;
        if (len >= 6) b +%= @as(u32, p[5]) << 8;
        if (len >= 5) b +%= p[4];
        if (len >= 4) {
            a +%= load32(p[0..4]);
        } else {
            if (len >= 3) a +%= @as(u32, p[2]) << 16;
            if (len >= 2) a +%= @as(u32, p[1]) << 8;
            if (len >= 1) a +%= p[0];
        }
    }
    final(&a, &b, &cc);
    return (@as(u64, b) << 32) | cc;
}

pub fn rowHashInt4(v: i32) u64 {
    return hashUint32(@bitCast(v), partition_seed) +% combine_const;
}

pub fn rowHashInt8(v: i64) u64 {
    var lo: u32 = @truncate(@as(u64, @bitCast(v)));
    const hi: u32 = @truncate(@as(u64, @bitCast(v)) >> 32);
    lo ^= if (v >= 0) hi else ~hi;
    return hashUint32(lo, partition_seed) +% combine_const;
}

pub fn rowHashText(v: []const u8) u64 {
    return hashBytes(v, partition_seed) +% combine_const;
}

fn hashInt4Fn(info: c.duckdb_function_info, input: c.duckdb_data_chunk, output: c.duckdb_vector) callconv(.c) void {
    _ = info;
    const n = c.duckdb_data_chunk_get_size(input);
    const vec = c.duckdb_data_chunk_get_vector(input, 0);
    const data: [*]const i32 = @ptrCast(@alignCast(c.duckdb_vector_get_data(vec)));
    const valid = c.duckdb_vector_get_validity(vec);
    const out: [*]u64 = @ptrCast(@alignCast(c.duckdb_vector_get_data(output)));
    for (0..n) |i| out[i] = if (valid != null and !c.duckdb_validity_row_is_valid(valid, i)) 0 else rowHashInt4(data[i]);
}

fn hashInt8Fn(info: c.duckdb_function_info, input: c.duckdb_data_chunk, output: c.duckdb_vector) callconv(.c) void {
    _ = info;
    const n = c.duckdb_data_chunk_get_size(input);
    const vec = c.duckdb_data_chunk_get_vector(input, 0);
    const data: [*]const i64 = @ptrCast(@alignCast(c.duckdb_vector_get_data(vec)));
    const valid = c.duckdb_vector_get_validity(vec);
    const out: [*]u64 = @ptrCast(@alignCast(c.duckdb_vector_get_data(output)));
    for (0..n) |i| out[i] = if (valid != null and !c.duckdb_validity_row_is_valid(valid, i)) 0 else rowHashInt8(data[i]);
}

fn hashTextFn(info: c.duckdb_function_info, input: c.duckdb_data_chunk, output: c.duckdb_vector) callconv(.c) void {
    _ = info;
    const n = c.duckdb_data_chunk_get_size(input);
    const vec = c.duckdb_data_chunk_get_vector(input, 0);
    const data: [*]c.duckdb_string_t = @ptrCast(@alignCast(c.duckdb_vector_get_data(vec)));
    const valid = c.duckdb_vector_get_validity(vec);
    const out: [*]u64 = @ptrCast(@alignCast(c.duckdb_vector_get_data(output)));
    for (0..n) |i| {
        if (valid != null and !c.duckdb_validity_row_is_valid(valid, i)) {
            out[i] = 0;
            continue;
        }
        const s = &data[i];
        const len = c.duckdb_string_t_length(s.*);
        const ptr = c.duckdb_string_t_data(s);
        out[i] = rowHashText(ptr[0..len]);
    }
}

fn register(conn: c.duckdb_connection, name: [:0]const u8, arg: c.duckdb_type, f: c.duckdb_scalar_function_t) bool {
    var fun = c.duckdb_create_scalar_function();
    defer c.duckdb_destroy_scalar_function(&fun);
    c.duckdb_scalar_function_set_name(fun, name.ptr);
    var in_t = c.duckdb_create_logical_type(arg);
    defer c.duckdb_destroy_logical_type(&in_t);
    var out_t = c.duckdb_create_logical_type(c.DUCKDB_TYPE_UBIGINT);
    defer c.duckdb_destroy_logical_type(&out_t);
    c.duckdb_scalar_function_add_parameter(fun, in_t);
    c.duckdb_scalar_function_set_return_type(fun, out_t);
    c.duckdb_scalar_function_set_special_handling(fun);
    c.duckdb_scalar_function_set_function(fun, f);
    return c.duckdb_register_scalar_function(conn, fun) == c.DuckDBSuccess;
}

pub fn registerHashes(conn: c.duckdb_connection) bool {
    return register(conn, int4_name, c.DUCKDB_TYPE_INTEGER, hashInt4Fn) and
        register(conn, int8_name, c.DUCKDB_TYPE_BIGINT, hashInt8Fn) and
        register(conn, text_name, c.DUCKDB_TYPE_VARCHAR, hashTextFn);
}
