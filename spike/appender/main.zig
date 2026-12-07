const std = @import("std");
const c = @import("c");

const Mode = enum { varchar, typed, chunk };

const table_ddl =
    "CREATE TABLE iot(device_id INTEGER, sensor_id SMALLINT, ts TIMESTAMP, value DOUBLE, quality SMALLINT, note VARCHAR)";

fn nowNs() i128 {
    var ts: std.os.linux.timespec = undefined;
    _ = std.os.linux.clock_gettime(.MONOTONIC, &ts);
    return @as(i128, ts.sec) * 1_000_000_000 + ts.nsec;
}

fn exec(conn: c.duckdb_connection, sql: [*:0]const u8) !void {
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, sql, &r) != c.DuckDBSuccess) {
        std.debug.print("lỗi SQL: {s}\n", .{std.mem.span(c.duckdb_result_error(&r))});
        return error.Sql;
    }
}

fn countRows(conn: c.duckdb_connection) !u64 {
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, "SELECT count(*) FROM iot", &r) != c.DuckDBSuccess) return error.Sql;
    return @intCast(c.duckdb_value_int64(&r, 0, 0));
}

fn tsMicros(i: u64) i64 {
    return 1_700_000_000_000_000 + @as(i64, @intCast(i));
}

fn runVarchar(app: c.duckdb_appender, n: u64) !void {
    var buf: [64]u8 = undefined;
    var nb: [64]u8 = undefined;
    var i: u64 = 0;
    while (i < n) : (i += 1) {
        _ = c.duckdb_appender_begin_row(app);
        const dev = try std.fmt.bufPrint(&buf, "{d}", .{i % 10000});
        _ = c.duckdb_append_varchar_length(app, dev.ptr, dev.len);
        const sen = try std.fmt.bufPrint(&buf, "{d}", .{i % 16});
        _ = c.duckdb_append_varchar_length(app, sen.ptr, sen.len);
        const tss = try std.fmt.bufPrint(&buf, "2026-12-07 10:{d:0>2}:{d:0>2}.{d:0>6}", .{ (i / 60000000) % 60, (i / 1000000) % 60, i % 1000000 });
        _ = c.duckdb_append_varchar_length(app, tss.ptr, tss.len);
        const val = try std.fmt.bufPrint(&buf, "{d}.5", .{i});
        _ = c.duckdb_append_varchar_length(app, val.ptr, val.len);
        const q = try std.fmt.bufPrint(&buf, "{d}", .{i % 4});
        _ = c.duckdb_append_varchar_length(app, q.ptr, q.len);
        if (i % 10 == 0) {
            _ = c.duckdb_append_null(app);
        } else {
            const note = try std.fmt.bufPrint(&nb, "n{d}", .{i});
            _ = c.duckdb_append_varchar_length(app, note.ptr, note.len);
        }
        _ = c.duckdb_appender_end_row(app);
    }
}

fn runTyped(conn: c.duckdb_connection, app: c.duckdb_appender, n: u64) !void {
    _ = conn;
    var nb: [64]u8 = undefined;
    var i: u64 = 0;
    while (i < n) : (i += 1) {
        _ = c.duckdb_appender_begin_row(app);
        _ = c.duckdb_append_int32(app, @intCast(i % 10000));
        _ = c.duckdb_append_int16(app, @intCast(i % 16));
        _ = c.duckdb_append_timestamp(app, .{ .micros = tsMicros(i) });
        _ = c.duckdb_append_double(app, @as(f64, @floatFromInt(i)) + 0.5);
        _ = c.duckdb_append_int16(app, @intCast(i % 4));
        if (i % 10 == 0) {
            _ = c.duckdb_append_null(app);
        } else {
            const note = try std.fmt.bufPrint(&nb, "n{d}", .{i});
            _ = c.duckdb_append_varchar_length(app, note.ptr, note.len);
        }
        _ = c.duckdb_appender_end_row(app);
    }
}

fn makeTypes(alloc_types: []c.duckdb_logical_type) void {
    alloc_types[0] = c.duckdb_create_logical_type(c.DUCKDB_TYPE_INTEGER);
    alloc_types[1] = c.duckdb_create_logical_type(c.DUCKDB_TYPE_SMALLINT);
    alloc_types[2] = c.duckdb_create_logical_type(c.DUCKDB_TYPE_TIMESTAMP);
    alloc_types[3] = c.duckdb_create_logical_type(c.DUCKDB_TYPE_DOUBLE);
    alloc_types[4] = c.duckdb_create_logical_type(c.DUCKDB_TYPE_SMALLINT);
    alloc_types[5] = c.duckdb_create_logical_type(c.DUCKDB_TYPE_VARCHAR);
}

fn runChunk(conn: c.duckdb_connection, app: c.duckdb_appender, n: u64) !void {
    _ = conn;
    var types: [6]c.duckdb_logical_type = undefined;
    makeTypes(&types);
    defer for (&types) |*t| c.duckdb_destroy_logical_type(t);
    const vs: u64 = 2048;
    var chunk = c.duckdb_create_data_chunk(&types, 6);
    defer c.duckdb_destroy_data_chunk(&chunk);
    const v_dev = c.duckdb_data_chunk_get_vector(chunk, 0);
    const v_sen = c.duckdb_data_chunk_get_vector(chunk, 1);
    const v_ts = c.duckdb_data_chunk_get_vector(chunk, 2);
    const v_val = c.duckdb_data_chunk_get_vector(chunk, 3);
    const v_q = c.duckdb_data_chunk_get_vector(chunk, 4);
    const v_note = c.duckdb_data_chunk_get_vector(chunk, 5);
    c.duckdb_vector_ensure_validity_writable(v_note);
    const d_dev: [*]i32 = @ptrCast(@alignCast(c.duckdb_vector_get_data(v_dev)));
    const d_sen: [*]i16 = @ptrCast(@alignCast(c.duckdb_vector_get_data(v_sen)));
    const d_ts: [*]i64 = @ptrCast(@alignCast(c.duckdb_vector_get_data(v_ts)));
    const d_val: [*]f64 = @ptrCast(@alignCast(c.duckdb_vector_get_data(v_val)));
    const d_q: [*]i16 = @ptrCast(@alignCast(c.duckdb_vector_get_data(v_q)));
    var nb: [64]u8 = undefined;
    var i: u64 = 0;
    while (i < n) {
        const k: usize = @intCast(@min(vs, n - i));
        var r: usize = 0;
        while (r < k) : (r += 1) {
            const g = i + r;
            d_dev[r] = @intCast(g % 10000);
            d_sen[r] = @intCast(g % 16);
            d_ts[r] = tsMicros(g);
            d_val[r] = @as(f64, @floatFromInt(g)) + 0.5;
            d_q[r] = @intCast(g % 4);
            if (g % 10 == 0) {
                c.duckdb_validity_set_row_invalid(c.duckdb_vector_get_validity(v_note), @intCast(r));
            } else {
                const note = try std.fmt.bufPrint(&nb, "n{d}", .{g});
                c.duckdb_vector_assign_string_element_len(v_note, @intCast(r), note.ptr, note.len);
            }
        }
        c.duckdb_data_chunk_set_size(chunk, @intCast(k));
        if (c.duckdb_append_data_chunk(app, chunk) != c.DuckDBSuccess) return error.Append;
        i += k;
    }
}

pub fn main(init: std.process.Init) !void {
    const gpa = std.heap.page_allocator;
    var args_it = try init.minimal.args.iterateAllocator(gpa);
    defer args_it.deinit();
    _ = args_it.next();
    const mode_s = args_it.next() orelse "varchar";
    const n_s = args_it.next() orelse "10000000";
    const batch_s = args_it.next() orelse "1000000";
    const txn_s = args_it.next() orelse "auto";
    const explicit = std.mem.eql(u8, txn_s, "explicit");
    const mode = std.meta.stringToEnum(Mode, mode_s) orelse return error.BadMode;
    const n = try std.fmt.parseInt(u64, n_s, 10);
    const batch = try std.fmt.parseInt(u64, batch_s, 10);

    var db: c.duckdb_database = undefined;
    if (c.duckdb_open(null, &db) != c.DuckDBSuccess) return error.Open;
    defer c.duckdb_close(&db);
    var conn: c.duckdb_connection = undefined;
    if (c.duckdb_connect(db, &conn) != c.DuckDBSuccess) return error.Connect;
    defer c.duckdb_disconnect(&conn);
    try exec(conn, table_ddl);

    const t0 = nowNs();
    var done: u64 = 0;
    while (done < n) {
        const take = @min(batch, n - done);
        if (explicit) try exec(conn, "BEGIN");
        var app: c.duckdb_appender = undefined;
        if (c.duckdb_appender_create(conn, null, "iot", &app) != c.DuckDBSuccess) return error.Appender;
        switch (mode) {
            .varchar => try runVarchar(app, take),
            .typed => try runTyped(conn, app, take),
            .chunk => try runChunk(conn, app, take),
        }
        if (c.duckdb_appender_flush(app) != c.DuckDBSuccess) {
            std.debug.print("lỗi flush: {s}\n", .{std.mem.span(c.duckdb_appender_error(app))});
            return error.Flush;
        }
        _ = c.duckdb_appender_destroy(&app);
        if (explicit) try exec(conn, "COMMIT");
        done += take;
    }
    const dt_ns: f64 = @floatFromInt(nowNs() - t0);
    const secs = dt_ns / 1e9;
    const got = try countRows(conn);
    std.debug.print("mode={s} txn={s} n={d} batch={d} | {d:.3}s | {d:.0} dòng/s | dòng trong bảng={d} {s}\n", .{
        mode_s, txn_s, n, batch, secs, @as(f64, @floatFromInt(n)) / secs, got, if (got == n) "OK" else "SAI",
    });
}
