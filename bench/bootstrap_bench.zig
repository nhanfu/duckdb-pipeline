const std = @import("std");
const c = @import("c");
const core = @import("core");
const bootstrap = core.bootstrap;
const node_mod = core.node;

const digest_pg_tmpl =
    \\SELECT count(*)::text || ':' || md5(string_agg(md5(x), '' ORDER BY id)) FROM (
    \\  SELECT id, concat_ws(chr(31), id::text, coalesce(partner_id::text, '<N>'), debit::text,
    \\    coalesce(credit::text, '<N>'), create_date::text, coalesce(write_date::text, '<N>'),
    \\    coalesce(extract(epoch FROM date_done)::bigint::text, '<N>'), name, coalesce(note, '<N>'),
    \\    CASE WHEN active THEN 'T' ELSE 'F' END, coalesce(seq::text, '<N>'),
    \\    coalesce(array_to_string(tags, '|', '<NULL>'), '<N>')) AS x
    \\  FROM {s}) t
;

const digest_node_tmpl =
    \\SELECT CAST(count(*) AS VARCHAR) || ':' || md5(string_agg(md5(x), '' ORDER BY id)) FROM (
    \\  SELECT id, concat_ws(chr(31), CAST(id AS VARCHAR), coalesce(CAST(partner_id AS VARCHAR), '<N>'),
    \\    CAST(debit AS VARCHAR), coalesce(CAST(credit AS VARCHAR), '<N>'), CAST(create_date AS VARCHAR),
    \\    coalesce(CAST(write_date AS VARCHAR), '<N>'),
    \\    coalesce(CAST(CAST(epoch(date_done) AS BIGINT) AS VARCHAR), '<N>'), name, coalesce(note, '<N>'),
    \\    CASE WHEN active THEN 'T' ELSE 'F' END, coalesce(CAST(seq AS VARCHAR), '<N>'),
    \\    coalesce(array_to_string(list_transform(tags, lambda x: coalesce(x, '<NULL>')), '|'), '<N>')) AS x
    \\  FROM {s}) t
;

fn noBeat(_: ?*anyopaque) void {}

fn pgSummary(conn: *c.PGconn, sql: [:0]const u8, buf: []u8) ![]const u8 {
    const r = c.PQexec(conn, sql.ptr) orelse return error.PgQueryFailed;
    defer c.PQclear(r);
    if (c.PQresultStatus(r) != c.PGRES_TUPLES_OK) {
        std.debug.print("PG lỗi: {s}", .{c.PQerrorMessage(conn)});
        return error.PgQueryFailed;
    }
    const v = std.mem.span(c.PQgetvalue(r, 0, 0));
    @memcpy(buf[0..v.len], v);
    return buf[0..v.len];
}

fn zfmt(buf: []u8, comptime fmt: []const u8, args: anytype) ![:0]const u8 {
    const s = try std.fmt.bufPrint(buf[0 .. buf.len - 1], fmt, args);
    buf[s.len] = 0;
    return buf[0..s.len :0];
}

fn pgExecOk(conn: *c.PGconn, sql: [:0]const u8) !void {
    const r = c.PQexec(conn, sql.ptr) orelse return error.PgQueryFailed;
    defer c.PQclear(r);
    if (c.PQresultStatus(r) != c.PGRES_COMMAND_OK and c.PQresultStatus(r) != c.PGRES_TUPLES_OK) {
        std.debug.print("PG lỗi: {s}", .{c.PQerrorMessage(conn)});
        return error.PgQueryFailed;
    }
}

fn pgOnly(conninfo: [:0]const u8, table: []const u8, copy: bool) !u64 {
    const conn = c.PQconnectdb(conninfo.ptr) orelse return error.PgConnectFailed;
    defer c.PQfinish(conn);
    if (c.PQstatus(conn) != c.CONNECTION_OK) return error.PgConnectFailed;
    try pgExecOk(conn, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
    defer pgExecOk(conn, "ROLLBACK") catch {};
    var rows: u64 = 0;
    var buf: [256]u8 = undefined;
    if (copy) {
        const sql = try zfmt(&buf, "COPY {s} TO STDOUT", .{table});
        const r = c.PQexec(conn, sql.ptr) orelse return error.PgQueryFailed;
        const ok = c.PQresultStatus(r) == c.PGRES_COPY_OUT;
        c.PQclear(r);
        if (!ok) return error.PgQueryFailed;
        while (true) {
            var line: [*c]u8 = null;
            const n = c.PQgetCopyData(conn, &line, 0);
            if (n == -1) break;
            if (n < 0) return error.PgQueryFailed;
            c.PQfreemem(line);
            rows += 1;
        }
        const fin = c.PQgetResult(conn) orelse return error.PgQueryFailed;
        defer c.PQclear(fin);
        if (c.PQresultStatus(fin) != c.PGRES_COMMAND_OK) return error.PgQueryFailed;
    } else {
        const sql = try zfmt(&buf, "DECLARE duck_pb NO SCROLL CURSOR FOR SELECT * FROM {s}", .{table});
        try pgExecOk(conn, sql);
        while (true) {
            const r = c.PQexec(conn, "FETCH 1000 FROM duck_pb") orelse return error.PgQueryFailed;
            defer c.PQclear(r);
            const n: u64 = @intCast(c.PQntuples(r));
            if (n == 0) break;
            rows += n;
        }
    }
    return rows;
}

pub fn main(init: std.process.Init) !void {
    const gpa = init.gpa;
    var args_it = try init.minimal.args.iterateAllocator(gpa);
    defer args_it.deinit();
    _ = args_it.next();
    const mode = args_it.next() orelse return usageErr();
    const conninfo_s = args_it.next() orelse return usageErr();
    const uri = args_it.next() orelse return usageErr();
    const token = args_it.next() orelse return usageErr();
    const table_arg = args_it.next();

    const conninfo = try gpa.dupeSentinel(u8, conninfo_s, 0);
    defer gpa.free(conninfo);
    const table = table_arg orelse "public.bench_line";
    const clock: std.Io.Clock = .awake;

    if (std.mem.eql(u8, mode, "pg_fetch") or std.mem.eql(u8, mode, "pg_copy")) {
        const t0 = clock.now(init.io);
        const rows = try pgOnly(conninfo, table, std.mem.eql(u8, mode, "pg_copy"));
        const t1 = clock.now(init.io);
        const secs = @as(f64, @floatFromInt(t0.durationTo(t1).toNanoseconds())) / 1e9;
        std.debug.print("RESULT mode={s} rows={d} seconds={d:.2}\n", .{ mode, rows, secs });
        return;
    }

    const m: bootstrap.Mode = if (std.mem.eql(u8, mode, "fetch_sql"))
        .fetch_sql
    else if (std.mem.eql(u8, mode, "copy_sql"))
        .copy_sql
    else if (std.mem.eql(u8, mode, "copy_append"))
        .copy_append
    else
        return usageErr();

    var tables_buf: [1]bootstrap.Table = undefined;
    var opts: bootstrap.Options = .{ .mode = m };
    if (table_arg) |t| {
        const dot = std.mem.indexOfScalar(u8, t, '.') orelse return usageErr();
        tables_buf[0] = .{ .schema = t[0..dot], .name = t[dot + 1 ..] };
        opts.tables = &tables_buf;
    }

    var nd = try node_mod.Node.open(.{ .name = "bench", .uri = uri, .token = token, .appender = true });
    defer nd.close();

    const t0 = clock.now(init.io);
    try bootstrap.runWith(gpa, conninfo, &nd, .{ .beat = noBeat }, opts);
    const t1 = clock.now(init.io);
    const secs = @as(f64, @floatFromInt(t0.durationTo(t1).toNanoseconds())) / 1e9;

    const pgc = c.PQconnectdb(conninfo.ptr) orelse return error.PgConnectFailed;
    defer c.PQfinish(pgc);
    const want_sql = try std.fmt.allocPrintSentinel(gpa, digest_pg_tmpl, .{table}, 0);
    defer gpa.free(want_sql);
    const got_sql = try std.fmt.allocPrintSentinel(gpa, digest_node_tmpl, .{table}, 0);
    defer gpa.free(got_sql);
    var pb: [96]u8 = undefined;
    const want = try pgSummary(pgc, want_sql, &pb);
    var nb: [96]u8 = undefined;
    var nr: node_mod.Node.Result = undefined;
    try nd.run(got_sql, &nr);
    defer nr.deinit();
    const got_t = nr.text(0, 0) orelse return error.QueryFailed;
    defer nr.freeText(got_t);
    @memcpy(nb[0..got_t.len], got_t);
    const got = nb[0..got_t.len];
    const match = std.mem.eql(u8, want, got);
    std.debug.print("RESULT mode={s} seconds={d:.2} pg_digest={s} node_digest={s} match={}\n", .{ mode, secs, want, got, match });
}

fn usageErr() error{Usage}!void {
    std.debug.print("cách dùng: bootstrap-bench <mode> <pg_conninfo> <node_uri> <token> [schema.bang]\n", .{});
    return error.Usage;
}
