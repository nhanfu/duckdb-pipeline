const std = @import("std");
const cl = @import("cluster.zig");

pub const ref_db = "pgref";

pub const Env = struct {
    c: cl.Cluster,
    a: std.mem.Allocator,
    failed: bool = true,

    pub fn init(a: std.mem.Allocator, name: []const u8, tables: []const []const u8) !*Env {
        const env = try a.create(Env);
        env.* = .{ .c = try cl.Cluster.init(a, std.testing.io, name), .a = a };
        const c = &env.c;
        c.ep = try c.dbSock(c.db_name);
        const db = c.db_name;
        var conf: std.ArrayList(u8) = .empty;
        try conf.print(a, "db={s} tables=", .{db});
        for (tables, 0..) |t, i| try conf.print(a, "{s}{s}:appender", .{ if (i > 0) "," else "", t });
        try conf.print(a, " only=on\npartition db={s} name=parts key=test_id file=parts/p_{{key}}.duckdb max-open-files=4\n", .{db});
        for (tables) |t| try conf.print(a, "table db={s} name={s} write=partition:parts>appender read=partition:parts\n", .{ db, t });
        const path = try c.writeWork("databases.conf", conf.items);
        try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ path, c.work }));
        try c.start();
        c.sleepSec(3);
        _ = try c.psql("postgres", "CREATE DATABASE " ++ ref_db);
        return env;
    }

    pub fn deinit(self: *Env) void {
        self.c.deinit(self.failed);
    }

    pub fn both(self: *Env, sql: []const u8) !void {
        _ = try self.c.psql(self.c.db_name, sql);
        _ = try self.c.psql(ref_db, sql);
    }

    pub fn ready(self: *Env, tables: []const u8) !void {
        const c = &self.c;
        _ = try c.psql(c.db_name, try std.fmt.allocPrint(self.a, "CREATE PUBLICATION duck_{s}_pub FOR TABLE {s} WITH (publish = 'insert')", .{ c.db_name, tables }));
        var lsn: []const u8 = "";
        for (0..60) |_| {
            lsn = c.scalar("SELECT lsn FROM _meta") catch "";
            if (lsn.len > 0 and !std.mem.eql(u8, lsn, "0")) break;
            c.sleepSec(1);
        }
        try cl.expect(lsn.len > 0 and !std.mem.eql(u8, lsn, "0"), "replicator did not finish the snapshot", .{});
        _ = try c.psql(c.db_name, try std.fmt.allocPrint(self.a, "ALTER DATABASE {s} SET duck.route_reads = on", .{c.db_name}));
    }

    pub fn same(self: *Env, sql: []const u8) ![]const u8 {
        const got = try self.c.psql(self.c.db_name, sql);
        const want = try self.c.psql(ref_db, sql);
        try cl.expect(std.mem.eql(u8, got, want), "'{s}' gave\n{s}\nPostgres gave\n{s}", .{ sql, got, want });
        return got;
    }

    pub fn sameTag(self: *Env, sql: []const u8) !void {
        const got = try self.c.psqlRaw(self.c.db_name, sql);
        const want = try self.c.psqlRaw(ref_db, sql);
        try cl.expect(std.mem.eql(u8, got, want), "'{s}' gave\n{s}\nPostgres gave\n{s}", .{ sql, got, want });
    }

    pub fn sameError(self: *Env, sql: []const u8) ![]const u8 {
        const got = try self.pgError(self.c.db_name, sql);
        const want = try self.pgError(ref_db, sql);
        try cl.expect(want.len > 0, "Postgres accepted '{s}'", .{sql});
        try cl.expect(std.mem.eql(u8, got, want), "'{s}' failed with\n{s}\nPostgres failed with\n{s}", .{ sql, got, want });
        return got;
    }

    pub fn pgError(self: *Env, db: []const u8, sql: []const u8) ![]const u8 {
        const c = &self.c;
        const port = try std.fmt.allocPrint(self.a, "{d}", .{c.pg_port});
        const r = try std.process.run(self.a, c.io, .{ .argv = &.{ "psql", "-h", c.sock, "-p", port, "-U", c.user, "-d", db, "-X", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose", "-c", sql }, .stdout_limit = .limited(1 << 20), .stderr_limit = .limited(1 << 20) });
        var out: std.ArrayList(u8) = .empty;
        var it = std.mem.splitScalar(u8, r.stderr, '\n');
        while (it.next()) |ln| {
            if (!std.mem.startsWith(u8, ln, "ERROR:") and !std.mem.startsWith(u8, ln, "DETAIL:")) continue;
            if (out.items.len > 0) try out.append(self.a, '\n');
            try out.appendSlice(self.a, ln);
        }
        return out.items;
    }
};
