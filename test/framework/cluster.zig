const std = @import("std");
const builtin = @import("builtin");
const Io = std.Io;
const Dir = Io.Dir;
const net = Io.net;

const default_pg_bin = if (builtin.os.tag == .macos) "/opt/homebrew/opt/postgresql@18/bin" else "/usr/lib/postgresql/18/bin";
const dl_suffix = if (builtin.os.tag == .macos) ".dylib" else ".so";
const default_pg_port: u16 = 5439;

pub const Cluster = struct {
    gpa: std.mem.Allocator,
    io: Io,
    work: []const u8,
    pgdata: []const u8,
    sock: []const u8,
    extlib: []const u8,
    pg_log: []const u8,
    pg_bin: []const u8,
    pg_port: u16,
    user: []const u8,
    ep: []const u8 = "",
    db_name: []const u8,
    started: bool = false,
    keys: std.ArrayList([]const u8) = .empty,

    pub fn init(gpa: std.mem.Allocator, io: Io, name: []const u8) !Cluster {
        const base = envOr("TMPDIR", "/tmp");
        const work = try std.fmt.allocPrint(gpa, "{s}/duck-e2e-{s}-{d}", .{ base, name, std.c.getpid() });
        try Dir.cwd().createDirPath(io, work);
        try Dir.cwd().createDirPath(io, try std.fmt.allocPrint(gpa, "{s}/sock", .{work}));
        try Dir.cwd().createDirPath(io, try std.fmt.allocPrint(gpa, "{s}/extlib", .{work}));
        const root = try Dir.cwd().realPathFileAlloc(io, projectRoot(), gpa);
        const lib = try std.fmt.allocPrint(gpa, "{s}/zig-out/lib/libduck" ++ dl_suffix, .{root});
        try Dir.cwd().access(io, lib, .{});
        try Dir.cwd().symLink(io, lib, try std.fmt.allocPrint(gpa, "{s}/extlib/duck" ++ dl_suffix, .{work}), .{});
        return .{
            .gpa = gpa,
            .io = io,
            .work = work,
            .pgdata = try std.fmt.allocPrint(gpa, "{s}/pgdata", .{work}),
            .sock = try std.fmt.allocPrint(gpa, "{s}/sock", .{work}),
            .extlib = try std.fmt.allocPrint(gpa, "{s}/extlib", .{work}),
            .pg_log = try std.fmt.allocPrint(gpa, "{s}/pg.log", .{work}),
            .pg_bin = envOr("PG_BIN", default_pg_bin),
            .pg_port = envPort("PGPORT", default_pg_port),
            .user = envOr("USER", "postgres"),
            .db_name = "duck_test",
        };
    }

    /// Makes duck_compat loadable by this cluster (zig-out/lib/libduck_compat), for tests that
    /// put it in shared_preload_libraries.
    pub fn linkCompat(self: *Cluster) !void {
        const root = try Dir.cwd().realPathFileAlloc(self.io, projectRoot(), self.gpa);
        const lib = try std.fmt.allocPrint(self.gpa, "{s}/zig-out/lib/libduck_compat" ++ dl_suffix, .{root});
        try Dir.cwd().access(self.io, lib, .{});
        try Dir.cwd().symLink(self.io, lib, try std.fmt.allocPrint(self.gpa, "{s}/duck_compat" ++ dl_suffix, .{self.extlib}), .{});
    }

    /// Stops the server and removes the work directory unless KEEP_WORK is set or the test failed.
    pub fn deinit(self: *Cluster, failed: bool) void {
        self.stop();
        if (failed or std.c.getenv("KEEP_WORK") != null) {
            std.debug.print("log: {s}\n", .{self.work});
            return;
        }
        Dir.cwd().deleteTree(self.io, self.work) catch {};
    }

    /// Replaces this cluster's extension with a build that has the test hooks (pause files read
    /// by the replicator). The default build leaves them out, so a test that uses them must call this.
    pub fn useHookExtension(self: *Cluster) !void {
        const include_out = try std.process.run(self.gpa, self.io, .{ .argv = &.{ try join(self.gpa, self.pg_bin, "pg_config"), "--includedir-server" } });
        const include = std.mem.trim(u8, include_out.stdout, " \r\n\t");
        const hook_dir = try self.path("hook");
        const build = try std.process.run(self.gpa, self.io, .{
            .argv = &.{ "zig", "build", "ext", try std.fmt.allocPrint(self.gpa, "-Dpg_include={s}", .{include}), "-Dtest_hooks=true", "--prefix", hook_dir },
            .stdout_limit = .limited(1 << 20),
            .stderr_limit = .limited(1 << 20),
        });
        try expect(build.term == .exited and build.term.exited == 0, "cannot build the test-hook extension: {s}", .{build.stderr});
        const hook_lib = try std.fmt.allocPrint(self.gpa, "{s}/lib/libduck" ++ dl_suffix, .{hook_dir});
        const link = try std.fmt.allocPrint(self.gpa, "{s}/duck" ++ dl_suffix, .{self.extlib});
        try self.removeFile(link);
        try Dir.cwd().symLink(self.io, hook_lib, link, .{});
    }

    pub fn path(self: *Cluster, name: []const u8) ![]const u8 {
        return std.fmt.allocPrint(self.gpa, "{s}/{s}", .{ self.work, name });
    }

    /// Initializes the data directory and writes postgresql.conf. `extra` is appended verbatim.
    pub fn init_db(self: *Cluster, extra: []const u8) !void {
        const r = try run(self, &.{
            try join(self.gpa, self.pg_bin, "initdb"), "-D", self.pgdata, "-U", self.user, "-E", "UTF8", "--auth=trust",
        });
        if (!exitedOk(r.term)) return fail("initdb: {s}", .{tail(r.stderr)});
        const conf = try std.fmt.allocPrint(self.gpa,
            \\port = {d}
            \\listen_addresses = ''
            \\unix_socket_directories = '{s}'
            \\wal_level = logical
            \\max_replication_slots = 10
            \\max_wal_senders = 10
            \\shared_preload_libraries = 'duck'
            \\dynamic_library_path = '{s}:$libdir'
            \\duck.conninfo = 'host={s} port={d} dbname={s}'
            \\duck.slot = 'duck_ext_slot'
            \\duck.publication = 'duck_ext_pub'
            \\duck.database_file = '{s}/replica.duckdb'
            \\duck.group_rows = 50000
            \\duck.route_reads = off
            \\{s}
            \\
        , .{ self.pg_port, self.sock, self.extlib, self.sock, self.pg_port, self.db_name, self.work, extra });
        const conf_path = try join(self.gpa, self.pgdata, "postgresql.conf");
        var file = try Dir.cwd().openFile(self.io, conf_path, .{ .mode = .read_write });
        defer file.close(self.io);
        const end = try file.length(self.io);
        try file.writePositionalAll(self.io, conf, end);
    }

    pub fn start(self: *Cluster) !void {
        const r = try run(self, &.{ try join(self.gpa, self.pg_bin, "pg_ctl"), "-D", self.pgdata, "-l", self.pg_log, "-w", "start" });
        try self.afterStart(r);
    }

    /// Starts Postgres with one extra environment variable, given as "NAME=value".
    /// The variable is passed through `env` because the child inherits Zig's startup
    /// environment, not later changes made with setenv.
    pub fn startWithEnv(self: *Cluster, assignment: []const u8) !void {
        const r = try run(self, &.{ "env", assignment, try join(self.gpa, self.pg_bin, "pg_ctl"), "-D", self.pgdata, "-l", self.pg_log, "-w", "start" });
        try self.afterStart(r);
    }

    fn afterStart(self: *Cluster, r: std.process.RunResult) !void {
        if (!exitedOk(r.term)) return fail("cannot start Postgres: {s}", .{tail(try readFile(self, self.pg_log))});
        self.started = true;
        _ = try self.psql("postgres", try std.fmt.allocPrint(self.gpa, "CREATE DATABASE {s}", .{self.db_name}));
    }

    /// Makes this cluster a hot standby of `primary` (pg_basebackup -R), one port above it,
    /// with its own DuckDB file and duck.primary_conninfo pointing at the primary, and starts it.
    pub fn startStandby(self: *Cluster, primary: *Cluster, extra: []const u8) !void {
        return self.startStandbyOnPort(primary, primary.pg_port + 1, extra);
    }

    /// Like startStandby, on the given port (for more than one standby).
    pub fn startStandbyOnPort(self: *Cluster, primary: *Cluster, port: u16, extra: []const u8) !void {
        return self.startStandbyOnPortEnv(primary, port, extra, "");
    }

    /// As startStandbyOnPort, with one environment variable "NAME=value" for the standby's server ("" for none).
    pub fn startStandbyOnPortEnv(self: *Cluster, primary: *Cluster, port: u16, extra: []const u8, env: []const u8) !void {
        self.pg_port = port;
        const pport = try std.fmt.allocPrint(self.gpa, "{d}", .{primary.pg_port});
        const r = try run(self, &.{ try join(self.gpa, self.pg_bin, "pg_basebackup"), "-h", primary.sock, "-p", pport, "-U", primary.user, "-D", self.pgdata, "-X", "stream", "-R", "-c", "fast" });
        if (!exitedOk(r.term)) return fail("pg_basebackup: {s}", .{tail(r.stderr)});
        const conf = try std.fmt.allocPrint(self.gpa,
            \\
            \\port = {d}
            \\unix_socket_directories = '{s}'
            \\hot_standby = on
            \\duck.conninfo = 'host={s} port={d} dbname={s}'
            \\duck.database_file = '{s}/replica.duckdb'
            \\duck.primary_conninfo = 'host={s} port={d} dbname={s}'
            \\{s}
            \\
        , .{ self.pg_port, self.sock, self.sock, self.pg_port, self.db_name, self.work, primary.sock, primary.pg_port, primary.db_name, extra });
        try self.appendConf(conf);
        const pg_ctl = try join(self.gpa, self.pg_bin, "pg_ctl");
        const st = if (env.len == 0)
            try run(self, &.{ pg_ctl, "-D", self.pgdata, "-l", self.pg_log, "-w", "start" })
        else
            try run(self, &.{ "env", env, pg_ctl, "-D", self.pgdata, "-l", self.pg_log, "-w", "start" });
        if (!exitedOk(st.term)) return fail("cannot start the standby: {s}", .{tail(try readFile(self, self.pg_log))});
        self.started = true;
    }

    pub fn waitListening(self: *Cluster, sock_path: []const u8, tries: usize) !void {
        const ua = try net.UnixAddress.init(sock_path);
        for (0..tries) |_| {
            if (ua.connect(self.io)) |stream| {
                stream.close(self.io);
                return;
            } else |_| {}
            Io.sleep(self.io, .fromMilliseconds(100), .awake) catch {};
        }
        return fail("nothing listens on {s} after {d} tries", .{ sock_path, tries });
    }

    pub fn restart(self: *Cluster) !void {
        const r = try run(self, &.{ try join(self.gpa, self.pg_bin, "pg_ctl"), "-D", self.pgdata, "-l", self.pg_log, "-w", "start" });
        if (!exitedOk(r.term)) return fail("cannot restart Postgres: {s}", .{tail(try readFile(self, self.pg_log))});
        self.started = true;
    }

    pub fn stop(self: *Cluster) void {
        if (!self.started) return;
        self.refreshKeys();
        _ = run(self, &.{ self.pg_bin_path("pg_ctl"), "-D", self.pgdata, "-m", "fast", "stop" }) catch {};
        self.started = false;
    }

    /// Stops Postgres the way a crash would: no checkpoint, no clean worker shutdown.
    pub fn stopImmediate(self: *Cluster) void {
        if (!self.started) return;
        self.refreshKeys();
        _ = run(self, &.{ self.pg_bin_path("pg_ctl"), "-D", self.pgdata, "-m", "immediate", "stop" }) catch {};
        self.started = false;
    }

    /// Promotes a hot standby (pg_ctl promote) and waits for Postgres to take writes.
    pub fn promote(self: *Cluster) !void {
        const r = try run(self, &.{ self.pg_bin_path("pg_ctl"), "-D", self.pgdata, "-w", "promote" });
        if (!exitedOk(r.term)) return fail("pg_ctl promote: {s}", .{tail(r.stderr)});
    }

    /// Points a stopped standby at another primary, for Postgres and for duck.
    pub fn followPrimary(self: *Cluster, primary: *Cluster) !void {
        const conf = try std.fmt.allocPrint(self.gpa,
            \\
            \\primary_conninfo = 'host={s} port={d} user={s}'
            \\duck.primary_conninfo = 'host={s} port={d} dbname={s}'
            \\
        , .{ primary.sock, primary.pg_port, primary.user, primary.sock, primary.pg_port, primary.db_name });
        // pg_basebackup -R wrote primary_conninfo to postgresql.auto.conf, which is read last.
        const auto_path = try join(self.gpa, self.pgdata, "postgresql.auto.conf");
        var file = try Dir.cwd().openFile(self.io, auto_path, .{ .mode = .read_write });
        defer file.close(self.io);
        try file.writePositionalAll(self.io, conf, try file.length(self.io));
    }

    fn pg_bin_path(self: *Cluster, name: []const u8) []const u8 {
        return join(self.gpa, self.pg_bin, name) catch name;
    }

    /// Runs one SQL statement through psql and returns trimmed stdout (-At).
    pub fn psql(self: *Cluster, db: []const u8, sql: []const u8) ![]const u8 {
        const port = try std.fmt.allocPrint(self.gpa, "{d}", .{self.pg_port});
        const r = try run(self, &.{ "psql", "-h", self.sock, "-p", port, "-U", self.user, "-d", db, "-At", "-v", "ON_ERROR_STOP=1", "-c", sql });
        if (!exitedOk(r.term)) return fail("psql [{s}]: {s}", .{ sql, tail(r.stderr) });
        return std.mem.trim(u8, r.stdout, " \r\n\t");
    }

    /// Like `psql` but returns the raw output including the command tag line (no -t).
    pub fn psqlRaw(self: *Cluster, db: []const u8, sql: []const u8) ![]const u8 {
        const port = try std.fmt.allocPrint(self.gpa, "{d}", .{self.pg_port});
        const r = try run(self, &.{ "psql", "-h", self.sock, "-p", port, "-U", self.user, "-d", db, "-v", "ON_ERROR_STOP=1", "-c", sql });
        if (!exitedOk(r.term)) return fail("psql [{s}]: {s}", .{ sql, tail(r.stderr) });
        return std.mem.trim(u8, r.stdout, " \r\n\t");
    }

    pub fn mainSock(self: *Cluster) ![]const u8 {
        return std.fmt.allocPrint(self.gpa, "{s}/replica.duckdb.sock", .{self.work});
    }

    pub fn dbSock(self: *Cluster, name: []const u8) ![]const u8 {
        return std.fmt.allocPrint(self.gpa, "{s}/{s}.duckdb.sock", .{ self.work, name });
    }

    pub fn runOut(self: *Cluster, argv: []const []const u8) ![]const u8 {
        const r = try run(self, argv);
        return std.mem.trim(u8, r.stdout, " \r\n\t");
    }

    /// Header rows are prefixed by nothing, data rows are tab-separated, and the final line is
    /// "C <tag>" or "E <message>".
    pub fn query(self: *Cluster, sql: []const u8) ![]const u8 {
        const sock = if (self.ep.len > 0) self.ep else try self.mainSock();
        return self.queryAt(sock, sql);
    }

    pub fn queryAt(self: *Cluster, sock_path: []const u8, sql: []const u8) ![]const u8 {
        const ua = try net.UnixAddress.init(sock_path);
        const stream = try ua.connect(self.io);
        defer stream.close(self.io);
        var rbuf: [1 << 16]u8 = undefined;
        var wbuf: [1 << 16]u8 = undefined;
        var reader = stream.reader(self.io, &rbuf);
        var writer = stream.writer(self.io, &wbuf);
        const first = try recvFrame(self.gpa, &reader.interface);
        if (first.kind == 'E') return try std.fmt.allocPrint(self.gpa, "E {s}", .{first.payload});
        try sendFrame(&writer.interface, 'Q', sql);
        var out: std.ArrayList(u8) = .empty;
        while (true) {
            const f = try recvFrame(self.gpa, &reader.interface);
            switch (f.kind) {
                'H' => try out.appendSlice(self.gpa, try parseHeader(self.gpa, f.payload)),
                'R' => try out.appendSlice(self.gpa, try parseRow(self.gpa, f.payload)),
                'C' => {
                    try out.print(self.gpa, "C {s}", .{f.payload});
                    break;
                },
                'E' => {
                    try out.print(self.gpa, "E {s}", .{f.payload});
                    break;
                },
                else => {},
            }
            if (f.kind == 'H' or f.kind == 'R') try out.append(self.gpa, '\n');
        }
        try sendFrame(&writer.interface, 'X', "");
        return std.mem.trimEnd(u8, out.items, "\n");
    }

    /// Runs `sql` with the duckdb CLI against `file` and returns its stdout (csv, no header).
    pub fn duckdbCli(self: *Cluster, file: []const u8, sql: []const u8) ![]const u8 {
        const r = try run(self, &.{ "duckdb", "-noheader", "-csv", file, sql });
        if (exitedOk(r.term)) return std.mem.trim(u8, r.stdout, " \r\n\t");
        if (std.mem.indexOf(u8, r.stderr, "Cannot open encrypted database") == null) return fail("duckdb [{s}]: {s}", .{ sql, tail(r.stderr) });
        self.refreshKeys();
        for (self.keys.items) |k| {
            const out = self.duckdbCliKey(file, k, sql) catch continue;
            return out;
        }
        return fail("duckdb [{s}]: no stored key opens the encrypted file {s}", .{ sql, file });
    }

    pub fn duckdbCliKey(self: *Cluster, file: []const u8, key: []const u8, sql: []const u8) ![]const u8 {
        const esc = try std.mem.replaceOwned(u8, self.gpa, file, "'", "''");
        const full = try std.fmt.allocPrint(self.gpa, "ATTACH '{s}' AS duckfile (ENCRYPTION_KEY '{s}'); USE duckfile; {s}", .{ esc, key, sql });
        const r = try run(self, &.{ "duckdb", "-noheader", "-csv", ":memory:", full });
        if (!exitedOk(r.term)) {
            std.debug.print("duckdb with a stored key on {s}: {s}\n", .{ file, tail(r.stderr) });
            return error.DuckdbFailed;
        }
        return std.mem.trim(u8, r.stdout, " \r\n\t");
    }

    pub fn duckdbCliOutcome(self: *Cluster, file: []const u8, sql: []const u8) !Outcome {
        const r = try run(self, &.{ "duckdb", "-noheader", "-csv", file, sql });
        return .{ .ok = exitedOk(r.term), .out = std.mem.trim(u8, r.stdout, " \r\n\t"), .err = r.stderr };
    }

    pub fn fileContains(self: *Cluster, file_path: []const u8, needle: []const u8) !bool {
        const data = try Dir.cwd().readFileAlloc(self.io, file_path, self.gpa, .limited(1 << 28));
        defer self.gpa.free(data);
        return std.mem.indexOf(u8, data, needle) != null;
    }

    pub fn readFileAt(self: *Cluster, file_path: []const u8) ![]const u8 {
        return Dir.cwd().readFileAlloc(self.io, file_path, self.gpa, .limited(1 << 28));
    }

    pub fn listDir(self: *Cluster, dir_path: []const u8) ![]const []const u8 {
        const r = try run(self, &.{ "find", dir_path, "-maxdepth", "1", "-type", "f" });
        var out: std.ArrayList([]const u8) = .empty;
        var it = std.mem.splitScalar(u8, r.stdout, '\n');
        while (it.next()) |ln| {
            if (ln.len > 0) try out.append(self.gpa, ln);
        }
        return out.items;
    }

    pub fn refreshKeys(self: *Cluster) void {
        if (!self.started) return;
        const dbs = self.psqlQuiet("postgres", "SELECT datname FROM pg_database WHERE datallowconn AND NOT datistemplate") orelse return;
        var it = std.mem.splitScalar(u8, dbs, '\n');
        while (it.next()) |db| {
            if (db.len == 0) continue;
            const k = self.psqlQuiet(db, "SELECT k FROM duck.encryption_key") orelse continue;
            if (k.len == 0) continue;
            var known = false;
            for (self.keys.items) |old| known = known or std.mem.eql(u8, old, k);
            if (!known) self.keys.append(self.gpa, k) catch {};
        }
    }

    pub fn psqlQuiet(self: *Cluster, db: []const u8, sql: []const u8) ?[]const u8 {
        const port = std.fmt.allocPrint(self.gpa, "{d}", .{self.pg_port}) catch return null;
        const r = run(self, &.{ "psql", "-h", self.sock, "-p", port, "-U", self.user, "-d", db, "-At", "-v", "ON_ERROR_STOP=1", "-c", sql }) catch return null;
        if (!exitedOk(r.term)) return null;
        return std.mem.trim(u8, r.stdout, " \r\n\t");
    }

    /// Appends lines to postgresql.conf (takes effect on the next start or reload).
    pub fn appendConf(self: *Cluster, text: []const u8) !void {
        const conf_path = try join(self.gpa, self.pgdata, "postgresql.conf");
        var file = try Dir.cwd().openFile(self.io, conf_path, .{ .mode = .read_write });
        defer file.close(self.io);
        const end = try file.length(self.io);
        try file.writePositionalAll(self.io, text, end);
    }

    pub fn fileExists(self: *Cluster, file_path: []const u8) bool {
        Dir.cwd().access(self.io, file_path, .{}) catch return false;
        return true;
    }

    pub fn removeFile(self: *Cluster, file_path: []const u8) !void {
        Dir.cwd().deleteFile(self.io, file_path) catch |e| switch (e) {
            error.FileNotFound => {},
            else => return e,
        };
    }

    /// Returns the stderr of a psql statement that must be rejected; fails if it succeeds.
    pub fn psqlRejected(self: *Cluster, db: []const u8, sql: []const u8) ![]const u8 {
        const port = try std.fmt.allocPrint(self.gpa, "{d}", .{self.pg_port});
        const r = try run(self, &.{ "psql", "-h", self.sock, "-p", port, "-U", self.user, "-d", db, "-v", "ON_ERROR_STOP=1", "-c", sql });
        if (exitedOk(r.term)) return fail("statement should have been rejected: {s}", .{sql});
        return r.stderr;
    }

    /// Returns the first data value of an endpoint query (line 2 of the response).
    pub fn scalar(self: *Cluster, sql: []const u8) ![]const u8 {
        return line(try self.query(sql), 2);
    }

    /// Waits until the replication slot "duck_<db>" has flushed all WAL.
    pub fn waitFlush(self: *Cluster) !void {
        const sql = try std.fmt.allocPrint(self.gpa, "SELECT coalesce(confirmed_flush_lsn >= pg_current_wal_lsn(), false) AND EXISTS (SELECT 1 FROM pg_stat_replication r WHERE r.pid = s.active_pid AND r.state IN ('catchup', 'streaming')) FROM pg_replication_slots s WHERE slot_name = 'duck_{s}'", .{self.db_name});
        for (0..60) |_| {
            const ok = self.psql(self.db_name, sql) catch "";
            if (std.mem.eql(u8, ok, "t")) return;
            self.sleepSec(1);
        }
        return fail("replicator did not flush all WAL", .{});
    }

    /// Result of a psql run that may fail on purpose.
    pub const Outcome = struct { ok: bool, out: []const u8, err: []const u8 };

    /// Runs a program and returns its outcome instead of failing.
    pub fn runOutcome(self: *Cluster, argv: []const []const u8) !Outcome {
        const r = try run(self, argv);
        return .{ .ok = exitedOk(r.term), .out = std.mem.trim(u8, r.stdout, " \r\n\t"), .err = r.stderr };
    }

    pub fn bin(self: *Cluster, name: []const u8) []const u8 {
        return self.pg_bin_path(name);
    }

    /// Runs `sql` with psql -c and returns the outcome instead of failing.
    pub fn psqlOutcome(self: *Cluster, db: []const u8, sql: []const u8) !Outcome {
        const port = try std.fmt.allocPrint(self.gpa, "{d}", .{self.pg_port});
        const r = try run(self, &.{ "psql", "-h", self.sock, "-p", port, "-U", self.user, "-d", db, "-v", "ON_ERROR_STOP=1", "-c", sql });
        return .{ .ok = exitedOk(r.term), .out = std.mem.trim(u8, r.stdout, " \r\n\t"), .err = r.stderr };
    }

    /// Runs a psql script file and returns the outcome instead of failing.
    pub fn psqlFileOutcome(self: *Cluster, db: []const u8, file: []const u8) !Outcome {
        const port = try std.fmt.allocPrint(self.gpa, "{d}", .{self.pg_port});
        const r = try run(self, &.{ "psql", "-h", self.sock, "-p", port, "-U", self.user, "-d", db, "-v", "ON_ERROR_STOP=1", "-f", file });
        return .{ .ok = exitedOk(r.term), .out = std.mem.trim(u8, r.stdout, " \r\n\t"), .err = r.stderr };
    }

    /// Counts entries directly under the Postgres data directory whose name matches `pattern`.
    pub fn countPgdata(self: *Cluster, pattern: []const u8) !usize {
        const r = try run(self, &.{ "find", self.pgdata, "-maxdepth", "1", "-name", pattern });
        var n: usize = 0;
        var it = std.mem.splitScalar(u8, r.stdout, '\n');
        while (it.next()) |ln| {
            if (ln.len > 0) n += 1;
        }
        return n;
    }

    /// Counts entries directly under the work directory whose name matches `pattern`.
    pub fn countWork(self: *Cluster, pattern: []const u8) !usize {
        const r = try run(self, &.{ "find", self.work, "-maxdepth", "1", "-name", pattern });
        var n: usize = 0;
        var it = std.mem.splitScalar(u8, r.stdout, '\n');
        while (it.next()) |ln| {
            if (ln.len > 0) n += 1;
        }
        return n;
    }

    /// True when `sql` makes psql fail (the statement must be rejected).
    pub fn psqlFails(self: *Cluster, db: []const u8, sql: []const u8) bool {
        const port = std.fmt.allocPrint(self.gpa, "{d}", .{self.pg_port}) catch return true;
        const r = run(self, &.{ "psql", "-h", self.sock, "-p", port, "-U", self.user, "-d", db, "-At", "-v", "ON_ERROR_STOP=1", "-c", sql }) catch return true;
        return !exitedOk(r.term);
    }

    /// Writes a file inside the work directory and returns its absolute path.
    pub fn writeWork(self: *Cluster, name: []const u8, data: []const u8) ![]const u8 {
        const p = try self.path(name);
        try writeFile(self.io, p, data);
        return p;
    }

    /// Runs every statement of the SQL file at `file` (unaligned output with command tags), going
    /// on after errors, and returns what psql printed on stdout and stderr.
    pub fn psqlScript(self: *Cluster, db: []const u8, file: []const u8) !Outcome {
        const port = try std.fmt.allocPrint(self.gpa, "{d}", .{self.pg_port});
        const r = try run(self, &.{ "psql", "-X", "-A", "-h", self.sock, "-p", port, "-U", self.user, "-d", db, "-f", file });
        return .{ .ok = exitedOk(r.term), .out = std.mem.trim(u8, r.stdout, " \r\n\t"), .err = r.stderr };
    }

    /// Runs the SQL file at `file` through psql (-f) and returns trimmed stdout.
    pub fn psqlFile(self: *Cluster, db: []const u8, file: []const u8) ![]const u8 {
        const port = try std.fmt.allocPrint(self.gpa, "{d}", .{self.pg_port});
        const r = try run(self, &.{ "psql", "-h", self.sock, "-p", port, "-U", self.user, "-d", db, "-At", "-v", "ON_ERROR_STOP=1", "-f", file });
        if (!exitedOk(r.term)) return fail("psql -f {s}: {s}", .{ file, tail(r.stderr) });
        return std.mem.trim(u8, r.stdout, " \r\n\t");
    }

    pub fn readLog(self: *Cluster) ![]const u8 {
        return readFile(self, self.pg_log);
    }

    pub fn sleepSec(self: *Cluster, seconds: i64) void {
        Io.sleep(self.io, .fromSeconds(seconds), .awake) catch {};
    }

    /// Polls `sql` on the endpoint until line 2 of the response equals `want` or `timeout_s` passes.
    pub fn waitEndpoint(self: *Cluster, sql: []const u8, want: []const u8, timeout_s: usize) !void {
        var last: []const u8 = "";
        for (0..timeout_s) |_| {
            last = line(self.query(sql) catch "", 2);
            if (std.mem.eql(u8, last, want)) return;
            self.sleepSec(1);
        }
        return fail("endpoint {s} = '{s}', want '{s}'", .{ sql, last, want });
    }

    /// Returns the N-th line (1-based) of a query response, or an empty string if absent.
    pub fn line(text: []const u8, n: usize) []const u8 {
        var it = std.mem.splitScalar(u8, text, '\n');
        var i: usize = 1;
        while (it.next()) |l| : (i += 1) if (i == n) return l;
        return "";
    }
};

const Frame = struct { kind: u8, payload: []u8 };

fn sendFrame(w: *Io.Writer, kind: u8, payload: []const u8) !void {
    var hdr: [5]u8 = undefined;
    hdr[0] = kind;
    std.mem.writeInt(u32, hdr[1..5], @intCast(payload.len), .big);
    try w.writeAll(&hdr);
    try w.writeAll(payload);
    try w.flush();
}

fn recvFrame(gpa: std.mem.Allocator, r: *Io.Reader) !Frame {
    var hdr: [5]u8 = undefined;
    try r.readSliceAll(&hdr);
    const n = std.mem.readInt(u32, hdr[1..5], .big);
    const payload = try gpa.alloc(u8, n);
    try r.readSliceAll(payload);
    return .{ .kind = hdr[0], .payload = payload };
}

fn parseHeader(gpa: std.mem.Allocator, p: []const u8) ![]const u8 {
    const ncols = std.mem.readInt(u16, p[0..2], .big);
    var off: usize = 2;
    var names: std.ArrayList(u8) = .empty;
    for (0..ncols) |i| {
        const tl = p[off];
        off += 1 + tl;
        const nl = std.mem.readInt(u16, p[off..][0..2], .big);
        off += 2;
        if (i > 0) try names.append(gpa, '\t');
        try names.appendSlice(gpa, p[off .. off + nl]);
        off += nl;
    }
    return names.items;
}

fn parseRow(gpa: std.mem.Allocator, p: []const u8) ![]const u8 {
    const ncols = std.mem.readInt(u16, p[0..2], .big);
    var off: usize = 2;
    var vals: std.ArrayList(u8) = .empty;
    for (0..ncols) |i| {
        const n = std.mem.readInt(i32, p[off..][0..4], .big);
        off += 4;
        if (i > 0) try vals.append(gpa, '\t');
        if (n == -1) {
            try vals.appendSlice(gpa, "NULL");
        } else {
            const len: usize = @intCast(n);
            try vals.appendSlice(gpa, p[off .. off + len]);
            off += len;
        }
    }
    return vals.items;
}

/// Returns the last non-empty line of `text` (psql prints command tags such as SET on their own lines).
pub fn lastLine(text: []const u8) []const u8 {
    var it = std.mem.splitScalar(u8, std.mem.trimEnd(u8, text, "\n"), '\n');
    var last: []const u8 = text;
    while (it.next()) |l| last = l;
    return last;
}

/// Fails the test with a message unless `ok` holds.
pub fn expect(ok: bool, comptime fmt: []const u8, args: anytype) !void {
    if (!ok) return fail(fmt, args);
}

pub fn fail(comptime fmt: []const u8, args: anytype) error{TestFailed} {
    std.debug.print("FAIL: " ++ fmt ++ "\n", args);
    return error.TestFailed;
}

pub fn envOr(name: []const u8, default: []const u8) []const u8 {
    const v = std.c.getenv(zname(name)) orelse return default;
    return std.mem.span(v);
}

fn envPort(name: []const u8, default: u16) u16 {
    const v = std.c.getenv(zname(name)) orelse return default;
    return std.fmt.parseInt(u16, std.mem.span(v), 10) catch default;
}

fn zname(name: []const u8) [*:0]const u8 {
    const S = struct {
        var buf: [256:0]u8 = undefined;
    };
    @memcpy(S.buf[0..name.len], name);
    S.buf[name.len] = 0;
    return &S.buf;
}

pub fn projectRoot() []const u8 {
    return ".";
}

pub fn join(gpa: std.mem.Allocator, a: []const u8, b: []const u8) ![]const u8 {
    return std.fmt.allocPrint(gpa, "{s}/{s}", .{ a, b });
}

fn exitedOk(term: std.process.Child.Term) bool {
    return switch (term) {
        .exited => |code| code == 0,
        else => false,
    };
}

fn run(self: *Cluster, argv: []const []const u8) !std.process.RunResult {
    return std.process.run(self.gpa, self.io, .{ .argv = argv, .stdout_limit = .limited(1 << 22), .stderr_limit = .limited(1 << 20) });
}

fn tail(s: []const u8) []const u8 {
    const lines = 5;
    var count: usize = 0;
    var i: usize = s.len;
    while (i > 0) : (i -= 1) {
        if (s[i - 1] == '\n') {
            count += 1;
            if (count > lines) return s[i..];
        }
    }
    return s;
}

fn writeFile(io: Io, path: []const u8, data: []const u8) !void {
    var f = try Dir.cwd().createFile(io, path, .{});
    defer f.close(io);
    try f.writeStreamingAll(io, data);
}

fn readFile(self: *Cluster, path: []const u8) ![]const u8 {
    return Dir.cwd().readFileAlloc(self.io, path, self.gpa, .limited(1 << 22));
}
