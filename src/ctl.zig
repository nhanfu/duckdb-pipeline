const std = @import("std");
const c = @import("c");
const appconfig = @import("appconfig.zig");
const scope = @import("scope.zig");
const lsn_mod = @import("lsn.zig");
const Allocator = std.mem.Allocator;
const Writer = std.Io.Writer;

pub const Cmd = enum { check, load, reload, start, stop, restart, status, help };

pub const Options = struct {
    cmd: Cmd,
    config: []const u8 = "duck.yaml",
    wait_s: u32 = 15,
};

pub const ArgError = error{ NoCommand, UnknownCommand, UnknownOption, MissingValue, BadNumber };

pub const usage =
    \\duckctl: điều khiển extension duck (đồng bộ Postgres -> DuckDB)
    \\
    \\Dùng: duckctl [tùy chọn] <lệnh>
    \\
    \\Lệnh:
    \\  check     kiểm tra file cấu hình (cú pháp, giá trị), không đụng tới server
    \\  load      kiểm tra rồi đặt file cấu hình này cho server và nạp ngay
    \\  reload    đọc lại file cấu hình server đang dùng (sau khi sửa file)
    \\  start     bật và khởi động relay + dispatcher
    \\  stop      dừng relay + dispatcher (trạng thái giữ qua lần restart Postgres)
    \\  restart   stop rồi start
    \\  status    worker, slot, phạm vi replicate, trạng thái từng node
    \\
    \\Tùy chọn:
    \\  -c, --config FILE   file YAML (mặc định: $DUCK_CONFIG hoặc ./duck.yaml)
    \\  -w, --wait SECONDS  thời gian chờ server áp dụng (mặc định 15)
    \\  -h, --help          in trợ giúp
    \\
    \\duckctl kết nối Postgres theo mục `postgres` và `replicate.database` trong file cấu hình;
    \\role kết nối cần là superuser (dùng ALTER SYSTEM). Server phải đọc được đường dẫn file.
    \\
;

pub fn parseArgs(args: []const []const u8, default_config: ?[]const u8) ArgError!Options {
    var o: Options = .{ .cmd = .help };
    if (default_config) |d| o.config = d;
    var cmd: ?Cmd = null;
    var i: usize = 0;
    while (i < args.len) : (i += 1) {
        const a = args[i];
        if (std.mem.eql(u8, a, "-c") or std.mem.eql(u8, a, "--config")) {
            i += 1;
            if (i >= args.len) return error.MissingValue;
            o.config = args[i];
        } else if (std.mem.eql(u8, a, "-w") or std.mem.eql(u8, a, "--wait")) {
            i += 1;
            if (i >= args.len) return error.MissingValue;
            o.wait_s = std.fmt.parseInt(u32, args[i], 10) catch return error.BadNumber;
        } else if (std.mem.eql(u8, a, "-h") or std.mem.eql(u8, a, "--help") or std.mem.eql(u8, a, "help")) {
            cmd = .help;
        } else if (a.len > 0 and a[0] == '-') {
            return error.UnknownOption;
        } else {
            if (cmd != null) return error.UnknownCommand;
            cmd = std.meta.stringToEnum(Cmd, a) orelse return error.UnknownCommand;
        }
    }
    o.cmd = cmd orelse return error.NoCommand;
    return o;
}

pub fn sqlLiteral(a: Allocator, s: []const u8) Allocator.Error![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(a);
    try out.append(a, '\'');
    for (s) |ch| {
        if (ch == '\'') try out.append(a, '\'');
        try out.append(a, ch);
    }
    try out.append(a, '\'');
    return out.toOwnedSlice(a);
}

pub const Error = error{ Failed, WriteFailed } || Allocator.Error;

pub const Ctl = struct {
    a: Allocator,
    out: *Writer,
    err: *Writer,

    fn fail(self: Ctl, comptime fmt: []const u8, args: anytype) Error {
        self.err.print("duckctl: " ++ fmt ++ "\n", args) catch {};
        return error.Failed;
    }

    fn loadApp(self: Ctl, path: []const u8) Error!appconfig.App {
        var d: appconfig.Diag = .{};
        var app = appconfig.loadFile(self.a, path, &d) catch |e| switch (e) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return self.fail("{s}: {s}", .{ path, d.message() }),
        };
        errdefer app.deinit();
        var skipped: u32 = 0;
        app.resolveSecrets(&d, false, &skipped) catch |e| switch (e) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return self.fail("{s}: {s}", .{ path, d.message() }),
        };
        if (skipped > 0) self.err.print("duckctl: lưu ý: {d} file bí mật user hiện tại không đọc được; server (user khác) sẽ đọc lúc nạp\n", .{skipped}) catch {};
        return app;
    }

    fn connect(self: Ctl, app: *const appconfig.App) Error!scope.Pg {
        const ci = try app.conninfo(self.a);
        defer self.a.free(ci);
        const pg = scope.Pg.connect(ci) catch {
            const conn = c.PQconnectdb(ci.ptr);
            defer if (conn) |cn| c.PQfinish(cn);
            const m = if (conn) |cn| std.mem.trim(u8, std.mem.span(c.PQerrorMessage(cn)), " \n") else "?";
            return self.fail("không kết nối được Postgres (database {s}): {s}", .{ app.database, m });
        };
        return pg;
    }

    fn sql(self: Ctl, pg: scope.Pg, q: []const u8) Error!void {
        const z = try self.a.dupeSentinel(u8, q, 0);
        defer self.a.free(z);
        pg.exec(z) catch return self.fail("lỗi SQL: {s}\n  câu lệnh: {s}", .{ pg.errorMessage(), q });
    }

    fn one(self: Ctl, pg: scope.Pg, q: []const u8) Error!?[]u8 {
        const z = try self.a.dupeSentinel(u8, q, 0);
        defer self.a.free(z);
        return pg.scalar(self.a, z) catch return self.fail("lỗi SQL: {s}\n  câu lệnh: {s}", .{ pg.errorMessage(), q });
    }

    fn show(self: Ctl, pg: scope.Pg, name: []const u8) Error![]u8 {
        const q = try std.fmt.allocPrint(self.a, "SHOW {s}", .{name});
        defer self.a.free(q);
        return (try self.one(pg, q)) orelse try self.a.dupe(u8, "");
    }

    fn requireExtension(self: Ctl, pg: scope.Pg, app: *const appconfig.App) Error!void {
        const r = try self.one(pg, "SELECT 1 FROM pg_extension WHERE extname = 'duck'");
        if (r) |x| self.a.free(x) else return self.fail("extension duck chưa được tạo trong database '{s}' (CREATE EXTENSION duck)", .{app.database});
    }

    fn waitGuc(self: Ctl, pg: scope.Pg, name: []const u8, want: []const u8, secs: u32) Error!void {
        var left: u32 = secs * 10 + 1;
        while (left > 0) : (left -= 1) {
            const v = try self.show(pg, name);
            defer self.a.free(v);
            if (std.mem.eql(u8, v, want)) return;
            _ = c.usleep(100_000);
        }
        return self.fail("hết {d}s mà server chưa áp dụng {s}={s} (Postgres có nhận SIGHUP không?)", .{ secs, name, want });
    }

    fn alterSystem(self: Ctl, pg: scope.Pg, name: []const u8, literal: []const u8) Error!void {
        const q = try std.fmt.allocPrint(self.a, "ALTER SYSTEM SET {s} = {s}", .{ name, literal });
        defer self.a.free(q);
        try self.sql(pg, q);
    }

    fn reloadConf(self: Ctl, pg: scope.Pg) Error!void {
        try self.sql(pg, "SELECT pg_reload_conf()");
    }

    fn describe(self: Ctl, app: *const appconfig.App) !void {
        const o = self.out;
        try o.print("  database : {s}\n", .{app.database});
        for (app.schemas) |s| {
            if (s.tables) |ts| {
                try o.print("  schema   : {s} (bảng:", .{s.name});
                for (ts) |t| try o.print(" {s}", .{t});
                try o.writeAll(")\n");
            } else try o.print("  schema   : {s} (tất cả bảng)\n", .{s.name});
        }
        if (app.nodes.len > 1) {
            if (app.queue_mode == .wal) {
                try o.writeAll("  queue    : wal (mỗi node một slot)\n");
            } else {
                try o.print("  queue    : {s}\n", .{app.queue_path orelse "(thiếu queue.path)"});
            }
        } else {
            try o.writeAll("  queue    : không dùng (một node)\n");
        }
        for (app.nodes) |n| try o.print("  node     : {s} -> {s}\n", .{ n.name, n.uri });
        if (app.nodes.len == 0) try o.writeAll("  node     : (chưa khai báo)\n");
    }

    pub fn check(self: Ctl, path: []const u8) Error!void {
        var app = try self.loadApp(path);
        defer app.deinit();
        try self.out.print("{s}: hợp lệ\n", .{path});
        self.describe(&app) catch {};
    }

    fn verify(self: Ctl, path: []const u8, app: *const appconfig.App, pg: scope.Pg) Error!void {
        _ = path;
        try self.requireExtension(pg, app);
        scope.dryRun(self.a, pg, app, "duck_pub") catch return self.fail("phạm vi replicate không áp được lên database '{s}': {s}", .{ app.database, pg.errorMessage() });
    }

    fn apply(self: Ctl, o: Options, set_path: bool) Error!void {
        var app = try self.loadApp(o.config);
        defer app.deinit();
        const abs = try self.absPath(o.config);
        defer self.a.free(abs);
        const pg = try self.connect(&app);
        defer pg.close();
        try self.verify(o.config, &app, pg);

        const cur_path = try self.show(pg, "duck.config_file");
        defer self.a.free(cur_path);
        if (!set_path and !std.mem.eql(u8, cur_path, abs)) {
            if (cur_path.len == 0) return self.fail("server chưa dùng file cấu hình nào; chạy `duckctl load -c {s}` trước", .{o.config});
            return self.fail("server đang dùng {s}, không phải {s}; dùng `duckctl load -c ...` để đổi file", .{ cur_path, abs });
        }
        const gen_s = try self.show(pg, "duck.config_generation");
        defer self.a.free(gen_s);
        const gen = std.fmt.parseInt(u31, gen_s, 10) catch 0;
        const next: u31 = if (gen >= std.math.maxInt(u31) - 1) 1 else gen + 1;

        if (set_path) {
            const lit = try sqlLiteral(self.a, abs);
            defer self.a.free(lit);
            try self.alterSystem(pg, "duck.config_file", lit);
        }
        const next_s = try std.fmt.allocPrint(self.a, "{d}", .{next});
        defer self.a.free(next_s);
        try self.alterSystem(pg, "duck.config_generation", next_s);
        try self.reloadConf(pg);
        try self.waitGuc(pg, "duck.config_generation", next_s, o.wait_s);
        try self.out.print("{s} {s} (thế hệ {d}); worker áp dụng trong vài giây\n", .{ if (set_path) "đã nạp" else "đã đọc lại", abs, next });
        self.describe(&app) catch {};
    }

    pub fn load(self: Ctl, o: Options) Error!void {
        return self.apply(o, true);
    }

    pub fn reload(self: Ctl, o: Options) Error!void {
        return self.apply(o, false);
    }

    fn absPath(self: Ctl, path: []const u8) Error![]u8 {
        const z = try self.a.dupeSentinel(u8, path, 0);
        defer self.a.free(z);
        const r = c.realpath(z.ptr, null) orelse return self.fail("không tìm thấy file {s}", .{path});
        defer c.free(r);
        return self.a.dupe(u8, std.mem.span(r));
    }

    fn workersRunning(self: Ctl, pg: scope.Pg) Error!usize {
        const r = (try self.one(pg, "SELECT count(*) FROM duck_workers()")) orelse return 0;
        defer self.a.free(r);
        return std.fmt.parseInt(usize, r, 10) catch 0;
    }

    pub fn start(self: Ctl, o: Options) Error!void {
        var app = try self.loadApp(o.config);
        defer app.deinit();
        const pg = try self.connect(&app);
        defer pg.close();
        try self.requireExtension(pg, &app);
        try self.alterSystem(pg, "duck.enabled", "on");
        try self.reloadConf(pg);
        try self.waitGuc(pg, "duck.enabled", "on", o.wait_s);
        const n = (try self.one(pg, "SELECT duck_start()")) orelse return self.fail("duck_start() không trả về gì", .{});
        defer self.a.free(n);
        try self.out.print("đã bật; khởi động thêm {s} worker\n", .{n});
    }

    pub fn stop(self: Ctl, o: Options) Error!void {
        var app = try self.loadApp(o.config);
        defer app.deinit();
        const pg = try self.connect(&app);
        defer pg.close();
        try self.requireExtension(pg, &app);
        try self.alterSystem(pg, "duck.enabled", "off");
        try self.reloadConf(pg);
        try self.waitGuc(pg, "duck.enabled", "off", o.wait_s);
        var left: u32 = o.wait_s * 10 + 1;
        while (left > 0) : (left -= 1) {
            if ((try self.workersRunning(pg)) == 0) {
                try self.out.writeAll("đã dừng relay và dispatcher\n");
                return;
            }
            _ = c.usleep(100_000);
        }
        return self.fail("hết {d}s mà worker vẫn chưa dừng", .{o.wait_s});
    }

    pub fn restart(self: Ctl, o: Options) Error!void {
        try self.stop(o);
        try self.start(o);
    }

    pub fn status(self: Ctl, o: Options) Error!void {
        var app = try self.loadApp(o.config);
        defer app.deinit();
        const pg = try self.connect(&app);
        defer pg.close();
        try self.requireExtension(pg, &app);
        const r = c.PQexec(pg.conn, "SELECT item, value FROM duck_status()") orelse return self.fail("lỗi SQL: {s}", .{pg.errorMessage()});
        defer c.PQclear(r);
        if (c.PQresultStatus(r) != c.PGRES_TUPLES_OK) return self.fail("lỗi SQL: {s}", .{pg.errorMessage()});
        var tables: usize = 0;
        const n: usize = @intCast(c.PQntuples(r));
        for (0..n) |i| {
            const item = std.mem.span(c.PQgetvalue(r, @intCast(i), 0));
            const val = std.mem.span(c.PQgetvalue(r, @intCast(i), 1));
            if (std.mem.startsWith(u8, item, "table ")) {
                tables += 1;
                continue;
            }
            try self.out.print("{s:<24} {s}\n", .{ item, val });
        }
        try self.out.print("{s:<24} {d}", .{ "bảng được replicate", tables });
        if (tables > 0 and tables <= 20) {
            try self.out.writeAll(":");
            for (0..n) |i| {
                const item = std.mem.span(c.PQgetvalue(r, @intCast(i), 0));
                if (std.mem.startsWith(u8, item, "table ")) try self.out.print(" {s}", .{item["table ".len..]});
            }
        }
        try self.out.writeByte('\n');
        self.nodeStatus(pg) catch |e| switch (e) {
            error.OutOfMemory => return error.OutOfMemory,
            else => try self.out.print("{s:<24} không đọc được bảng duck_ctl\n", .{"node"}),
        };
    }

    fn nodeStatus(self: Ctl, pg: scope.Pg) !void {
        const now_ms = @import("relay.zig").nowMs();
        if (try pg.scalar(self.a, "SELECT v FROM duck_ctl.relay_status WHERE k = 'confirmed'")) |cf| {
            defer self.a.free(cf);
            try self.out.print("{s:<24} {s}\n", .{ "slot đã xác nhận", cf });
        }
        const r = c.PQexec(pg.conn, "SELECT s.name, s.applied, s.seen_ms, coalesce(f.removed, false) FROM duck_ctl.node_status s LEFT JOIN duck_ctl.node_flag f USING (name) ORDER BY s.name") orelse return error.PgQueryFailed;
        defer c.PQclear(r);
        if (c.PQresultStatus(r) != c.PGRES_TUPLES_OK) return error.PgQueryFailed;
        for (0..@intCast(c.PQntuples(r))) |i| {
            const row: c_int = @intCast(i);
            const name = std.mem.span(c.PQgetvalue(r, row, 0));
            const applied = std.fmt.parseInt(u64, std.mem.span(c.PQgetvalue(r, row, 1)), 10) catch 0;
            const seen = std.fmt.parseInt(i64, std.mem.span(c.PQgetvalue(r, row, 2)), 10) catch 0;
            const removed = std.mem.span(c.PQgetvalue(r, row, 3))[0] == 't';
            var lsnbuf: [32]u8 = undefined;
            const age: i64 = if (seen > 0) @divTrunc(now_ms - seen, 1000) else -1;
            try self.out.print("node {s:<19} applied={s} seen={d}s trước{s}\n", .{
                name,
                if (applied > 0) lsn_mod.format(&lsnbuf, applied) else "(chưa báo cáo)",
                age,
                if (removed) " ĐÃ BỊ LOẠI (chờ dựng lại)" else "",
            });
        }
    }
};

pub fn dispatch(ctl: Ctl, o: Options) Error!void {
    switch (o.cmd) {
        .help => try ctl.out.writeAll(usage),
        .check => try ctl.check(o.config),
        .load => try ctl.load(o),
        .reload => try ctl.reload(o),
        .start => try ctl.start(o),
        .stop => try ctl.stop(o),
        .restart => try ctl.restart(o),
        .status => try ctl.status(o),
    }
}

test "phân tích tham số" {
    const o = try parseArgs(&.{ "-c", "/etc/duck.yaml", "reload" }, null);
    try std.testing.expectEqual(Cmd.reload, o.cmd);
    try std.testing.expectEqualStrings("/etc/duck.yaml", o.config);
    const o2 = try parseArgs(&.{ "stop", "--wait", "3" }, "x.yaml");
    try std.testing.expectEqual(Cmd.stop, o2.cmd);
    try std.testing.expectEqual(@as(u32, 3), o2.wait_s);
    try std.testing.expectEqualStrings("x.yaml", o2.config);
    try std.testing.expectEqual(Cmd.help, (try parseArgs(&.{"--help"}, null)).cmd);
    try std.testing.expectError(error.NoCommand, parseArgs(&.{}, null));
    try std.testing.expectError(error.NoCommand, parseArgs(&.{ "-c", "a" }, null));
    try std.testing.expectError(error.UnknownCommand, parseArgs(&.{"bogus"}, null));
    try std.testing.expectError(error.UnknownCommand, parseArgs(&.{ "start", "stop" }, null));
    try std.testing.expectError(error.UnknownOption, parseArgs(&.{ "-x", "start" }, null));
    try std.testing.expectError(error.MissingValue, parseArgs(&.{ "start", "-c" }, null));
    try std.testing.expectError(error.BadNumber, parseArgs(&.{ "start", "-w", "abc" }, null));
}

test "literal SQL chống chèn" {
    const a = std.testing.allocator;
    const s = try sqlLiteral(a, "/tmp/o'brien; DROP TABLE x;--.yaml");
    defer a.free(s);
    try std.testing.expectEqualStrings("'/tmp/o''brien; DROP TABLE x;--.yaml'", s);
}

fn writeTmp(path: [:0]const u8, text: []const u8) !void {
    const fd = c.open(path.ptr, c.O_WRONLY | c.O_CREAT | c.O_TRUNC, @as(c_uint, 0o600));
    if (fd < 0) return error.TmpFailed;
    defer _ = c.close(fd);
    if (c.write(fd, text.ptr, text.len) != @as(isize, @intCast(text.len))) return error.TmpFailed;
}

test "check: file hợp lệ và không hợp lệ" {
    const a = std.testing.allocator;
    try writeTmp("/tmp/duck_ctl_ok.yaml", "queue:\n  path: /tmp/duck_ctl_queue\nreplicate:\n  database: app\n  schemas: [public]\nnodes:\n  - { name: n1, uri: \"node:h:1\" }\n");
    try writeTmp("/tmp/duck_ctl_bad.yaml", "replicate:\n  database: app\n");
    defer _ = c.unlink("/tmp/duck_ctl_ok.yaml");
    defer _ = c.unlink("/tmp/duck_ctl_bad.yaml");
    var out = Writer.Allocating.init(a);
    defer out.deinit();
    var err = Writer.Allocating.init(a);
    defer err.deinit();
    const ctl: Ctl = .{ .a = a, .out = &out.writer, .err = &err.writer };
    try ctl.check("/tmp/duck_ctl_ok.yaml");
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "hợp lệ") != null);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "schema   : public (tất cả bảng)") != null);
    try std.testing.expectError(error.Failed, ctl.check("/tmp/duck_ctl_bad.yaml"));
    try std.testing.expect(std.mem.indexOf(u8, err.written(), "schemas") != null);
    try std.testing.expectError(error.Failed, ctl.check("/tmp/duck_ctl_missing.yaml"));
}
