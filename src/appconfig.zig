const std = @import("std");
const c = @import("c");
const yaml = @import("yaml.zig");
const config = @import("config.zig");
const Allocator = std.mem.Allocator;

pub const Schema = struct {
    name: []const u8,
    tables: ?[]const []const u8 = null,
};

pub const SecretRef = union(enum) {
    none,
    inline_,
    file: []const u8,
    env: []const u8,
};

pub const QueueMode = enum { file, wal };

pub const App = struct {
    arena: std.heap.ArenaAllocator,
    wipe: std.ArrayList([]u8) = .empty,
    pg_password_ref: SecretRef = .none,
    node_token_refs: []SecretRef = &.{},
    has_inline_secret: bool = false,
    pg_host: ?[]const u8 = null,
    pg_port: ?u16 = null,
    pg_user: ?[]const u8 = null,
    pg_password: ?[]const u8 = null,
    queue_path: ?[]const u8 = null,
    queue_mode: QueueMode = .file,
    nodes: []config.Node = &.{},
    node_timeout_s: u32 = 30,
    tunnel: bool = false,
    database: []const u8 = "",
    schemas: []Schema = &.{},

    pub fn deinit(self: *App) void {
        for (self.wipe.items) |b| std.crypto.secureZero(u8, b);
        self.arena.deinit();
    }

    pub fn resolveSecrets(self: *App, d: *Diag, strict: bool, skipped: *u32) Error!void {
        const a = self.arena.allocator();
        skipped.* = 0;
        if (try self.fetch(a, self.pg_password_ref, "postgres.password", d, strict, skipped)) |v| self.pg_password = v;
        for (self.nodes, 0..) |*n, i| {
            var what_buf: [96]u8 = undefined;
            const what = std.fmt.bufPrint(&what_buf, "nodes[{s}].token", .{n.name}) catch "nodes[].token";
            if (try self.fetch(a, self.node_token_refs[i], what, d, strict, skipped)) |v| {
                if (std.mem.indexOfAny(u8, v, ",#") != null) {
                    d.set("{s}: bí mật không được chứa ',' hoặc '#'", .{what});
                    return error.Invalid;
                }
                n.token = v;
            }
        }
    }

    fn fetch(self: *App, a: Allocator, ref: SecretRef, what: []const u8, d: *Diag, strict: bool, skipped: *u32) Error!?[]const u8 {
        switch (ref) {
            .none, .inline_ => return null,
            .env => |name| {
                const nz = try a.dupeSentinel(u8, name, 0);
                const v = c.getenv(nz.ptr) orelse {
                    d.set("{s}: biến môi trường {s} không được đặt", .{ what, name });
                    return error.Invalid;
                };
                const val = std.mem.trim(u8, std.mem.span(v), " \t\r\n");
                if (val.len == 0) {
                    d.set("{s}: biến môi trường {s} rỗng", .{ what, name });
                    return error.Invalid;
                }
                const copy = try a.dupe(u8, val);
                try self.wipe.append(a, copy);
                return copy;
            },
            .file => |path| {
                const pz = try a.dupeSentinel(u8, path, 0);
                var st: c.struct_stat = undefined;
                if (c.stat(pz.ptr, &st) != 0) {
                    d.set("{s}: không tìm thấy file '{s}'", .{ what, path });
                    return error.Invalid;
                }
                if (st.st_mode & 0o007 != 0) {
                    d.set("{s}: file '{s}' cho người khác truy cập (mode {o}); chạy chmod 640 hoặc 600", .{ what, path, st.st_mode & 0o777 });
                    return error.Invalid;
                }
                const fd = c.open(pz.ptr, c.O_RDONLY);
                if (fd < 0) {
                    if (!strict) {
                        skipped.* += 1;
                        return null;
                    }
                    d.set("{s}: không đọc được file '{s}' (thiếu quyền?)", .{ what, path });
                    return error.Invalid;
                }
                _ = c.close(fd);
                const raw = readFile(self.arena.child_allocator, path) catch {
                    d.set("{s}: không đọc được file '{s}'", .{ what, path });
                    return error.Invalid;
                };
                defer {
                    std.crypto.secureZero(u8, raw);
                    self.arena.child_allocator.free(raw);
                }
                const val = std.mem.trim(u8, raw, " \t\r\n");
                if (val.len == 0) {
                    d.set("{s}: file '{s}' rỗng", .{ what, path });
                    return error.Invalid;
                }
                const copy = try a.dupe(u8, val);
                try self.wipe.append(a, copy);
                return copy;
            },
        }
    }

    pub fn conninfo(self: *const App, a: Allocator) Allocator.Error![:0]u8 {
        var w = std.Io.Writer.Allocating.init(a);
        errdefer w.deinit();
        try connPart(&w.writer, "host", self.pg_host);
        if (self.pg_port) |p| w.writer.print("port={d} ", .{p}) catch return error.OutOfMemory;
        try connPart(&w.writer, "user", self.pg_user);
        try connPart(&w.writer, "password", self.pg_password);
        try connPart(&w.writer, "dbname", self.database);
        w.writer.writeAll("connect_timeout=5") catch return error.OutOfMemory;
        return try w.toOwnedSliceSentinel(0);
    }

    pub fn nodesText(self: *const App, a: Allocator) Allocator.Error![]u8 {
        var w = std.Io.Writer.Allocating.init(a);
        errdefer w.deinit();
        for (self.nodes, 0..) |n, i| {
            if (i > 0) w.writer.writeByte(',') catch return error.OutOfMemory;
            w.writer.print("{s}={s}", .{ n.name, n.uri }) catch return error.OutOfMemory;
            if (n.token) |t| w.writer.print("#{s}", .{t}) catch return error.OutOfMemory;
        }
        return w.toOwnedSlice();
    }

    pub fn scopeCanonical(self: *const App, a: Allocator) Allocator.Error![]u8 {
        const sorted = try a.dupe(Schema, self.schemas);
        defer a.free(sorted);
        std.mem.sort(Schema, sorted, {}, struct {
            fn lt(_: void, x: Schema, y: Schema) bool {
                return std.mem.lessThan(u8, x.name, y.name);
            }
        }.lt);
        var w = std.Io.Writer.Allocating.init(a);
        errdefer w.deinit();
        w.writer.print("db={s}", .{self.database}) catch return error.OutOfMemory;
        for (sorted) |s| {
            w.writer.print(";{s}=", .{s.name}) catch return error.OutOfMemory;
            if (s.tables) |ts| {
                const tt = try a.dupe([]const u8, ts);
                defer a.free(tt);
                std.mem.sort([]const u8, tt, {}, struct {
                    fn lt(_: void, x: []const u8, y: []const u8) bool {
                        return std.mem.lessThan(u8, x, y);
                    }
                }.lt);
                for (tt, 0..) |t, i| w.writer.print("{s}{s}", .{ if (i > 0) "," else "", t }) catch return error.OutOfMemory;
            } else w.writer.writeByte('*') catch return error.OutOfMemory;
        }
        return w.toOwnedSlice();
    }

    pub fn scopeHash(self: *const App, a: Allocator, out: *[16]u8) Allocator.Error!void {
        const canon = try self.scopeCanonical(a);
        defer a.free(canon);
        _ = std.fmt.bufPrint(out, "{x:0>16}", .{std.hash.Wyhash.hash(0, canon)}) catch unreachable;
    }

    pub fn publicationSql(self: *const App, a: Allocator, pub_name: []const u8) Allocator.Error![]u8 {
        var w = std.Io.Writer.Allocating.init(a);
        errdefer w.deinit();
        const ww = &w.writer;
        var hash: [16]u8 = undefined;
        try self.scopeHash(a, &hash);
        ww.print("DROP PUBLICATION IF EXISTS \"{s}\"; CREATE PUBLICATION \"{s}\" FOR ", .{ pub_name, pub_name }) catch return error.OutOfMemory;
        var first = true;
        var public_whole = false;
        for (self.schemas) |s| if (std.mem.eql(u8, s.name, "public") and s.tables == null) {
            public_whole = true;
        };
        const sep = struct {
            fn put(x: *std.Io.Writer, f: *bool) !void {
                if (!f.*) try x.writeAll(", ");
                f.* = false;
            }
        };
        if (!public_whole) {
            sep.put(ww, &first) catch return error.OutOfMemory;
            ww.writeAll("TABLE \"public\".\"_ddl_log\"") catch return error.OutOfMemory;
        }
        for (self.schemas) |s| {
            if (s.tables) |ts| {
                for (ts) |t| {
                    if (std.mem.eql(u8, s.name, "public") and std.mem.eql(u8, t, "_ddl_log")) continue;
                    sep.put(ww, &first) catch return error.OutOfMemory;
                    ww.print("TABLE \"{s}\".\"{s}\"", .{ s.name, t }) catch return error.OutOfMemory;
                }
            } else {
                sep.put(ww, &first) catch return error.OutOfMemory;
                ww.print("TABLES IN SCHEMA \"{s}\"", .{s.name}) catch return error.OutOfMemory;
            }
        }
        ww.print("; COMMENT ON PUBLICATION \"{s}\" IS 'duck-scope:{s}'", .{ pub_name, hash }) catch return error.OutOfMemory;
        return w.toOwnedSlice();
    }
};

fn connPart(w: *std.Io.Writer, key: []const u8, val: ?[]const u8) Allocator.Error!void {
    const v = val orelse return;
    if (v.len == 0) return;
    w.print("{s}='", .{key}) catch return error.OutOfMemory;
    for (v) |ch| {
        if (ch == '\'' or ch == '\\') w.writeByte('\\') catch return error.OutOfMemory;
        w.writeByte(ch) catch return error.OutOfMemory;
    }
    w.writeAll("' ") catch return error.OutOfMemory;
}

pub const Error = error{ Invalid, ReadFailed } || Allocator.Error;

/// Lý do lỗi, kèm số dòng nếu là lỗi cú pháp YAML. `msg` do người gọi sở hữu qua `arena` của `App`
/// khi thành công; khi lỗi nằm trong bộ đệm cố định của `Diag`.
pub const Diag = struct {
    line: usize = 0,
    buf: [200]u8 = undefined,
    len: usize = 0,

    pub fn message(self: *const Diag) []const u8 {
        return self.buf[0..self.len];
    }
    fn set(self: *Diag, comptime fmt: []const u8, args: anytype) void {
        const s = std.fmt.bufPrint(&self.buf, fmt, args) catch self.buf[0..0];
        self.len = s.len;
    }
};

fn validIdent(n: []const u8) bool {
    if (n.len == 0 or n.len > 63) return false;
    if (!(std.ascii.isAlphabetic(n[0]) or n[0] == '_')) return false;
    for (n) |ch| if (!std.ascii.isAlphanumeric(ch) and ch != '_' and ch != '$') return false;
    return true;
}

fn checkKeys(v: yaml.Value, allowed: []const []const u8, where: []const u8, d: *Diag) Error!void {
    const m = switch (v) {
        .map => |m| m,
        else => {
            d.set("'{s}' phải là một map", .{where});
            return error.Invalid;
        },
    };
    for (m) |p| {
        var ok = false;
        for (allowed) |k| if (std.mem.eql(u8, k, p.key)) {
            ok = true;
        };
        if (!ok) {
            d.set("khóa không hợp lệ '{s}' trong '{s}'", .{ p.key, where });
            return error.Invalid;
        }
    }
}

fn scalarOf(v: yaml.Value, what: []const u8, d: *Diag) Error![]const u8 {
    return switch (v) {
        .scalar => |s| s,
        else => {
            d.set("'{s}' phải là một giá trị đơn", .{what});
            return error.Invalid;
        },
    };
}

fn intOf(comptime T: type, v: yaml.Value, what: []const u8, d: *Diag) Error!T {
    const s = try scalarOf(v, what, d);
    return std.fmt.parseInt(T, s, 10) catch {
        d.set("'{s}' phải là số nguyên hợp lệ, nhận '{s}'", .{ what, s });
        return error.Invalid;
    };
}

fn boolOf(v: yaml.Value, what: []const u8, d: *Diag) Error!bool {
    const s = try scalarOf(v, what, d);
    if (std.mem.eql(u8, s, "true")) return true;
    if (std.mem.eql(u8, s, "false")) return false;
    d.set("'{s}' phải là true hoặc false, nhận '{s}'", .{ what, s });
    return error.Invalid;
}

const Secret = struct { ref: SecretRef, inline_value: ?[]const u8 };

/// Đọc cặp khóa `base` / `base_file` / `base_env` (chỉ được dùng một).
fn secretField(m: yaml.Value, base: []const u8, owner: []const u8, d: *Diag) Error!Secret {
    var buf: [2][32]u8 = undefined;
    const kf = std.fmt.bufPrint(&buf[0], "{s}_file", .{base}) catch unreachable;
    const ke = std.fmt.bufPrint(&buf[1], "{s}_env", .{base}) catch unreachable;
    const v_in = m.get(base);
    const v_file = m.get(kf);
    const v_env = m.get(ke);
    const n = @as(u8, @intFromBool(v_in != null)) + @intFromBool(v_file != null) + @intFromBool(v_env != null);
    if (n > 1) {
        d.set("'{s}': chỉ khai báo một trong {s}, {s}_file, {s}_env", .{ owner, base, base, base });
        return error.Invalid;
    }
    if (v_file) |v| {
        const p = try scalarOf(v, kf, d);
        if (p.len == 0 or p[0] != '/') {
            d.set("'{s}.{s}' phải là đường dẫn tuyệt đối", .{ owner, kf });
            return error.Invalid;
        }
        return .{ .ref = .{ .file = p }, .inline_value = null };
    }
    if (v_env) |v| {
        const e = try scalarOf(v, ke, d);
        if (e.len == 0) {
            d.set("'{s}.{s}' rỗng", .{ owner, ke });
            return error.Invalid;
        }
        return .{ .ref = .{ .env = e }, .inline_value = null };
    }
    if (v_in) |v| {
        const t = try scalarOf(v, base, d);
        if (t.len == 0) return .{ .ref = .none, .inline_value = null };
        return .{ .ref = .inline_, .inline_value = t };
    }
    return .{ .ref = .none, .inline_value = null };
}

pub fn parse(gpa: Allocator, text: []const u8, d: *Diag) Error!App {
    var app = App{ .arena = std.heap.ArenaAllocator.init(gpa) };
    errdefer app.arena.deinit();
    const a = app.arena.allocator();
    var yd: yaml.Diag = .{};
    // các giá trị trỏ vào văn bản nguồn: sao chép vào arena để App sống độc lập với `text`
    const text_copy = try a.dupe(u8, text);
    try app.wipe.append(a, text_copy);
    const root = yaml.parse(a, text_copy, &yd) catch |e| switch (e) {
        error.BadYaml => {
            d.line = yd.line;
            d.set("dòng {d}: {s}", .{ yd.line, yd.msg });
            return error.Invalid;
        },
        error.OutOfMemory => return error.OutOfMemory,
    };
    try checkKeys(root, &.{ "postgres", "queue", "nodes", "node_timeout_s", "tunnel", "replicate" }, "(gốc)", d);

    if (root.get("postgres")) |pg| {
        try checkKeys(pg, &.{ "host", "port", "user", "password", "password_file", "password_env" }, "postgres", d);
        if (pg.get("host")) |v| app.pg_host = try scalarOf(v, "postgres.host", d);
        if (pg.get("port")) |v| app.pg_port = try intOf(u16, v, "postgres.port", d);
        if (pg.get("user")) |v| app.pg_user = try scalarOf(v, "postgres.user", d);
        const sec = try secretField(pg, "password", "postgres", d);
        app.pg_password_ref = sec.ref;
        app.pg_password = sec.inline_value;
        if (sec.ref == .inline_) app.has_inline_secret = true;
    }
    if (root.get("queue")) |q| {
        try checkKeys(q, &.{ "path", "mode" }, "queue", d);
        if (q.get("path")) |v| app.queue_path = try scalarOf(v, "queue.path", d);
        if (q.get("mode")) |v| {
            const m = try scalarOf(v, "queue.mode", d);
            if (std.mem.eql(u8, m, "wal")) {
                app.queue_mode = .wal;
            } else if (std.mem.eql(u8, m, "file")) {
                app.queue_mode = .file;
            } else {
                d.set("queue.mode phải là 'file' hoặc 'wal'", .{});
                return error.Invalid;
            }
        }
        if (app.queue_mode == .wal and app.queue_path != null) {
            d.set("queue.path không dùng khi queue.mode là 'wal'", .{});
            return error.Invalid;
        }
    }
    if (root.get("node_timeout_s")) |v| {
        app.node_timeout_s = try intOf(u32, v, "node_timeout_s", d);
        if (app.node_timeout_s == 0) {
            d.set("node_timeout_s phải > 0", .{});
            return error.Invalid;
        }
    }

    if (root.get("tunnel")) |v| app.tunnel = try boolOf(v, "tunnel", d);

    if (root.get("nodes")) |nv| {
        const items = switch (nv) {
            .seq => |s| s,
            else => {
                d.set("'nodes' phải là danh sách", .{});
                return error.Invalid;
            },
        };
        var list: std.ArrayList(config.Node) = .empty;
        var refs: std.ArrayList(SecretRef) = .empty;
        for (items) |it| {
            try checkKeys(it, &.{ "name", "uri", "token", "token_file", "token_env", "appender" }, "nodes[]", d);
            const name = try scalarOf(it.get("name") orelse {
                d.set("node thiếu 'name'", .{});
                return error.Invalid;
            }, "nodes[].name", d);
            const uri = try scalarOf(it.get("uri") orelse {
                d.set("node '{s}' thiếu 'uri'", .{name});
                return error.Invalid;
            }, "nodes[].uri", d);
            if (!config.validName(name)) {
                d.set("tên node không hợp lệ: '{s}'", .{name});
                return error.Invalid;
            }
            if (uri.len == 0 or std.mem.indexOfAny(u8, uri, ",#=") != null) {
                d.set("uri của node '{s}' không hợp lệ", .{name});
                return error.Invalid;
            }
            const sec = try secretField(it, "token", name, d);
            var token: ?[]const u8 = sec.inline_value;
            if (token) |t| {
                if (std.mem.indexOfAny(u8, t, ",#") != null) {
                    d.set("token của node '{s}' không được chứa ',' hoặc '#'", .{name});
                    return error.Invalid;
                }
                app.has_inline_secret = true;
            }
            if (token != null and token.?.len == 0) token = null;
            for (list.items) |o| if (std.mem.eql(u8, o.name, name)) {
                d.set("node trùng tên: '{s}'", .{name});
                return error.Invalid;
            };
            var appender = false;
            if (it.get("appender")) |av| appender = try boolOf(av, "nodes[].appender", d);
            try list.append(a, .{ .name = name, .uri = uri, .token = token, .appender = appender });
            try refs.append(a, sec.ref);
        }
        app.nodes = try list.toOwnedSlice(a);
        app.node_token_refs = try refs.toOwnedSlice(a);
    }
    if (app.nodes.len > 0 and app.queue_path == null and app.queue_mode == .file) {
        d.set("queue.path là bắt buộc khi có node", .{});
        return error.Invalid;
    }

    const rep = root.get("replicate") orelse {
        d.set("thiếu mục 'replicate'", .{});
        return error.Invalid;
    };
    try checkKeys(rep, &.{ "database", "schemas" }, "replicate", d);
    app.database = try scalarOf(rep.get("database") orelse {
        d.set("thiếu 'replicate.database'", .{});
        return error.Invalid;
    }, "replicate.database", d);
    if (app.database.len == 0 or app.database.len > 63) {
        d.set("replicate.database không hợp lệ", .{});
        return error.Invalid;
    }
    const sv = rep.get("schemas") orelse {
        d.set("thiếu 'replicate.schemas'", .{});
        return error.Invalid;
    };
    const sitems = switch (sv) {
        .seq => |s| s,
        else => {
            d.set("'replicate.schemas' phải là danh sách", .{});
            return error.Invalid;
        },
    };
    if (sitems.len == 0) {
        d.set("replicate.schemas không được rỗng", .{});
        return error.Invalid;
    }
    var schemas: std.ArrayList(Schema) = .empty;
    for (sitems) |it| {
        var s: Schema = undefined;
        switch (it) {
            .scalar => |name| s = .{ .name = name },
            .map => {
                try checkKeys(it, &.{ "name", "tables" }, "replicate.schemas[]", d);
                s = .{ .name = try scalarOf(it.get("name") orelse {
                    d.set("schema thiếu 'name'", .{});
                    return error.Invalid;
                }, "schemas[].name", d) };
                if (it.get("tables")) |tv| {
                    const titems = switch (tv) {
                        .seq => |x| x,
                        else => {
                            d.set("'tables' của schema '{s}' phải là danh sách", .{s.name});
                            return error.Invalid;
                        },
                    };
                    if (titems.len == 0) {
                        d.set("'tables' của schema '{s}' rỗng: bỏ khóa này để lấy cả schema", .{s.name});
                        return error.Invalid;
                    }
                    var tl: std.ArrayList([]const u8) = .empty;
                    for (titems) |t| {
                        const tn = try scalarOf(t, "tables[]", d);
                        if (!validIdent(tn)) {
                            d.set("tên bảng không hợp lệ: '{s}'", .{tn});
                            return error.Invalid;
                        }
                        for (tl.items) |o| if (std.mem.eql(u8, o, tn)) {
                            d.set("bảng trùng trong schema '{s}': '{s}'", .{ s.name, tn });
                            return error.Invalid;
                        };
                        try tl.append(a, tn);
                    }
                    s.tables = try tl.toOwnedSlice(a);
                }
            },
            .seq => {
                d.set("phần tử của 'replicate.schemas' không hợp lệ", .{});
                return error.Invalid;
            },
        }
        if (!validIdent(s.name)) {
            d.set("tên schema không hợp lệ: '{s}'", .{s.name});
            return error.Invalid;
        }
        if (std.mem.startsWith(u8, s.name, "pg_") or std.mem.eql(u8, s.name, "information_schema")) {
            d.set("không thể replicate schema hệ thống '{s}'", .{s.name});
            return error.Invalid;
        }
        for (schemas.items) |o| if (std.mem.eql(u8, o.name, s.name)) {
            d.set("schema trùng: '{s}'", .{s.name});
            return error.Invalid;
        };
        try schemas.append(a, s);
    }
    app.schemas = try schemas.toOwnedSlice(a);
    return app;
}

/// Đọc cả file (tối đa 1 MiB). Trả về bộ nhớ cấp bằng `gpa`.
pub fn readFile(gpa: Allocator, path: []const u8) Error![]u8 {
    const pz = try gpa.dupeSentinel(u8, path, 0);
    defer gpa.free(pz);
    const fd = c.open(pz.ptr, c.O_RDONLY);
    if (fd < 0) return error.ReadFailed;
    defer _ = c.close(fd);
    var buf: std.ArrayList(u8) = .empty;
    errdefer buf.deinit(gpa);
    var chunk: [4096]u8 = undefined;
    while (true) {
        const n = c.read(fd, &chunk, chunk.len);
        if (n < 0) return error.ReadFailed;
        if (n == 0) break;
        try buf.appendSlice(gpa, chunk[0..@intCast(n)]);
        if (buf.items.len > 1 << 20) return error.ReadFailed;
    }
    return buf.toOwnedSlice(gpa);
}

pub fn loadFile(gpa: Allocator, path: []const u8, d: *Diag) Error!App {
    const text = readFile(gpa, path) catch |e| {
        if (e == error.ReadFailed) d.set("không đọc được file '{s}'", .{path});
        return e;
    };
    defer {
        std.crypto.secureZero(u8, text);
        gpa.free(text);
    }
    var app = try parse(gpa, text, d);
    errdefer app.deinit();
    if (app.has_inline_secret) {
        const pz = try gpa.dupeSentinel(u8, path, 0);
        defer gpa.free(pz);
        var st: c.struct_stat = undefined;
        if (c.stat(pz.ptr, &st) == 0 and st.st_mode & 0o007 != 0) {
            d.set("'{s}' chứa mật khẩu/token viết thẳng nhưng ai cũng đọc được (mode {o}); chmod 640/600, hoặc dùng password_file/token_file", .{ path, st.st_mode & 0o777 });
            return error.Invalid;
        }
    }
    return app;
}

// ---------------- tests ----------------

test "queue.mode wal: node không cần queue.path" {
    const a = std.testing.allocator;
    var d: Diag = .{};
    var app = try parse(a,
        \\queue:
        \\  mode: wal
        \\nodes:
        \\  - name: n1
        \\    uri: /tmp/x.duckdb
        \\replicate:
        \\  database: app
        \\  schemas: [public]
    , &d);
    defer app.deinit();
    try std.testing.expectEqual(QueueMode.wal, app.queue_mode);
    try std.testing.expect(app.queue_path == null);
}

test "đọc cấu hình đầy đủ" {
    const a = std.testing.allocator;
    var d: Diag = .{};
    var app = try parse(a,
        \\postgres:
        \\  host: /var/run/postgresql
        \\  port: 5432
        \\  user: o'brien
        \\queue:
        \\  path: /var/lib/duck/queue.duckdb
        \\nodes:
        \\  - name: n1
        \\    uri: "node:localhost:9494"
        \\    token: secret
        \\  - name: n2
        \\    uri: /tmp/x.duckdb
        \\node_timeout_s: 10
        \\replicate:
        \\  database: app
        \\  schemas:
        \\    - public
        \\    - name: sales
        \\      tables: [orders, items]
    , &d);
    defer app.deinit();
    try std.testing.expectEqualStrings("/var/lib/duck/queue.duckdb", app.queue_path.?);
    try std.testing.expectEqual(@as(usize, 2), app.nodes.len);
    try std.testing.expectEqualStrings("secret", app.nodes[0].token.?);
    try std.testing.expect(app.nodes[1].token == null);
    try std.testing.expectEqual(@as(u32, 10), app.node_timeout_s);
    try std.testing.expectEqual(@as(usize, 2), app.schemas.len);
    try std.testing.expect(app.schemas[0].tables == null);
    try std.testing.expectEqualStrings("items", app.schemas[1].tables.?[1]);

    const ci = try app.conninfo(a);
    defer a.free(ci);
    try std.testing.expectEqualStrings("host='/var/run/postgresql' port=5432 user='o\\'brien' dbname='app' connect_timeout=5", ci);
    const nt = try app.nodesText(a);
    defer a.free(nt);
    try std.testing.expectEqualStrings("n1=node:localhost:9494#secret,n2=/tmp/x.duckdb", nt);
    // chuỗi node phải đọc lại được bằng parseNodes
    const back = try config.parseNodes(a, nt);
    defer a.free(back);
    try std.testing.expectEqual(@as(usize, 2), back.len);
}

test "publication SQL theo phạm vi" {
    const a = std.testing.allocator;
    var d: Diag = .{};
    var all = try parse(a,
        \\replicate:
        \\  database: app
        \\  schemas: [public, sales]
    , &d);
    defer all.deinit();
    const s1 = try all.publicationSql(a, "duck_pub");
    defer a.free(s1);
    try std.testing.expect(std.mem.indexOf(u8, s1, "FOR TABLES IN SCHEMA \"public\", TABLES IN SCHEMA \"sales\";") != null);
    try std.testing.expect(std.mem.indexOf(u8, s1, "_ddl_log") == null); // nằm trong schema public

    var some = try parse(a,
        \\replicate:
        \\  database: app
        \\  schemas:
        \\    - name: sales
        \\      tables: [orders]
        \\    - name: public
        \\      tables: [users]
    , &d);
    defer some.deinit();
    const s2 = try some.publicationSql(a, "duck_pub");
    defer a.free(s2);
    try std.testing.expect(std.mem.indexOf(u8, s2, "FOR TABLE \"public\".\"_ddl_log\", TABLE \"sales\".\"orders\", TABLE \"public\".\"users\";") != null);
}

test "băm phạm vi không phụ thuộc thứ tự" {
    const a = std.testing.allocator;
    var d: Diag = .{};
    var x = try parse(a, "replicate:\n  database: app\n  schemas:\n    - a\n    - name: b\n      tables: [t2, t1]\n", &d);
    defer x.deinit();
    var y = try parse(a, "replicate:\n  database: app\n  schemas:\n    - name: b\n      tables: [t1, t2]\n    - a\n", &d);
    defer y.deinit();
    var z = try parse(a, "replicate:\n  database: other\n  schemas:\n    - a\n    - name: b\n      tables: [t2, t1]\n", &d);
    defer z.deinit();
    var hx: [16]u8 = undefined;
    var hy: [16]u8 = undefined;
    var hz: [16]u8 = undefined;
    try x.scopeHash(a, &hx);
    try y.scopeHash(a, &hy);
    try z.scopeHash(a, &hz);
    try std.testing.expectEqualStrings(&hx, &hy);
    try std.testing.expect(!std.mem.eql(u8, &hx, &hz));
}

fn expectInvalid(text: []const u8, needle: []const u8) !void {
    var d: Diag = .{};
    const r = parse(std.testing.allocator, text, &d);
    if (r) |*app| {
        var x = app.*;
        x.deinit();
        return error.ExpectedInvalid;
    } else |e| try std.testing.expectEqual(error.Invalid, e);
    if (std.mem.indexOf(u8, d.message(), needle) == null) {
        std.debug.print("thông báo '{s}' không chứa '{s}'\n", .{ d.message(), needle });
        return error.WrongMessage;
    }
}

test "từ chối cấu hình sai" {
    const ok_tail = "replicate:\n  database: app\n  schemas: [public]\n";
    try expectInvalid("", "replicate");
    try expectInvalid("replicate:\n  schemas: [public]\n", "database");
    try expectInvalid("replicate:\n  database: app\n", "schemas");
    try expectInvalid("replicate:\n  database: app\n  schemas: []\n", "rỗng");
    try expectInvalid("replicate:\n  database: app\n  schemas: [\"a b\"]\n", "tên schema");
    try expectInvalid("replicate:\n  database: app\n  schemas: [pg_catalog]\n", "hệ thống");
    try expectInvalid("replicate:\n  database: app\n  schemas: [a, a]\n", "trùng");
    try expectInvalid("replicate:\n  database: app\n  schemas:\n    - name: a\n      tables: [\"x;drop\"]\n", "tên bảng");
    try expectInvalid("replicate:\n  database: app\n  schemas:\n    - name: a\n      tables: []\n", "rỗng");
    try expectInvalid("replicat:\n  x: 1\n" ++ ok_tail, "khóa không hợp lệ");
    try expectInvalid("queue:\n  host: x\n" ++ ok_tail, "queue");
    try expectInvalid("nodes:\n  - name: n1\n    uri: x\n  - name: n2\n    uri: y\n" ++ ok_tail, "queue.path");
    try expectInvalid("queue:\n  mode: kafka\n" ++ ok_tail, "queue.mode");
    try expectInvalid("queue:\n  mode: wal\n  path: /x\n" ++ ok_tail, "queue.path");
    try expectInvalid("nodes:\n  - name: n1\n" ++ ok_tail, "uri");
    try expectInvalid("nodes:\n  - name: n1\n    uri: x\n  - name: n1\n    uri: y\n" ++ ok_tail, "trùng");
    try expectInvalid("node_timeout_s: 0\n" ++ ok_tail, "node_timeout_s");
    try expectInvalid("queue: [\n" ++ ok_tail, "flow sequence");
}

test "đọc file không tồn tại" {
    var d: Diag = .{};
    try std.testing.expectError(error.ReadFailed, loadFile(std.testing.allocator, "/nonexistent/duck.yaml", &d));
    try std.testing.expect(std.mem.indexOf(u8, d.message(), "không đọc được") != null);
}

test "App độc lập với văn bản nguồn" {
    const a = std.testing.allocator;
    const text = try a.dupe(u8, "replicate:\n  database: appdb\n  schemas: [public]\n");
    var d: Diag = .{};
    var app = try parse(a, text, &d);
    defer app.deinit();
    @memset(text, 'X');
    a.free(text);
    try std.testing.expectEqualStrings("appdb", app.database);
    try std.testing.expectEqualStrings("public", app.schemas[0].name);
}

// ---- bí mật: file, biến môi trường, quyền ----
fn writeSecret(path: [:0]const u8, text: []const u8, mode: c_uint) !void {
    _ = c.unlink(path.ptr);
    const fd = c.open(path.ptr, c.O_WRONLY | c.O_CREAT | c.O_TRUNC, mode);
    if (fd < 0) return error.TmpFailed;
    defer _ = c.close(fd);
    if (c.write(fd, text.ptr, text.len) != @as(isize, @intCast(text.len))) return error.TmpFailed;
    _ = c.fchmod(fd, @intCast(mode)); // umask có thể đã bớt quyền
}

fn resolveText(a: Allocator, text: []const u8, d: *Diag, strict: bool) Error!App {
    var app = try parse(a, text, d);
    errdefer app.deinit();
    var skipped: u32 = 0;
    try app.resolveSecrets(d, strict, &skipped);
    return app;
}

const tail = "replicate:\n  database: app\n  schemas: [public]\n";

test "bí mật từ file và biến môi trường" {
    const a = std.testing.allocator;
    try writeSecret("/tmp/duck_sec_tok", "tok3n-from-file\n", 0o600);
    try writeSecret("/tmp/duck_sec_pw", "  s3cr3t  \n", 0o640);
    defer _ = c.unlink("/tmp/duck_sec_tok");
    defer _ = c.unlink("/tmp/duck_sec_pw");
    _ = c.setenv("DUCK_TEST_TOKEN", "tok-from-env", 1);
    var d: Diag = .{};
    var app = try resolveText(a,
        \\postgres:
        \\  password_file: /tmp/duck_sec_pw
        \\queue:
        \\  path: /tmp/duck_sec_queue.duckdb
        \\nodes:
        \\  - { name: n1, uri: "node:h:1", token_file: /tmp/duck_sec_tok }
        \\  - { name: n2, uri: "node:h:2", token_env: DUCK_TEST_TOKEN }
        \\  - { name: n3, uri: "node:h:3", token: inline }
        \\  - { name: n4, uri: /tmp/x.duckdb }
        ++ "\n" ++ tail, &d, true);
    defer app.deinit();
    try std.testing.expectEqualStrings("tok3n-from-file", app.nodes[0].token.?);
    try std.testing.expectEqualStrings("tok-from-env", app.nodes[1].token.?);
    try std.testing.expectEqualStrings("inline", app.nodes[2].token.?);
    try std.testing.expect(app.nodes[3].token == null);
    try std.testing.expect(app.has_inline_secret);
    const ci = try app.conninfo(a);
    defer a.free(ci);
    try std.testing.expect(std.mem.indexOf(u8, ci, "password='s3cr3t'") != null);
    // chuỗi node có token đã giải quyết
    const nt = try app.nodesText(a);
    defer a.free(nt);
    try std.testing.expect(std.mem.indexOf(u8, nt, "n1=node:h:1#tok3n-from-file") != null);
}

test "từ chối bí mật sai: quyền rộng, thiếu, rỗng, biến chưa đặt, khai báo trùng" {
    const a = std.testing.allocator;
    var d: Diag = .{};
    try writeSecret("/tmp/duck_sec_open", "x1234", 0o644);
    try writeSecret("/tmp/duck_sec_empty", "  \n", 0o600);
    defer _ = c.unlink("/tmp/duck_sec_open");
    defer _ = c.unlink("/tmp/duck_sec_empty");
    const n = "queue: { path: /tmp/duck_sec_queue }\nnodes:\n  - { name: n1, uri: \"node:h:1\", ";
    try std.testing.expectError(error.Invalid, resolveText(a, n ++ "token_file: /tmp/duck_sec_open }\n" ++ tail, &d, true));
    try std.testing.expect(std.mem.indexOf(u8, d.message(), "cho người khác truy cập") != null);
    try std.testing.expectError(error.Invalid, resolveText(a, n ++ "token_file: /tmp/duck_sec_nope }\n" ++ tail, &d, true));
    try std.testing.expect(std.mem.indexOf(u8, d.message(), "không tìm thấy") != null);
    try std.testing.expectError(error.Invalid, resolveText(a, n ++ "token_file: /tmp/duck_sec_empty }\n" ++ tail, &d, true));
    try std.testing.expect(std.mem.indexOf(u8, d.message(), "rỗng") != null);
    try std.testing.expectError(error.Invalid, resolveText(a, n ++ "token_env: DUCK_TEST_KHONG_DAT }\n" ++ tail, &d, true));
    try std.testing.expect(std.mem.indexOf(u8, d.message(), "không được đặt") != null);
    // lỗi cú pháp tại parse
    try std.testing.expectError(error.Invalid, parse(a, n ++ "token: a, token_env: B }\n" ++ tail, &d));
    try std.testing.expect(std.mem.indexOf(u8, d.message(), "chỉ khai báo một") != null);
    try std.testing.expectError(error.Invalid, parse(a, n ++ "token_file: relative/path }\n" ++ tail, &d));
    try std.testing.expect(std.mem.indexOf(u8, d.message(), "tuyệt đối") != null);
    try std.testing.expectError(error.Invalid, parse(a, "postgres:\n  password: a\n  password_env: B\n" ++ tail, &d));
}

test "file cấu hình có bí mật inline không được cho người khác đọc" {
    const a = std.testing.allocator;
    var d: Diag = .{};
    try writeSecret("/tmp/duck_sec_cfg", "queue: { path: /tmp/duck_sec_queue }\nnodes:\n  - { name: n1, uri: \"node:h:1\", token: abcd }\n" ++ tail, 0o644);
    defer _ = c.unlink("/tmp/duck_sec_cfg");
    try std.testing.expectError(error.Invalid, loadFile(a, "/tmp/duck_sec_cfg", &d));
    try std.testing.expect(std.mem.indexOf(u8, d.message(), "ai cũng đọc được") != null);
    _ = c.chmod("/tmp/duck_sec_cfg", 0o640);
    var app = try loadFile(a, "/tmp/duck_sec_cfg", &d);
    app.deinit();
    // không có bí mật inline thì mode 644 vẫn được
    try writeSecret("/tmp/duck_sec_cfg2", "queue: { path: /tmp/duck_sec_queue }\nnodes:\n  - { name: n1, uri: \"node:h:1\", token_env: X }\n" ++ tail, 0o644);
    defer _ = c.unlink("/tmp/duck_sec_cfg2");
    var app2 = try loadFile(a, "/tmp/duck_sec_cfg2", &d);
    app2.deinit();
}
