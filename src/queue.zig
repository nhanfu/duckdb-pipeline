const std = @import("std");
const c = @import("c");
const Allocator = std.mem.Allocator;

pub fn bufZ(buf: []u8, comptime fmt: []const u8, args: anytype) error{NoSpaceLeft}![:0]const u8 {
    const s = try std.fmt.bufPrint(buf, fmt ++ "\x00", args);
    return s[0 .. s.len - 1 :0];
}

fn randomBytes(buf: []u8) void {
    _ = std.os.linux.getrandom(buf.ptr, buf.len, 0);
}

pub const Entry = struct {
    id: []const u8,
    lsn: u64,
    msg: []const u8,
};

pub const Error = error{ OpenFailed, QueryFailed, OutOfMemory };

const Stored = struct { seq: u64, lsn: u64, msg: []u8 };

pub const Queue = struct {
    gpa: Allocator,
    scratch: std.heap.ArenaAllocator,
    epoch: [16]u8 = undefined,
    next_seq: u64 = 1,
    mem: bool,
    items: std.ArrayList(Stored) = .empty,
    rels: std.AutoHashMapUnmanaged(u32, []u8) = .empty,
    db: c.duckdb_database = null,
    conn: c.duckdb_connection = null,
    pending: std.ArrayList(Stored) = .empty,
    err: [256]u8 = undefined,
    err_len: usize = 0,

    pub fn open(gpa: Allocator, path: ?[:0]const u8) Error!Queue {
        var q = Queue{ .gpa = gpa, .scratch = std.heap.ArenaAllocator.init(gpa), .mem = path == null };
        errdefer q.scratch.deinit();
        if (path) |p| {
            if (c.duckdb_open(p.ptr, &q.db) != c.DuckDBSuccess) return error.OpenFailed;
            errdefer c.duckdb_close(&q.db);
            if (c.duckdb_connect(q.db, &q.conn) != c.DuckDBSuccess) return error.OpenFailed;
            errdefer c.duckdb_disconnect(&q.conn);
            try q.exec("CREATE TABLE IF NOT EXISTS events(seq BIGINT PRIMARY KEY, lsn UBIGINT, msg BLOB)");
            try q.exec("CREATE TABLE IF NOT EXISTS rels(oid UBIGINT PRIMARY KEY, raw BLOB)");
            try q.exec("CREATE TABLE IF NOT EXISTS meta(k VARCHAR PRIMARY KEY, v VARCHAR)");
            try q.exec("INSERT INTO meta SELECT 'epoch', '' WHERE NOT EXISTS (SELECT 1 FROM meta WHERE k = 'epoch')");
            var r: c.duckdb_result = undefined;
            try q.query("SELECT v FROM meta WHERE k = 'epoch'", &r);
            defer c.duckdb_destroy_result(&r);
            const cur = c.duckdb_value_varchar(&r, 0, 0);
            defer c.duckdb_free(cur);
            const cur_s = std.mem.span(cur);
            if (cur_s.len == 32) {
                _ = std.fmt.hexToBytes(&q.epoch, cur_s) catch return error.OpenFailed;
            } else {
                randomBytes(&q.epoch);
                const hx = std.fmt.bytesToHex(q.epoch, .lower);
                var sql: [96]u8 = undefined;
                const s = bufZ(&sql, "UPDATE meta SET v = '{s}' WHERE k = 'epoch'", .{hx[0..]}) catch unreachable;
                try q.exec(s);
            }
            var mx: c.duckdb_result = undefined;
            try q.query("SELECT coalesce(max(seq), 0) FROM events", &mx);
            defer c.duckdb_destroy_result(&mx);
            q.next_seq = @as(u64, @intCast(c.duckdb_value_int64(&mx, 0, 0))) + 1;
        } else {
            randomBytes(&q.epoch);
        }
        return q;
    }

    pub fn deinit(self: *Queue) void {
        for (self.items.items) |s| self.gpa.free(s.msg);
        self.items.deinit(self.gpa);
        for (self.pending.items) |s| self.gpa.free(s.msg);
        self.pending.deinit(self.gpa);
        var it = self.rels.valueIterator();
        while (it.next()) |v| self.gpa.free(v.*);
        self.rels.deinit(self.gpa);
        if (self.conn != null) c.duckdb_disconnect(&self.conn);
        if (self.db != null) c.duckdb_close(&self.db);
        self.scratch.deinit();
    }

    pub fn epochHex(self: *const Queue) [32]u8 {
        return std.fmt.bytesToHex(self.epoch, .lower);
    }

    pub fn errorMessage(self: *const Queue) []const u8 {
        return self.err[0..self.err_len];
    }

    fn setErr(self: *Queue, msg: []const u8) void {
        const n = @min(msg.len, self.err.len);
        @memcpy(self.err[0..n], msg[0..n]);
        self.err_len = n;
    }

    fn exec(self: *Queue, sql: [:0]const u8) Error!void {
        var r: c.duckdb_result = undefined;
        try self.query(sql, &r);
        c.duckdb_destroy_result(&r);
    }

    fn query(self: *Queue, sql: [:0]const u8, out: *c.duckdb_result) Error!void {
        if (c.duckdb_query(self.conn, sql.ptr, out) != c.DuckDBSuccess) {
            const m = c.duckdb_result_error(out);
            self.setErr(if (m != null) std.mem.span(m) else "lỗi không rõ");
            c.duckdb_destroy_result(out);
            return error.QueryFailed;
        }
    }

    pub fn append(self: *Queue, lsn: u64, msg: []const u8) Error!void {
        const copy = self.gpa.dupe(u8, msg) catch return error.OutOfMemory;
        const s = Stored{ .seq = self.next_seq, .lsn = lsn, .msg = copy };
        self.next_seq += 1;
        if (self.mem) {
            self.items.append(self.gpa, s) catch {
                self.gpa.free(copy);
                return error.OutOfMemory;
            };
        } else {
            self.pending.append(self.gpa, s) catch {
                self.gpa.free(copy);
                return error.OutOfMemory;
            };
        }
    }

    pub fn commit(self: *Queue) Error!void {
        if (self.mem or self.pending.items.len == 0) return;
        try self.exec("BEGIN");
        errdefer self.exec("ROLLBACK") catch {};
        var st: c.duckdb_prepared_statement = null;
        if (c.duckdb_prepare(self.conn, "INSERT INTO events VALUES (?, ?, ?)", &st) != c.DuckDBSuccess) {
            const m = c.duckdb_prepare_error(st);
            self.setErr(if (m != null) std.mem.span(m) else "prepare");
            c.duckdb_destroy_prepare(&st);
            return error.QueryFailed;
        }
        defer c.duckdb_destroy_prepare(&st);
        for (self.pending.items) |s| {
            _ = c.duckdb_bind_int64(st, 1, @intCast(s.seq));
            _ = c.duckdb_bind_uint64(st, 2, s.lsn);
            _ = c.duckdb_bind_blob(st, 3, s.msg.ptr, @intCast(s.msg.len));
            var r: c.duckdb_result = undefined;
            if (c.duckdb_execute_prepared(st, &r) != c.DuckDBSuccess) {
                const m = c.duckdb_result_error(&r);
                self.setErr(if (m != null) std.mem.span(m) else "insert");
                c.duckdb_destroy_result(&r);
                return error.QueryFailed;
            }
            c.duckdb_destroy_result(&r);
        }
        try self.exec("COMMIT");
        for (self.pending.items) |s| self.gpa.free(s.msg);
        self.pending.clearRetainingCapacity();
    }

    pub fn backlog(self: *const Queue) usize {
        return self.items.items.len;
    }

    pub fn readAfter(self: *Queue, after: u64, count: usize) Error![]Entry {
        _ = self.scratch.reset(.retain_capacity);
        const a = self.scratch.allocator();
        var out: std.ArrayList(Entry) = .empty;
        if (self.mem) {
            for (self.items.items) |s| {
                if (s.seq <= after) continue;
                if (out.items.len >= count) break;
                try out.append(a, try self.entry(a, s));
            }
            return out.toOwnedSlice(a);
        }
        var buf: [160]u8 = undefined;
        const sql = bufZ(&buf, "SELECT seq, lsn::UBIGINT, msg FROM events WHERE seq > {d} ORDER BY seq LIMIT {d}", .{ after, count }) catch unreachable;
        var r: c.duckdb_result = undefined;
        try self.query(sql, &r);
        defer c.duckdb_destroy_result(&r);
        const n: usize = @intCast(c.duckdb_row_count(&r));
        for (0..n) |i| {
            const seq: u64 = @intCast(c.duckdb_value_int64(&r, 0, i));
            const lsn = c.duckdb_value_uint64(&r, 1, i);
            const b = c.duckdb_value_blob(&r, 2, i);
            defer c.duckdb_free(b.data);
            const msg = try a.dupe(u8, @as([*]const u8, @ptrCast(b.data))[0..@intCast(b.size)]);
            try out.append(a, try self.entry(a, .{ .seq = seq, .lsn = lsn, .msg = msg }));
        }
        return out.toOwnedSlice(a);
    }

    fn entry(self: *const Queue, a: Allocator, s: Stored) Allocator.Error!Entry {
        const ep = self.epochHex();
        const id = try std.fmt.allocPrint(a, "{s}-{d}", .{ ep[0..], s.seq });
        return .{ .id = id, .lsn = s.lsn, .msg = s.msg };
    }

    pub fn trimBefore(self: *Queue, upto: u64) Error!void {
        if (self.mem) {
            var k: usize = 0;
            while (k < self.items.items.len and self.items.items[k].seq <= upto) : (k += 1) {
                self.gpa.free(self.items.items[k].msg);
            }
            if (k == 0) return;
            const rest = self.items.items.len - k;
            std.mem.copyForwards(Stored, self.items.items[0..rest], self.items.items[k..]);
            self.items.shrinkRetainingCapacity(rest);
            return;
        }
        var buf: [96]u8 = undefined;
        const sql = bufZ(&buf, "DELETE FROM events WHERE seq <= {d}", .{upto}) catch unreachable;
        try self.exec(sql);
    }

    pub fn setRel(self: *Queue, oid: u32, raw: []const u8) Error!void {
        if (self.mem) {
            const copy = self.gpa.dupe(u8, raw) catch return error.OutOfMemory;
            const gop = self.rels.getOrPut(self.gpa, oid) catch {
                self.gpa.free(copy);
                return error.OutOfMemory;
            };
            if (gop.found_existing) self.gpa.free(gop.value_ptr.*);
            gop.value_ptr.* = copy;
            return;
        }
        var st: c.duckdb_prepared_statement = null;
        if (c.duckdb_prepare(self.conn, "INSERT OR REPLACE INTO rels VALUES (?, ?)", &st) != c.DuckDBSuccess) {
            c.duckdb_destroy_prepare(&st);
            return error.QueryFailed;
        }
        defer c.duckdb_destroy_prepare(&st);
        _ = c.duckdb_bind_uint64(st, 1, oid);
        _ = c.duckdb_bind_blob(st, 2, raw.ptr, @intCast(raw.len));
        var r: c.duckdb_result = undefined;
        if (c.duckdb_execute_prepared(st, &r) != c.DuckDBSuccess) {
            c.duckdb_destroy_result(&r);
            return error.QueryFailed;
        }
        c.duckdb_destroy_result(&r);
    }

    pub fn loadRel(self: *Queue, oid: u32) Error!?[]const u8 {
        if (self.mem) {
            return if (self.rels.get(oid)) |v| v else null;
        }
        var buf: [96]u8 = undefined;
        const sql = bufZ(&buf, "SELECT raw FROM rels WHERE oid = {d}", .{oid}) catch unreachable;
        var r: c.duckdb_result = undefined;
        try self.query(sql, &r);
        defer c.duckdb_destroy_result(&r);
        if (c.duckdb_row_count(&r) == 0) return null;
        const b = c.duckdb_value_blob(&r, 0, 0);
        defer c.duckdb_free(b.data);
        return try self.scratch.allocator().dupe(u8, @as([*]const u8, @ptrCast(b.data))[0..@intCast(b.size)]);
    }
};

test "chế độ RAM: append, readAfter theo seq, trim, rel" {
    const a = std.testing.allocator;
    var q = try Queue.open(a, null);
    defer q.deinit();
    try q.append(10, "m1");
    try q.append(20, "m2");
    try q.append(30, "m3");
    try q.commit();
    const e1 = try q.readAfter(0, 2);
    try std.testing.expectEqual(@as(usize, 2), e1.len);
    try std.testing.expect(std.mem.endsWith(u8, e1[0].id, "-1"));
    try std.testing.expectEqualStrings("m2", e1[1].msg);
    const e2 = try q.readAfter(2, 10);
    try std.testing.expectEqual(@as(usize, 1), e2.len);
    try std.testing.expectEqual(@as(u64, 30), e2[0].lsn);
    try q.trimBefore(2);
    try std.testing.expectEqual(@as(usize, 1), q.backlog());
    try q.setRel(7, "rel7");
    try std.testing.expectEqualStrings("rel7", (try q.loadRel(7)).?);
    try std.testing.expect((try q.loadRel(8)) == null);
}

test "chế độ DuckDB: bền qua mở lại, cùng epoch, seq tiếp tục" {
    const a = std.testing.allocator;
    const path = "/tmp/duck_queue_test.duckdb";
    _ = c.unlink(path);
    _ = c.unlink(path ++ ".wal");
    defer _ = c.unlink(path);
    defer _ = c.unlink(path ++ ".wal");
    var epoch: [32]u8 = undefined;
    {
        var q = try Queue.open(a, path);
        defer q.deinit();
        epoch = q.epochHex();
        try q.append(100, "bin\x00\x01");
        try q.append(200, "x");
        try q.setRel(5, "relraw");
        try q.commit();
        try q.trimBefore(0);
    }
    var q = try Queue.open(a, path);
    defer q.deinit();
    try std.testing.expectEqualSlices(u8, &epoch, &q.epochHex());
    const es = try q.readAfter(0, 10);
    try std.testing.expectEqual(@as(usize, 2), es.len);
    try std.testing.expectEqualStrings("bin\x00\x01", es[0].msg);
    try std.testing.expectEqual(@as(u64, 200), es[1].lsn);
    try std.testing.expectEqualStrings("relraw", (try q.loadRel(5)).?);
    try q.trimBefore(1);
    const rest = try q.readAfter(0, 10);
    try std.testing.expectEqual(@as(usize, 1), rest.len);
    try std.testing.expect(std.mem.endsWith(u8, rest[0].id, "-2"));
    try q.append(300, "y");
    try q.commit();
    const more = try q.readAfter(2, 10);
    try std.testing.expect(std.mem.endsWith(u8, more[0].id, "-3"));
}
