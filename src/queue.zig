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

pub const max_segments: usize = 64;
pub const merge_count: usize = 16;
pub const cache_window: usize = 8192;

const Seg = struct { first: u64, last: u64, name: [:0]u8 };

fn lessSeg(_: void, a: Seg, b: Seg) bool {
    return a.first < b.first;
}

fn sqlQuote(gpa: Allocator, s: []const u8) Allocator.Error![]u8 {
    var n: usize = 2;
    for (s) |ch| n += if (ch == '\'') 2 else 1;
    const out = try gpa.alloc(u8, n);
    out[0] = '\'';
    var k: usize = 1;
    for (s) |ch| {
        if (ch == '\'') {
            out[k] = '\'';
            k += 1;
        }
        out[k] = ch;
        k += 1;
    }
    out[k] = '\'';
    return out;
}

fn ensureDir(p: [:0]const u8) Error!void {
    if (c.opendir(p.ptr)) |d| {
        _ = c.closedir(d);
        return;
    }
    if (c.mkdir(p.ptr, 0o775) != 0) return error.OpenFailed;
}

pub const Queue = struct {
    gpa: Allocator,
    scratch: std.heap.ArenaAllocator,
    epoch: [16]u8 = undefined,
    next_seq: u64 = 1,
    mem: bool,
    items: std.ArrayList(Stored) = .empty,
    pending: std.ArrayList(Stored) = .empty,
    cache: std.ArrayList(Stored) = .empty,
    rels: std.AutoHashMapUnmanaged(u32, []u8) = .empty,
    dir: ?[:0]u8 = null,
    segs: std.ArrayList(Seg) = .empty,
    db: c.duckdb_database = null,
    conn: c.duckdb_connection = null,
    err: [256]u8 = undefined,
    err_len: usize = 0,

    pub fn open(gpa: Allocator, path: ?[:0]const u8) Error!Queue {
        var q = Queue{ .gpa = gpa, .scratch = std.heap.ArenaAllocator.init(gpa), .mem = path == null };
        errdefer q.deinit();
        randomBytes(&q.epoch);
        if (path) |p| {
            try ensureDir(p);
            q.dir = gpa.dupeSentinel(u8, p, 0) catch return error.OutOfMemory;
            if (c.duckdb_open(null, &q.db) != c.DuckDBSuccess) return error.OpenFailed;
            if (c.duckdb_connect(q.db, &q.conn) != c.DuckDBSuccess) return error.OpenFailed;
            try q.exec("CREATE TABLE pend(seq BIGINT, lsn UBIGINT, msg BLOB)");
            try q.exec("CREATE TABLE rels_t(oid UBIGINT, raw BLOB)");
            try q.loadMeta();
            try q.scanSegments();
            try q.loadRels();
            try q.saveMeta();
        }
        return q;
    }

    pub fn deinit(self: *Queue) void {
        for (self.items.items) |s| self.gpa.free(s.msg);
        self.items.deinit(self.gpa);
        for (self.pending.items) |s| self.gpa.free(s.msg);
        self.pending.deinit(self.gpa);
        for (self.cache.items) |s| self.gpa.free(s.msg);
        self.cache.deinit(self.gpa);
        var it = self.rels.valueIterator();
        while (it.next()) |v| self.gpa.free(v.*);
        self.rels.deinit(self.gpa);
        for (self.segs.items) |sg| self.gpa.free(sg.name);
        self.segs.deinit(self.gpa);
        if (self.dir) |d| self.gpa.free(d);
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

    fn fail(self: *Queue, msg: []const u8) Error {
        self.setErr(msg);
        return error.QueryFailed;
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

    fn join(self: *Queue, name: []const u8) Error![:0]u8 {
        return std.fmt.allocPrintSentinel(self.gpa, "{s}/{s}", .{ self.dir.?, name }, 0) catch return error.OutOfMemory;
    }

    fn writeAtomic(self: *Queue, name: []const u8, bytes: []const u8) Error!void {
        const tmp_name = try std.fmt.allocPrint(self.gpa, ".tmp-{s}", .{name});
        defer self.gpa.free(tmp_name);
        const tmp = try self.join(tmp_name);
        defer self.gpa.free(tmp);
        const final = try self.join(name);
        defer self.gpa.free(final);
        const f = c.fopen(tmp.ptr, "wb") orelse return error.OpenFailed;
        const ok = c.fwrite(bytes.ptr, 1, bytes.len, f) == bytes.len and c.fflush(f) == 0 and c.fsync(c.fileno(f)) == 0;
        _ = c.fclose(f);
        if (!ok or c.rename(tmp.ptr, final.ptr) != 0) return error.OpenFailed;
    }

    fn writeParquet(self: *Queue, select_sql: []const u8, name: []const u8) Error!void {
        const tmp_name = try std.fmt.allocPrint(self.gpa, ".tmp-{s}", .{name});
        defer self.gpa.free(tmp_name);
        const tmp = try self.join(tmp_name);
        defer self.gpa.free(tmp);
        const final = try self.join(name);
        defer self.gpa.free(final);
        const q = sqlQuote(self.gpa, tmp) catch return error.OutOfMemory;
        defer self.gpa.free(q);
        const sql = std.fmt.allocPrintSentinel(self.gpa, "COPY ({s}) TO {s} (FORMAT PARQUET, COMPRESSION ZSTD)", .{ select_sql, q }, 0) catch return error.OutOfMemory;
        defer self.gpa.free(sql);
        try self.exec(sql);
        if (c.rename(tmp.ptr, final.ptr) != 0) return error.OpenFailed;
    }

    fn loadMeta(self: *Queue) Error!void {
        const p = try self.join("meta");
        defer self.gpa.free(p);
        const f = c.fopen(p.ptr, "rb") orelse return;
        defer _ = c.fclose(f);
        var buf: [256]u8 = undefined;
        const n = c.fread(&buf, 1, buf.len, f);
        var it = std.mem.tokenizeScalar(u8, buf[0..n], '\n');
        const hx = it.next() orelse return error.OpenFailed;
        if (hx.len != 32) return error.OpenFailed;
        _ = std.fmt.hexToBytes(&self.epoch, hx) catch return error.OpenFailed;
        const ns = it.next() orelse return error.OpenFailed;
        self.next_seq = std.fmt.parseInt(u64, ns, 10) catch return error.OpenFailed;
    }

    fn saveMeta(self: *Queue) Error!void {
        const hx = self.epochHex();
        const body = std.fmt.allocPrint(self.gpa, "{s}\n{d}\n", .{ hx[0..], self.next_seq }) catch return error.OutOfMemory;
        defer self.gpa.free(body);
        try self.writeAtomic("meta", body);
    }

    fn listDir(self: *Queue) Error![][:0]u8 {
        var out: std.ArrayList([:0]u8) = .empty;
        errdefer {
            for (out.items) |n| self.gpa.free(n);
            out.deinit(self.gpa);
        }
        const d = c.opendir(self.dir.?.ptr) orelse return error.OpenFailed;
        defer _ = c.closedir(d);
        while (c.readdir(d)) |ent| {
            const name = std.mem.sliceTo(&ent.*.d_name, 0);
            if (std.mem.eql(u8, name, ".") or std.mem.eql(u8, name, "..")) continue;
            try out.append(self.gpa, self.gpa.dupeSentinel(u8, name, 0) catch return error.OutOfMemory);
        }
        return out.toOwnedSlice(self.gpa) catch return error.OutOfMemory;
    }

    fn scanSegments(self: *Queue) Error!void {
        const names = try self.listDir();
        defer {
            for (names) |n| self.gpa.free(n);
            self.gpa.free(names);
        }
        for (names) |n| {
            if (std.mem.startsWith(u8, n, ".tmp-")) {
                const p = try self.join(n);
                defer self.gpa.free(p);
                _ = c.unlink(p.ptr);
                continue;
            }
            if (!std.mem.startsWith(u8, n, "seg-") or !std.mem.endsWith(u8, n, ".parquet")) continue;
            const body = n[4 .. n.len - 8];
            const dash = std.mem.indexOfScalar(u8, body, '-') orelse return error.OpenFailed;
            const first = std.fmt.parseInt(u64, body[0..dash], 10) catch return error.OpenFailed;
            const last = std.fmt.parseInt(u64, body[dash + 1 ..], 10) catch return error.OpenFailed;
            if (last < first) return error.OpenFailed;
            try self.segs.append(self.gpa, .{ .first = first, .last = last, .name = self.gpa.dupeSentinel(u8, n, 0) catch return error.OutOfMemory });
        }
        std.mem.sort(Seg, self.segs.items, {}, lessSeg);
        var i: usize = 0;
        while (i < self.segs.items.len) {
            const a = self.segs.items[i];
            var contained = false;
            for (self.segs.items, 0..) |b, j| {
                if (j == i) continue;
                if (b.first <= a.first and a.last <= b.last and (b.first != a.first or b.last != a.last)) contained = true;
            }
            if (contained) {
                const p = try self.join(a.name);
                defer self.gpa.free(p);
                _ = c.unlink(p.ptr);
                self.gpa.free(a.name);
                _ = self.segs.orderedRemove(i);
                continue;
            }
            i += 1;
        }
        if (self.segs.items.len > 0) {
            const last = self.segs.items[self.segs.items.len - 1].last;
            if (last + 1 > self.next_seq) self.next_seq = last + 1;
        }
    }

    fn loadRels(self: *Queue) Error!void {
        const p = try self.join("rels.parquet");
        defer self.gpa.free(p);
        if (c.access(p.ptr, c.F_OK) != 0) return;
        const q = sqlQuote(self.gpa, p) catch return error.OutOfMemory;
        defer self.gpa.free(q);
        const sql = std.fmt.allocPrintSentinel(self.gpa, "SELECT oid, raw FROM read_parquet({s})", .{q}, 0) catch return error.OutOfMemory;
        defer self.gpa.free(sql);
        var r: c.duckdb_result = undefined;
        try self.query(sql, &r);
        defer c.duckdb_destroy_result(&r);
        const n: usize = @intCast(c.duckdb_row_count(&r));
        for (0..n) |i| {
            const oid: u32 = @intCast(c.duckdb_value_uint64(&r, 0, i));
            const b = c.duckdb_value_blob(&r, 1, i);
            defer c.duckdb_free(b.data);
            const copy = self.gpa.dupe(u8, @as([*]const u8, @ptrCast(b.data))[0..@intCast(b.size)]) catch return error.OutOfMemory;
            self.rels.put(self.gpa, oid, copy) catch {
                self.gpa.free(copy);
                return error.OutOfMemory;
            };
        }
    }

    pub fn append(self: *Queue, lsn: u64, msg: []const u8) Error!void {
        const copy = self.gpa.dupe(u8, msg) catch return error.OutOfMemory;
        const s = Stored{ .seq = self.next_seq, .lsn = lsn, .msg = copy };
        self.next_seq += 1;
        const list = if (self.mem) &self.items else &self.pending;
        list.append(self.gpa, s) catch {
            self.gpa.free(copy);
            return error.OutOfMemory;
        };
    }

    fn fillPend(self: *Queue) Error!void {
        try self.exec("DELETE FROM pend");
        var app: c.duckdb_appender = null;
        if (c.duckdb_appender_create(self.conn, null, "pend", &app) != c.DuckDBSuccess) return self.fail("appender");
        defer _ = c.duckdb_appender_destroy(&app);
        for (self.pending.items) |s| {
            if (c.duckdb_appender_begin_row(app) != c.DuckDBSuccess or
                c.duckdb_append_int64(app, @intCast(s.seq)) != c.DuckDBSuccess or
                c.duckdb_append_uint64(app, s.lsn) != c.DuckDBSuccess or
                c.duckdb_append_blob(app, s.msg.ptr, s.msg.len) != c.DuckDBSuccess or
                c.duckdb_appender_end_row(app) != c.DuckDBSuccess) return self.fail("append");
        }
        if (c.duckdb_appender_flush(app) != c.DuckDBSuccess) return self.fail("flush");
    }

    pub fn commit(self: *Queue) Error!void {
        if (self.mem or self.pending.items.len == 0) return;
        try self.fillPend();
        const first = self.pending.items[0].seq;
        const last = self.pending.items[self.pending.items.len - 1].seq;
        const name = std.fmt.allocPrint(self.gpa, "seg-{d:0>20}-{d:0>20}.parquet", .{ first, last }) catch return error.OutOfMemory;
        defer self.gpa.free(name);
        try self.writeParquet("SELECT seq, lsn, msg FROM pend ORDER BY seq", name);
        try self.segs.append(self.gpa, .{ .first = first, .last = last, .name = self.gpa.dupeSentinel(u8, name, 0) catch return error.OutOfMemory });
        for (self.pending.items) |s| self.gpa.free(s.msg);
        self.pending.clearRetainingCapacity();
        try self.saveMeta();
        try self.compact();
    }

    fn mergeWindow(self: *Queue) usize {
        var best: usize = 0;
        var best_rows: u64 = std.math.maxInt(u64);
        var start: usize = 0;
        while (start + merge_count <= self.segs.items.len) : (start += 1) {
            var rows: u64 = 0;
            for (self.segs.items[start .. start + merge_count]) |sg| rows += sg.last - sg.first + 1;
            if (rows < best_rows) {
                best_rows = rows;
                best = start;
            }
        }
        return best;
    }

    fn compact(self: *Queue) Error!void {
        if (self.segs.items.len <= max_segments) return;
        const start = self.mergeWindow();
        const n = merge_count;
        var list: std.ArrayList(u8) = .empty;
        defer list.deinit(self.gpa);
        list.append(self.gpa, '[') catch return error.OutOfMemory;
        for (self.segs.items[start .. start + n], 0..) |sg, i| {
            const p = try self.join(sg.name);
            defer self.gpa.free(p);
            const q = sqlQuote(self.gpa, p) catch return error.OutOfMemory;
            defer self.gpa.free(q);
            if (i > 0) list.append(self.gpa, ',') catch return error.OutOfMemory;
            list.appendSlice(self.gpa, q) catch return error.OutOfMemory;
        }
        list.append(self.gpa, ']') catch return error.OutOfMemory;
        const first = self.segs.items[start].first;
        const last = self.segs.items[start + n - 1].last;
        const name = std.fmt.allocPrint(self.gpa, "seg-{d:0>20}-{d:0>20}.parquet", .{ first, last }) catch return error.OutOfMemory;
        defer self.gpa.free(name);
        const sel = std.fmt.allocPrint(self.gpa, "SELECT seq, lsn, msg FROM read_parquet({s}) ORDER BY seq", .{list.items}) catch return error.OutOfMemory;
        defer self.gpa.free(sel);
        try self.writeParquet(sel, name);
        for (self.segs.items[start .. start + n]) |sg| {
            if (std.mem.eql(u8, sg.name, name)) continue;
            const p = try self.join(sg.name);
            defer self.gpa.free(p);
            _ = c.unlink(p.ptr);
            self.gpa.free(sg.name);
        }
        const merged = Seg{ .first = first, .last = last, .name = self.gpa.dupeSentinel(u8, name, 0) catch return error.OutOfMemory };
        self.segs.replaceRange(self.gpa, start, n, &.{merged}) catch return error.OutOfMemory;
    }

    pub fn backlog(self: *const Queue) usize {
        if (self.mem) return self.items.items.len;
        var n: usize = 0;
        for (self.segs.items) |sg| n += @intCast(sg.last - sg.first + 1);
        return n;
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
        if (self.cache.items.len == 0 or self.cache.items[0].seq > after + 1 or self.cacheFirstAfter(after) >= self.cache.items.len) {
            try self.refill(after);
        }
        var k = self.cacheFirstAfter(after);
        while (k < self.cache.items.len and out.items.len < count) : (k += 1) {
            const st = self.cache.items[k];
            const msg = try a.dupe(u8, st.msg);
            try out.append(a, try self.entry(a, .{ .seq = st.seq, .lsn = st.lsn, .msg = msg }));
        }
        return out.toOwnedSlice(a);
    }

    fn cacheFirstAfter(self: *const Queue, after: u64) usize {
        var lo: usize = 0;
        var hi: usize = self.cache.items.len;
        while (lo < hi) {
            const mid = (lo + hi) / 2;
            if (self.cache.items[mid].seq <= after) lo = mid + 1 else hi = mid;
        }
        return lo;
    }

    fn refill(self: *Queue, after: u64) Error!void {
        for (self.cache.items) |st| self.gpa.free(st.msg);
        self.cache.clearRetainingCapacity();
        var room: usize = cache_window;
        for (self.segs.items) |sg| {
            if (sg.last <= after or room == 0) continue;
            const p = try self.join(sg.name);
            defer self.gpa.free(p);
            const q = sqlQuote(self.gpa, p) catch return error.OutOfMemory;
            defer self.gpa.free(q);
            const sql = std.fmt.allocPrintSentinel(self.gpa, "SELECT seq, lsn::UBIGINT, msg FROM read_parquet({s}) WHERE seq > {d} ORDER BY seq LIMIT {d}", .{ q, after, room }, 0) catch return error.OutOfMemory;
            defer self.gpa.free(sql);
            var r: c.duckdb_result = undefined;
            try self.query(sql, &r);
            defer c.duckdb_destroy_result(&r);
            const n: usize = @intCast(c.duckdb_row_count(&r));
            for (0..n) |i| {
                const seq: u64 = @intCast(c.duckdb_value_int64(&r, 0, i));
                const lsn = c.duckdb_value_uint64(&r, 1, i);
                const b = c.duckdb_value_blob(&r, 2, i);
                defer c.duckdb_free(b.data);
                const msg = self.gpa.dupe(u8, @as([*]const u8, @ptrCast(b.data))[0..@intCast(b.size)]) catch return error.OutOfMemory;
                self.cache.append(self.gpa, .{ .seq = seq, .lsn = lsn, .msg = msg }) catch {
                    self.gpa.free(msg);
                    return error.OutOfMemory;
                };
            }
            room -= n;
        }
    }

    fn entry(self: *const Queue, a: Allocator, s: anytype) Allocator.Error!Entry {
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
        var i: usize = 0;
        while (i < self.segs.items.len) {
            const sg = self.segs.items[i];
            if (sg.last > upto) {
                i += 1;
                continue;
            }
            const p = try self.join(sg.name);
            defer self.gpa.free(p);
            _ = c.unlink(p.ptr);
            self.gpa.free(sg.name);
            _ = self.segs.orderedRemove(i);
        }
    }

    pub fn setRel(self: *Queue, oid: u32, raw: []const u8) Error!void {
        const copy = self.gpa.dupe(u8, raw) catch return error.OutOfMemory;
        const gop = self.rels.getOrPut(self.gpa, oid) catch {
            self.gpa.free(copy);
            return error.OutOfMemory;
        };
        if (gop.found_existing) self.gpa.free(gop.value_ptr.*);
        gop.value_ptr.* = copy;
        if (self.mem) return;
        try self.exec("DELETE FROM rels_t");
        var app: c.duckdb_appender = null;
        if (c.duckdb_appender_create(self.conn, null, "rels_t", &app) != c.DuckDBSuccess) return self.fail("appender");
        {
            defer _ = c.duckdb_appender_destroy(&app);
            var it = self.rels.iterator();
            while (it.next()) |kv| {
                if (c.duckdb_appender_begin_row(app) != c.DuckDBSuccess or
                    c.duckdb_append_uint64(app, kv.key_ptr.*) != c.DuckDBSuccess or
                    c.duckdb_append_blob(app, kv.value_ptr.*.ptr, kv.value_ptr.*.len) != c.DuckDBSuccess or
                    c.duckdb_appender_end_row(app) != c.DuckDBSuccess) return self.fail("append rel");
            }
            if (c.duckdb_appender_flush(app) != c.DuckDBSuccess) return self.fail("flush rel");
        }
        try self.writeParquet("SELECT oid, raw FROM rels_t", "rels.parquet");
    }

    pub fn loadRel(self: *Queue, oid: u32) Error!?[]const u8 {
        return if (self.rels.get(oid)) |v| v else null;
    }
};

pub fn removeTree(gpa: Allocator, dir: [:0]const u8) void {
    const d = c.opendir(dir.ptr) orelse return;
    while (c.readdir(d)) |ent| {
        const name = std.mem.sliceTo(&ent.*.d_name, 0);
        if (std.mem.eql(u8, name, ".") or std.mem.eql(u8, name, "..")) continue;
        const p = std.fmt.allocPrintSentinel(gpa, "{s}/{s}", .{ dir, name }, 0) catch continue;
        defer gpa.free(p);
        _ = c.unlink(p.ptr);
    }
    _ = c.closedir(d);
    _ = c.rmdir(dir.ptr);
}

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

test "chế độ parquet: bền qua mở lại, seq không lặp sau khi trim hết" {
    const a = std.testing.allocator;
    const dir: [:0]const u8 = "/tmp/duck_queue_pq_test";
    removeTree(a, dir);
    defer removeTree(a, dir);
    var epoch: [32]u8 = undefined;
    {
        var q = try Queue.open(a, dir);
        defer q.deinit();
        epoch = q.epochHex();
        try q.append(100, "bin\x00\x01");
        try q.append(200, "x");
        try q.setRel(5, "relraw");
        try q.commit();
        try q.append(300, "y");
        try q.commit();
    }
    {
        var q = try Queue.open(a, dir);
        defer q.deinit();
        try std.testing.expectEqualSlices(u8, &epoch, &q.epochHex());
        const es = try q.readAfter(0, 10);
        try std.testing.expectEqual(@as(usize, 3), es.len);
        try std.testing.expectEqualStrings("bin\x00\x01", es[0].msg);
        try std.testing.expectEqual(@as(u64, 300), es[2].lsn);
        try std.testing.expectEqualStrings("relraw", (try q.loadRel(5)).?);
        const mid = try q.readAfter(1, 1);
        try std.testing.expect(std.mem.endsWith(u8, mid[0].id, "-2"));
        try q.trimBefore(3);
        try std.testing.expectEqual(@as(usize, 0), q.segs.items.len);
        try q.append(400, "z");
        try q.commit();
    }
    var q = try Queue.open(a, dir);
    defer q.deinit();
    const rest = try q.readAfter(0, 10);
    try std.testing.expectEqual(@as(usize, 1), rest.len);
    try std.testing.expect(std.mem.endsWith(u8, rest[0].id, "-4"));
}

test "parquet: gộp segment khi vượt giới hạn, không mất hay lặp dòng" {
    const a = std.testing.allocator;
    const dir: [:0]const u8 = "/tmp/duck_queue_pq_merge";
    removeTree(a, dir);
    defer removeTree(a, dir);
    var q = try Queue.open(a, dir);
    defer q.deinit();
    var i: u64 = 0;
    while (i < max_segments + 4) : (i += 1) {
        try q.append(i + 1, "v");
        try q.commit();
    }
    try std.testing.expect(q.segs.items.len <= max_segments);
    const all = try q.readAfter(0, 1000);
    try std.testing.expectEqual(@as(usize, max_segments + 4), all.len);
    try std.testing.expect(std.mem.endsWith(u8, all[all.len - 1].id, "-68"));
    try std.testing.expectEqual(@as(usize, max_segments + 4), q.backlog());
}

test "parquet: file tạm bỏ dở được dọn khi mở" {
    const a = std.testing.allocator;
    const dir: [:0]const u8 = "/tmp/duck_queue_pq_clean";
    removeTree(a, dir);
    defer removeTree(a, dir);
    {
        var q = try Queue.open(a, dir);
        defer q.deinit();
        try q.append(1, "a");
        try q.append(2, "b");
        try q.commit();
    }
    const tmp = try std.fmt.allocPrintSentinel(a, "{s}/.tmp-leftover", .{dir}, 0);
    defer a.free(tmp);
    const f = c.fopen(tmp.ptr, "wb").?;
    _ = c.fclose(f);
    var q = try Queue.open(a, dir);
    defer q.deinit();
    try std.testing.expect(c.access(tmp.ptr, c.F_OK) != 0);
    try std.testing.expectEqual(@as(usize, 2), (try q.readAfter(0, 10)).len);
}
