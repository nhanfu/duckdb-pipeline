const std = @import("std");
const c = @import("c");
const parquet = @import("parquet.zig");
const sync = @import("sync.zig");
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
pub const commit_bytes: usize = 8 << 20;

const Seg = struct { first: u64, last: u64, name: [:0]u8 };

const Rows = struct {
    seq: []const i64,
    lsn: []const i64,
    msg: []const []const u8,
};

fn lessSeg(_: void, a: Seg, b: Seg) bool {
    return a.first < b.first;
}

fn ensureDir(p: [:0]const u8) Error!void {
    if (c.opendir(p.ptr)) |d| {
        _ = c.closedir(d);
        return;
    }
    if (c.mkdir(p.ptr, 0o775) != 0) return error.OpenFailed;
}

fn segName(gpa: Allocator, first: u64, last: u64) Error![]u8 {
    return std.fmt.allocPrint(gpa, "seg-{d:0>20}-{d:0>20}.parquet", .{ first, last }) catch return error.OutOfMemory;
}

pub const Queue = struct {
    gpa: Allocator,
    epoch: [16]u8 = undefined,
    dir: [:0]u8,
    mu: sync.Mutex,
    next_seq: u64 = 1,
    pending: std.ArrayList(Stored) = .empty,
    pending_bytes: usize = 0,
    segs: std.ArrayList(Seg) = .empty,
    rels: std.AutoHashMapUnmanaged(u32, []u8) = .empty,
    retired: std.ArrayList([]u8) = .empty,
    err: [256]u8 = undefined,
    err_len: usize = 0,

    pub fn open(gpa: Allocator, path: [:0]const u8) Error!Queue {
        var q = Queue{
            .gpa = gpa,
            .dir = gpa.dupeSentinel(u8, path, 0) catch return error.OutOfMemory,
            .mu = sync.Mutex.init(),
        };
        errdefer q.deinit();
        randomBytes(&q.epoch);
        try ensureDir(q.dir);
        try q.loadMeta();
        try q.scanSegments();
        try q.loadRels();
        try q.saveMeta();
        return q;
    }

    pub fn deinit(self: *Queue) void {
        for (self.pending.items) |s| self.gpa.free(s.msg);
        self.pending.deinit(self.gpa);
        var it = self.rels.valueIterator();
        while (it.next()) |v| self.gpa.free(v.*);
        self.rels.deinit(self.gpa);
        for (self.retired.items) |v| self.gpa.free(v);
        self.retired.deinit(self.gpa);
        for (self.segs.items) |sg| self.gpa.free(sg.name);
        self.segs.deinit(self.gpa);
        self.gpa.free(self.dir);
        self.mu.deinit();
    }

    pub fn epochHex(self: *const Queue) [32]u8 {
        return std.fmt.bytesToHex(self.epoch, .lower);
    }

    pub fn errorMessage(self: *const Queue) []const u8 {
        return self.err[0..self.err_len];
    }

    fn fail(self: *Queue, msg: []const u8) Error {
        self.mu.lock();
        defer self.mu.unlock();
        const n = @min(msg.len, self.err.len);
        @memcpy(self.err[0..n], msg[0..n]);
        self.err_len = n;
        return error.QueryFailed;
    }

    fn join(self: *Queue, name: []const u8) Error![:0]u8 {
        return std.fmt.allocPrintSentinel(self.gpa, "{s}/{s}", .{ self.dir, name }, 0) catch return error.OutOfMemory;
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

    fn readFile(self: *Queue, path: [:0]const u8) Error![]u8 {
        const f = c.fopen(path.ptr, "rb") orelse return self.fail("không mở được file hàng đợi");
        defer _ = c.fclose(f);
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(self.gpa);
        var buf: [64 * 1024]u8 = undefined;
        while (true) {
            const n = c.fread(&buf, 1, buf.len, f);
            out.appendSlice(self.gpa, buf[0..n]) catch return error.OutOfMemory;
            if (n < buf.len) break;
        }
        return out.toOwnedSlice(self.gpa) catch return error.OutOfMemory;
    }

    fn decodeFile(self: *Queue, a: Allocator, path: [:0]const u8) Error!parquet.Decoded {
        const bytes = try self.readFile(path);
        defer self.gpa.free(bytes);
        const d = parquet.decode(a, bytes) catch |e| switch (e) {
            error.OutOfMemory => return error.OutOfMemory,
            error.BadParquet => return self.fail("file parquet hỏng"),
        };
        for (d.names) |*n| n.* = a.dupe(u8, n.*) catch return error.OutOfMemory;
        for (d.values) |*v| switch (v.*) {
            .i64s => {},
            .blobs => |bs| {
                const copy = a.alloc([]const u8, bs.len) catch return error.OutOfMemory;
                for (bs, copy) |src, *dst| dst.* = a.dupe(u8, src) catch return error.OutOfMemory;
                v.* = .{ .blobs = copy };
            },
        };
        return d;
    }

    fn loadRows(self: *Queue, a: Allocator, name: []const u8) Error!Rows {
        const p = try self.join(name);
        defer self.gpa.free(p);
        const d = try self.decodeFile(a, p);
        if (d.names.len != 3 or !std.mem.eql(u8, d.names[0], "seq") or !std.mem.eql(u8, d.names[1], "lsn") or !std.mem.eql(u8, d.names[2], "msg")) {
            return self.fail("segment sai schema");
        }
        const seq = d.values[0];
        const lsn = d.values[1];
        const msg = d.values[2];
        if (std.meta.activeTag(seq) != .i64s or std.meta.activeTag(lsn) != .i64s or std.meta.activeTag(msg) != .blobs) return self.fail("segment sai kiểu cột");
        if (seq.i64s.len != lsn.i64s.len or seq.i64s.len != msg.blobs.len) return self.fail("segment lệch số dòng");
        return .{ .seq = seq.i64s, .lsn = lsn.i64s, .msg = msg.blobs };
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
        const d = c.opendir(self.dir.ptr) orelse return error.OpenFailed;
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
        var arena = std.heap.ArenaAllocator.init(self.gpa);
        defer arena.deinit();
        const d = try self.decodeFile(arena.allocator(), p);
        if (d.names.len != 2 or !std.mem.eql(u8, d.names[0], "oid") or !std.mem.eql(u8, d.names[1], "raw")) return self.fail("rels sai schema");
        if (std.meta.activeTag(d.values[0]) != .i64s or std.meta.activeTag(d.values[1]) != .blobs) return self.fail("rels sai kiểu cột");
        for (d.values[0].i64s, d.values[1].blobs) |oid, raw| {
            const copy = self.gpa.dupe(u8, raw) catch return error.OutOfMemory;
            self.rels.put(self.gpa, @intCast(oid), copy) catch {
                self.gpa.free(copy);
                return error.OutOfMemory;
            };
        }
    }

    fn segCount(self: *Queue) usize {
        self.mu.lock();
        defer self.mu.unlock();
        return self.segs.items.len;
    }

    pub fn append(self: *Queue, lsn: u64, msg: []const u8) Error!void {
        const copy = self.gpa.dupe(u8, msg) catch return error.OutOfMemory;
        const s = Stored{ .seq = self.next_seq, .lsn = lsn, .msg = copy };
        self.pending.append(self.gpa, s) catch {
            self.gpa.free(copy);
            return error.OutOfMemory;
        };
        self.next_seq += 1;
        self.pending_bytes += msg.len + 24;
    }

    pub fn unflushed(self: *const Queue) usize {
        return self.pending.items.len;
    }

    pub fn commitIfFull(self: *Queue) Error!void {
        if (self.pending_bytes >= commit_bytes) try self.commit();
    }

    pub fn commit(self: *Queue) Error!void {
        const n = self.pending.items.len;
        if (n == 0) return;
        const seqs = self.gpa.alloc(i64, n) catch return error.OutOfMemory;
        defer self.gpa.free(seqs);
        const lsns = self.gpa.alloc(i64, n) catch return error.OutOfMemory;
        defer self.gpa.free(lsns);
        const msgs = self.gpa.alloc([]const u8, n) catch return error.OutOfMemory;
        defer self.gpa.free(msgs);
        for (self.pending.items, 0..) |s, i| {
            seqs[i] = @intCast(s.seq);
            lsns[i] = @bitCast(s.lsn);
            msgs[i] = s.msg;
        }
        const first = self.pending.items[0].seq;
        const last = self.pending.items[n - 1].seq;
        const bytes = parquet.encode(self.gpa, &.{
            .{ .name = "seq", .values = .{ .i64s = seqs } },
            .{ .name = "lsn", .values = .{ .i64s = lsns } },
            .{ .name = "msg", .values = .{ .blobs = msgs } },
        }) catch return self.fail("không ghi được segment");
        defer self.gpa.free(bytes);
        const name = try segName(self.gpa, first, last);
        defer self.gpa.free(name);
        try self.writeAtomic(name, bytes);
        const sg = Seg{ .first = first, .last = last, .name = self.gpa.dupeSentinel(u8, name, 0) catch return error.OutOfMemory };
        {
            self.mu.lock();
            defer self.mu.unlock();
            self.segs.append(self.gpa, sg) catch {
                self.gpa.free(sg.name);
                return error.OutOfMemory;
            };
        }
        for (self.pending.items) |s| self.gpa.free(s.msg);
        self.pending.clearRetainingCapacity();
        self.pending_bytes = 0;
        try self.saveMeta();
        while (self.segCount() > max_segments) try self.mergeOldest();
    }

    fn mergeOldest(self: *Queue) Error!void {
        const n = merge_count;
        var arena = std.heap.ArenaAllocator.init(self.gpa);
        defer arena.deinit();
        const a = arena.allocator();
        var seqs: std.ArrayList(i64) = .empty;
        var lsns: std.ArrayList(i64) = .empty;
        var msgs: std.ArrayList([]const u8) = .empty;
        const olds = self.gpa.alloc(Seg, n) catch return error.OutOfMemory;
        defer self.gpa.free(olds);
        {
            self.mu.lock();
            defer self.mu.unlock();
            @memcpy(olds, self.segs.items[0..n]);
        }
        for (olds) |sg| {
            const rows = try self.loadRows(a, sg.name);
            seqs.appendSlice(a, rows.seq) catch return error.OutOfMemory;
            lsns.appendSlice(a, rows.lsn) catch return error.OutOfMemory;
            msgs.appendSlice(a, rows.msg) catch return error.OutOfMemory;
        }
        const bytes = parquet.encode(self.gpa, &.{
            .{ .name = "seq", .values = .{ .i64s = seqs.items } },
            .{ .name = "lsn", .values = .{ .i64s = lsns.items } },
            .{ .name = "msg", .values = .{ .blobs = msgs.items } },
        }) catch return self.fail("không ghi được segment gộp");
        defer self.gpa.free(bytes);
        const first = olds[0].first;
        const last = olds[n - 1].last;
        const name = try segName(self.gpa, first, last);
        defer self.gpa.free(name);
        try self.writeAtomic(name, bytes);
        const merged = Seg{ .first = first, .last = last, .name = self.gpa.dupeSentinel(u8, name, 0) catch return error.OutOfMemory };
        {
            self.mu.lock();
            defer self.mu.unlock();
            self.segs.replaceRange(self.gpa, 0, n, &.{merged}) catch {
                self.gpa.free(merged.name);
                return error.OutOfMemory;
            };
        }
        for (olds) |sg| {
            if (std.mem.eql(u8, sg.name, name)) continue;
            const p = try self.join(sg.name);
            defer self.gpa.free(p);
            _ = c.unlink(p.ptr);
            self.gpa.free(sg.name);
        }
    }

    pub fn backlog(self: *Queue) usize {
        var n: usize = self.pending.items.len;
        self.mu.lock();
        defer self.mu.unlock();
        for (self.segs.items) |sg| n += @intCast(sg.last - sg.first + 1);
        return n;
    }

    pub fn trimBefore(self: *Queue, upto: u64) Error!void {
        var gone: std.ArrayList(Seg) = .empty;
        defer gone.deinit(self.gpa);
        {
            self.mu.lock();
            defer self.mu.unlock();
            var i: usize = 0;
            while (i < self.segs.items.len) {
                if (self.segs.items[i].last > upto) {
                    i += 1;
                    continue;
                }
                gone.append(self.gpa, self.segs.orderedRemove(i)) catch return error.OutOfMemory;
            }
        }
        for (gone.items) |sg| {
            const p = try self.join(sg.name);
            defer self.gpa.free(p);
            _ = c.unlink(p.ptr);
            self.gpa.free(sg.name);
        }
    }

    pub fn setRel(self: *Queue, oid: u32, raw: []const u8) Error!void {
        var oids: std.ArrayList(i64) = .empty;
        defer oids.deinit(self.gpa);
        var raws: std.ArrayList([]const u8) = .empty;
        defer raws.deinit(self.gpa);
        {
            self.mu.lock();
            defer self.mu.unlock();
            if (self.rels.get(oid)) |old| {
                if (std.mem.eql(u8, old, raw)) return;
            }
            const copy = self.gpa.dupe(u8, raw) catch return error.OutOfMemory;
            const gop = self.rels.getOrPut(self.gpa, oid) catch {
                self.gpa.free(copy);
                return error.OutOfMemory;
            };
            if (gop.found_existing) {
                self.retired.append(self.gpa, gop.value_ptr.*) catch {
                    self.gpa.free(copy);
                    return error.OutOfMemory;
                };
            }
            gop.value_ptr.* = copy;
            var it = self.rels.iterator();
            while (it.next()) |kv| {
                oids.append(self.gpa, kv.key_ptr.*) catch return error.OutOfMemory;
                raws.append(self.gpa, kv.value_ptr.*) catch return error.OutOfMemory;
            }
        }
        const bytes = parquet.encode(self.gpa, &.{
            .{ .name = "oid", .values = .{ .i64s = oids.items } },
            .{ .name = "raw", .values = .{ .blobs = raws.items } },
        }) catch return self.fail("không ghi được rels");
        defer self.gpa.free(bytes);
        try self.writeAtomic("rels.parquet", bytes);
    }

    pub fn loadRel(self: *Queue, oid: u32) Error!?[]const u8 {
        self.mu.lock();
        defer self.mu.unlock();
        return if (self.rels.get(oid)) |v| v else null;
    }

    pub fn reader(self: *Queue) Reader {
        return Reader.init(self);
    }
};

const SegRef = struct { first: u64, last: u64, name: [:0]u8 };

pub const Reader = struct {
    q: *Queue,
    gpa: Allocator,
    snap: std.ArrayList(SegRef) = .empty,
    cache: std.ArrayList(Stored) = .empty,
    scratch: std.heap.ArenaAllocator,
    seg_arena: std.heap.ArenaAllocator,
    cur_name: ?[:0]u8 = null,
    cur_rows: Rows = .{ .seq = &.{}, .lsn = &.{}, .msg = &.{} },

    pub fn init(q: *Queue) Reader {
        return .{
            .q = q,
            .gpa = q.gpa,
            .scratch = std.heap.ArenaAllocator.init(q.gpa),
            .seg_arena = std.heap.ArenaAllocator.init(q.gpa),
        };
    }

    pub fn deinit(self: *Reader) void {
        self.clearSnap();
        self.snap.deinit(self.gpa);
        self.clearCache();
        self.cache.deinit(self.gpa);
        if (self.cur_name) |n| self.gpa.free(n);
        self.seg_arena.deinit();
        self.scratch.deinit();
    }

    /// Các dòng của một segment, giải mã một lần cho mỗi segment (giữ segment hiện tại trong `seg_arena`).
    fn rowsOf(self: *Reader, name: [:0]const u8) Error!Rows {
        if (self.cur_name) |cur| {
            if (std.mem.eql(u8, cur, name)) return self.cur_rows;
        }
        _ = self.seg_arena.reset(.retain_capacity);
        const rows = try self.q.loadRows(self.seg_arena.allocator(), name);
        const copy = self.gpa.dupeSentinel(u8, name, 0) catch return error.OutOfMemory;
        if (self.cur_name) |old| self.gpa.free(old);
        self.cur_name = copy;
        self.cur_rows = rows;
        return rows;
    }

    fn clearSnap(self: *Reader) void {
        for (self.snap.items) |s| self.gpa.free(s.name);
        self.snap.clearRetainingCapacity();
    }

    fn clearCache(self: *Reader) void {
        for (self.cache.items) |st| self.gpa.free(st.msg);
        self.cache.clearRetainingCapacity();
    }

    fn snapshot(self: *Reader) Error!void {
        self.clearSnap();
        self.q.mu.lock();
        defer self.q.mu.unlock();
        for (self.q.segs.items) |sg| {
            const name = self.gpa.dupeSentinel(u8, sg.name, 0) catch return error.OutOfMemory;
            self.snap.append(self.gpa, .{ .first = sg.first, .last = sg.last, .name = name }) catch {
                self.gpa.free(name);
                return error.OutOfMemory;
            };
        }
    }

    fn cacheFirstAfter(self: *const Reader, after: u64) usize {
        var lo: usize = 0;
        var hi: usize = self.cache.items.len;
        while (lo < hi) {
            const mid = (lo + hi) / 2;
            if (self.cache.items[mid].seq <= after) lo = mid + 1 else hi = mid;
        }
        return lo;
    }

    pub fn readAfter(self: *Reader, after: u64, count: usize) Error![]Entry {
        _ = self.scratch.reset(.retain_capacity);
        const a = self.scratch.allocator();
        var out: std.ArrayList(Entry) = .empty;
        if (self.cache.items.len == 0 or self.cache.items[0].seq > after + 1 or self.cacheFirstAfter(after) >= self.cache.items.len) {
            try self.refill(after);
        }
        const ep = self.q.epochHex();
        var k = self.cacheFirstAfter(after);
        while (k < self.cache.items.len and out.items.len < count) : (k += 1) {
            const st = self.cache.items[k];
            const msg = try a.dupe(u8, st.msg);
            const id = try std.fmt.allocPrint(a, "{s}-{d}", .{ ep[0..], st.seq });
            try out.append(a, .{ .id = id, .lsn = st.lsn, .msg = msg });
        }
        return out.toOwnedSlice(a);
    }

    fn refill(self: *Reader, after: u64) Error!void {
        var attempt: u8 = 0;
        while (true) : (attempt += 1) {
            self.clearCache();
            try self.snapshot();
            self.fillFrom(after) catch |e| {
                if (e == error.QueryFailed and attempt < 3 and self.anyMissing()) continue;
                return e;
            };
            return;
        }
    }

    fn anyMissing(self: *const Reader) bool {
        for (self.snap.items) |s| {
            if (c.access(s.name.ptr, c.F_OK) != 0) return true;
        }
        return false;
    }

    fn fillFrom(self: *Reader, after: u64) Error!void {
        var room: usize = cache_window;
        for (self.snap.items) |sg| {
            if (sg.last <= after or room == 0) continue;
            const rows = try self.rowsOf(sg.name);
            var k: usize = 0;
            var lo: usize = 0;
            var hi: usize = rows.seq.len;
            while (lo < hi) {
                const mid = (lo + hi) / 2;
                if (@as(u64, @intCast(rows.seq[mid])) <= after) lo = mid + 1 else hi = mid;
            }
            k = lo;
            while (k < rows.seq.len and room > 0) : (k += 1) {
                const copy = self.gpa.dupe(u8, rows.msg[k]) catch return error.OutOfMemory;
                self.cache.append(self.gpa, .{ .seq = @intCast(rows.seq[k]), .lsn = @bitCast(rows.lsn[k]), .msg = copy }) catch {
                    self.gpa.free(copy);
                    return error.OutOfMemory;
                };
                room -= 1;
            }
        }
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

test "append, đọc theo seq, trim, rel trên đĩa" {
    const a = std.testing.allocator;
    const dir: [:0]const u8 = "/tmp/duck_queue_basic";
    removeTree(a, dir);
    defer removeTree(a, dir);
    var q = try Queue.open(a, dir);
    defer q.deinit();
    var r = q.reader();
    defer r.deinit();
    try q.append(10, "m1");
    try q.append(20, "m2");
    try q.append(30, "m3");
    try q.commit();
    const e1 = try r.readAfter(0, 2);
    try std.testing.expectEqual(@as(usize, 2), e1.len);
    try std.testing.expect(std.mem.endsWith(u8, e1[0].id, "-1"));
    try std.testing.expectEqualStrings("m2", e1[1].msg);
    const e2 = try r.readAfter(2, 10);
    try std.testing.expectEqual(@as(usize, 1), e2.len);
    try std.testing.expectEqual(@as(u64, 30), e2[0].lsn);
    try q.trimBefore(2);
    try std.testing.expectEqual(@as(usize, 3), q.backlog());
    try q.setRel(7, "rel7");
    try std.testing.expectEqualStrings("rel7", (try q.loadRel(7)).?);
    try std.testing.expect((try q.loadRel(8)) == null);
}

test "bền qua mở lại, seq không lặp sau khi trim hết" {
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
        var r = q.reader();
        defer r.deinit();
        try std.testing.expectEqualSlices(u8, &epoch, &q.epochHex());
        const es = try r.readAfter(0, 10);
        try std.testing.expectEqual(@as(usize, 3), es.len);
        try std.testing.expectEqualStrings("bin\x00\x01", es[0].msg);
        try std.testing.expectEqual(@as(u64, 300), es[2].lsn);
        try std.testing.expectEqualStrings("relraw", (try q.loadRel(5)).?);
        const mid = try r.readAfter(1, 1);
        try std.testing.expect(std.mem.endsWith(u8, mid[0].id, "-2"));
        try q.trimBefore(3);
        try std.testing.expectEqual(@as(usize, 0), q.segs.items.len);
        try q.append(400, "z");
        try q.commit();
    }
    var q = try Queue.open(a, dir);
    defer q.deinit();
    var r = q.reader();
    defer r.deinit();
    const rest = try r.readAfter(0, 10);
    try std.testing.expectEqual(@as(usize, 1), rest.len);
    try std.testing.expect(std.mem.endsWith(u8, rest[0].id, "-4"));
}

test "commitIfFull chỉ ghi khi đủ ngưỡng byte" {
    const a = std.testing.allocator;
    const dir: [:0]const u8 = "/tmp/duck_queue_threshold";
    removeTree(a, dir);
    defer removeTree(a, dir);
    var q = try Queue.open(a, dir);
    defer q.deinit();
    try q.append(1, "nhỏ");
    try q.commitIfFull();
    try std.testing.expectEqual(@as(usize, 0), q.segs.items.len);
    try std.testing.expectEqual(@as(usize, 1), q.unflushed());
    const big = try a.alloc(u8, commit_bytes);
    defer a.free(big);
    @memset(big, 'x');
    try q.append(2, big);
    try q.commitIfFull();
    try std.testing.expectEqual(@as(usize, 1), q.segs.items.len);
    try std.testing.expectEqual(@as(usize, 0), q.unflushed());
}

test "gộp segment khi vượt giới hạn, không mất hay lặp dòng" {
    const a = std.testing.allocator;
    const dir: [:0]const u8 = "/tmp/duck_queue_pq_merge";
    removeTree(a, dir);
    defer removeTree(a, dir);
    var q = try Queue.open(a, dir);
    defer q.deinit();
    var r = q.reader();
    defer r.deinit();
    var i: u64 = 0;
    while (i < max_segments + 4) : (i += 1) {
        try q.append(i + 1, "v");
        try q.commit();
    }
    try std.testing.expect(q.segs.items.len <= max_segments);
    const all = try r.readAfter(0, 1000);
    try std.testing.expectEqual(@as(usize, max_segments + 4), all.len);
    try std.testing.expect(std.mem.endsWith(u8, all[all.len - 1].id, "-68"));
    try std.testing.expectEqual(@as(usize, max_segments + 4), q.backlog());
}

test "file tạm bỏ dở được dọn khi mở" {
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
    var r = q.reader();
    defer r.deinit();
    try std.testing.expect(c.access(tmp.ptr, c.F_OK) != 0);
    try std.testing.expectEqual(@as(usize, 2), (try r.readAfter(0, 10)).len);
}

test "segment hỏng báo lỗi, không trả dữ liệu rác" {
    const a = std.testing.allocator;
    const dir: [:0]const u8 = "/tmp/duck_queue_corrupt";
    removeTree(a, dir);
    defer removeTree(a, dir);
    {
        var q = try Queue.open(a, dir);
        defer q.deinit();
        try q.append(1, "a");
        try q.commit();
    }
    const seg = try std.fmt.allocPrintSentinel(a, "{s}/seg-{d:0>20}-{d:0>20}.parquet", .{ dir, 1, 1 }, 0);
    defer a.free(seg);
    const f = c.fopen(seg.ptr, "wb").?;
    _ = c.fwrite("không phải parquet", 1, 18, f);
    _ = c.fclose(f);
    var q = try Queue.open(a, dir);
    defer q.deinit();
    var r = q.reader();
    defer r.deinit();
    try std.testing.expectError(error.QueryFailed, r.readAfter(0, 10));
}

test "đọc đồng thời với ghi và gộp: không mất, không lặp, không đọc file đã xóa" {
    const a = std.testing.allocator;
    const dir: [:0]const u8 = "/tmp/duck_queue_threads";
    removeTree(a, dir);
    defer removeTree(a, dir);
    var q = try Queue.open(a, dir);
    defer q.deinit();
    const total: u64 = max_segments + 20;
    const Reader_ = struct {
        fn run(qp: *Queue, out: *u64, bad: *bool) void {
            var r = qp.reader();
            defer r.deinit();
            var after: u64 = 0;
            while (after < total) {
                const es = r.readAfter(after, 64) catch {
                    bad.* = true;
                    return;
                };
                for (es) |e| {
                    const dash = std.mem.lastIndexOfScalar(u8, e.id, '-').?;
                    const seq = std.fmt.parseInt(u64, e.id[dash + 1 ..], 10) catch {
                        bad.* = true;
                        return;
                    };
                    if (seq != after + 1) bad.* = true;
                    after = seq;
                }
                if (es.len == 0) _ = c.usleep(100);
            }
            out.* = after;
        }
    };
    var got: u64 = 0;
    var bad = false;
    const th = try std.Thread.spawn(.{}, Reader_.run, .{ &q, &got, &bad });
    var i: u64 = 0;
    while (i < total) : (i += 1) {
        try q.append(i + 1, "v");
        try q.commit();
    }
    th.join();
    try std.testing.expect(!bad);
    try std.testing.expectEqual(total, got);
}
