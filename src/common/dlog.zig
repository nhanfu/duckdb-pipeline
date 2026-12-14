//! The duck log: an append-only, encrypted record log of every request that changes DuckDB
//! through the SQL endpoint. A primary writes it; replicas copy its bytes verbatim and replay it.
//!
//! A position (lsn) is a byte offset in one continuous stream. The stream is cut into segment
//! files named after the position of their first record; a record never spans two segments.
//!
//! Record: a 32-byte header, then the payload encrypted with AES-256-GCM, then the 16-byte tag.
//! The header is authenticated as associated data; the nonce is the header's gen and lsn, and a
//! primary takes a new gen every time it starts, so a nonce is never reused even when a crash
//! leaves a torn tail that is overwritten.
const std = @import("std");
const c = @import("c");
const os = @import("os.zig");

const Aes = std.crypto.aead.aes_gcm.Aes256Gcm;
const gpa = std.heap.c_allocator;

pub const hdr_len: usize = 32;
pub const tag_len: usize = Aes.tag_length;
pub const max_payload: u32 = 512 * 1024 * 1024;
const magic = "DKL1";

pub const Kind = enum(u8) {
    /// A request frame of a session. `req` is the request kind (Q, P, D, F, K).
    frame = 'F',
    /// The transaction made of the frames since the last boundary committed.
    commit = 'C',
    /// The transaction ended without changing anything; replicas drop its frames.
    abort = 'A',
    /// The commit of the transaction failed part way, or a crash left it undecided. Replicas
    /// cannot know what the primary kept and must copy a new snapshot.
    in_doubt = 'D',
    /// A session closed; replicas close their replay session.
    close = 'X',
    /// A replica was promoted: payload is the new epoch (u64 LE) and the fork position (u64 LE).
    epoch = 'E',
    /// The primary (re)started; replicas close every replay session.
    restart = 'R',
    _,
};

pub const flag_intent: u8 = 1;
pub const flag_error: u8 = 2;
/// The request moved a sequence (a frame), or the transaction it ends had moved one (an
/// abort). DuckDB keeps such a counter in memory until a commit that changed data writes it to
/// its WAL, so a crash before the next commit loses it on the primary but not on a replica.
pub const flag_seq: u8 = 4;

/// Whether records since the last commit moved a sequence: true from a record with flag_seq
/// until a commit, an in-doubt, a restart or an epoch record.
fn seqAfter(open: bool, h: Header) bool {
    return switch (h.kind) {
        .commit, .in_doubt, .restart, .epoch => false,
        else => open or (h.flags & flag_seq != 0),
    };
}

fn endsSeqRun(k: Kind) bool {
    return k == .commit or k == .in_doubt or k == .restart or k == .epoch;
}

pub const Header = struct {
    kind: Kind,
    flags: u8,
    req: u8,
    len: u32,
    gen: u32,
    session: u64,
    lsn: u64,

    pub fn size(self: Header) u64 {
        return hdr_len + @as(u64, self.len) + tag_len;
    }

    pub fn encode(self: Header, out: *[hdr_len]u8) void {
        @memcpy(out[0..4], magic);
        out[4] = @intFromEnum(self.kind);
        out[5] = self.flags;
        out[6] = self.req;
        out[7] = 0;
        std.mem.writeInt(u32, out[8..12], self.len, .little);
        std.mem.writeInt(u32, out[12..16], self.gen, .little);
        std.mem.writeInt(u64, out[16..24], self.session, .little);
        std.mem.writeInt(u64, out[24..32], self.lsn, .little);
    }

    pub fn decode(b: []const u8) ?Header {
        if (b.len < hdr_len or !std.mem.eql(u8, b[0..4], magic) or b[7] != 0) return null;
        const h: Header = .{
            .kind = @enumFromInt(b[4]),
            .flags = b[5],
            .req = b[6],
            .len = std.mem.readInt(u32, b[8..12], .little),
            .gen = std.mem.readInt(u32, b[12..16], .little),
            .session = std.mem.readInt(u64, b[16..24], .little),
            .lsn = std.mem.readInt(u64, b[24..32], .little),
        };
        if (h.len > max_payload) return null;
        return h;
    }

    fn nonce(self: Header) [Aes.nonce_length]u8 {
        var n: [Aes.nonce_length]u8 = undefined;
        std.mem.writeInt(u32, n[0..4], self.gen, .little);
        std.mem.writeInt(u64, n[4..12], self.lsn, .little);
        return n;
    }
};

pub const Key = [Aes.key_length]u8;

/// Derives the log key from the database key (64 hex characters).
pub fn deriveKey(db_key_hex: []const u8) ?Key {
    if (db_key_hex.len != 64) return null;
    var raw: [32]u8 = undefined;
    _ = std.fmt.hexToBytes(&raw, db_key_hex) catch return null;
    defer std.crypto.secureZero(u8, &raw);
    const Hkdf = std.crypto.kdf.hkdf.HkdfSha256;
    const prk = Hkdf.extract("duck-log", &raw);
    var k: Key = undefined;
    Hkdf.expand(&k, "duck log v1", prk);
    return k;
}

/// Encodes one record into `out` (appended).
pub fn encodeRecord(out: *std.ArrayList(u8), a: std.mem.Allocator, key: Key, h: Header, payload: []const u8) !void {
    var hb: [hdr_len]u8 = undefined;
    h.encode(&hb);
    const start = out.items.len;
    try out.resize(a, start + hdr_len + payload.len + tag_len);
    @memcpy(out.items[start .. start + hdr_len], &hb);
    const ct = out.items[start + hdr_len .. start + hdr_len + payload.len];
    const tag = out.items[start + hdr_len + payload.len ..][0..tag_len];
    Aes.encrypt(ct, tag, payload, &hb, h.nonce(), key);
}

pub const Record = struct { h: Header, payload: []u8 };

/// Decrypts the record at the start of `bytes` into `plain` (resized). Returns null when the
/// bytes do not hold a whole valid record at position `lsn`.
pub fn decodeRecord(bytes: []const u8, lsn: u64, key: Key, plain: *std.ArrayList(u8), a: std.mem.Allocator) ?Record {
    const h = Header.decode(bytes) orelse return null;
    if (h.lsn != lsn) return null;
    const total = h.size();
    if (bytes.len < total) return null;
    plain.resize(a, h.len) catch return null;
    const ct = bytes[hdr_len .. hdr_len + h.len];
    const tag = bytes[hdr_len + h.len ..][0..tag_len].*;
    Aes.decrypt(plain.items, ct, tag, bytes[0..hdr_len], h.nonce(), key) catch return null;
    return .{ .h = h, .payload = plain.items };
}

// ---------------------------------------------------------------- segments on disk

fn segName(buf: []u8, dir: []const u8, start: u64) [:0]const u8 {
    return std.fmt.bufPrintSentinel(buf, "{s}/{x:0>16}.seg", .{ dir, start }, 0) catch unreachable;
}

fn listSegments(dir: [:0]const u8, out: *std.ArrayList(u64)) !void {
    out.clearRetainingCapacity();
    const d = c.opendir(dir.ptr) orelse return error.LogDir;
    defer _ = c.closedir(d);
    while (c.readdir(d)) |ent| {
        const name = std.mem.sliceTo(@as([*:0]const u8, @ptrCast(&ent.*.d_name)), 0);
        if (name.len != 20 or !std.mem.endsWith(u8, name, ".seg")) continue;
        const v = std.fmt.parseInt(u64, name[0..16], 16) catch continue;
        try out.append(gpa, v);
    }
    std.mem.sort(u64, out.items, {}, std.sort.asc(u64));
}

fn fsyncDir(dir: [:0]const u8) void {
    const fd = c.open(dir.ptr, c.O_RDONLY);
    if (fd < 0) return;
    _ = c.fsync(fd);
    _ = c.close(fd);
}

fn preadAll(fd: c_int, buf: []u8, off: u64) bool {
    var done: usize = 0;
    while (done < buf.len) {
        const n = c.pread(fd, buf[done..].ptr, buf.len - done, @intCast(off + done));
        if (n < 0 and std.c._errno().* == @backingInt(std.c.E.INTR)) continue;
        if (n <= 0) return false;
        done += @intCast(n);
    }
    return true;
}

fn pwriteAll(fd: c_int, buf: []const u8, off: u64) bool {
    var done: usize = 0;
    while (done < buf.len) {
        const n = c.pwrite(fd, buf[done..].ptr, buf.len - done, @intCast(off + done));
        if (n < 0 and std.c._errno().* == @backingInt(std.c.E.INTR)) continue;
        if (n <= 0) return false;
        done += @intCast(n);
    }
    return true;
}

fn fileSize(fd: c_int) u64 {
    var st: c.struct_stat = undefined;
    if (c.fstat(fd, &st) != 0) return 0;
    return @intCast(st.st_size);
}

pub fn makeDirs(path: []const u8) bool {
    var buf: [1024]u8 = undefined;
    if (path.len >= buf.len) return false;
    var i: usize = 1;
    while (i <= path.len) : (i += 1) {
        if (i == path.len or path[i] == '/') {
            @memcpy(buf[0..i], path[0..i]);
            buf[i] = 0;
            const z: [*:0]const u8 = @ptrCast(&buf);
            if (c.mkdir(z, 0o700) != 0 and std.c._errno().* != @backingInt(std.c.E.EXIST)) return false;
        }
    }
    return true;
}

/// What the end of the log looked like when it was opened.
pub const Tail = struct {
    /// Kind and flags of the last valid record, or null when the log is empty.
    last_kind: ?Kind = null,
    last_flags: u8 = 0,
    last_gen: u32 = 0,
    /// Bytes cut from a torn tail.
    truncated: u64 = 0,
    /// A sequence moved after the last commit (see flag_seq).
    seq_open: bool = false,
    /// The scanned segment held a record that ends a run of moved sequences, so seq_open does
    /// not depend on earlier segments.
    seq_known: bool = false,
};

/// One log directory: append, fsync, read whole records. Safe to share between threads.
pub const Log = struct {
    dir: [:0]u8,
    key: Key,
    seg_size: u64,
    keep_bytes: u64,
    mu: c.pthread_mutex_t = undefined,
    cv: c.pthread_cond_t = undefined,
    segs: std.ArrayList(u64) = .empty,
    fd: c_int = -1,
    seg_start: u64 = 0,
    /// Position after the last record written.
    end: u64 = 0,
    /// Position up to which the log is fsynced; readers see only this much.
    flushed: u64 = 0,
    gen: u32 = 0,
    tail: Tail = .{},
    scratch: std.ArrayList(u8) = .empty,

    /// Opens (or creates, with its first segment at `start_if_empty`) the log in `dir`,
    /// cuts a torn tail and reports what the last record was.
    pub fn open(dir: []const u8, key: Key, seg_size: u64, keep_bytes: u64, start_if_empty: u64) !*Log {
        if (!makeDirs(dir)) return error.LogDir;
        const self = try gpa.create(Log);
        self.* = .{ .dir = try gpa.dupeSentinel(u8, dir, 0), .key = key, .seg_size = seg_size, .keep_bytes = keep_bytes };
        _ = c.pthread_mutex_init(&self.mu, null);
        _ = c.pthread_cond_init(&self.cv, null);
        try listSegments(self.dir, &self.segs);
        while (self.segs.items.len > 0) {
            const last = self.segs.items[self.segs.items.len - 1];
            if (try self.scanSegment(last)) break;
            // An empty segment (crash right after it was created): drop it and look at the one before.
            var nb: [1100]u8 = undefined;
            _ = c.unlink(segName(&nb, self.dir, last).ptr);
            _ = self.segs.pop();
        }
        if (self.segs.items.len == 0) {
            try self.newSegment(start_if_empty);
            self.end = start_if_empty;
        }
        // A transaction that moved a sequence can start in an earlier segment.
        var i = self.segs.items.len;
        while (!self.tail.seq_open and !self.tail.seq_known and i > 1) {
            i -= 1;
            const r = try self.seqScan(self.segs.items[i - 1]);
            self.tail.seq_open = r.open;
            self.tail.seq_known = r.known;
        }
        self.flushed = self.end;
        return self;
    }

    /// Reads one whole segment for seq_open/seq_known (as at its end).
    fn seqScan(self: *Log, start: u64) !struct { open: bool, known: bool } {
        var nb: [1100]u8 = undefined;
        const fd = c.open(segName(&nb, self.dir, start).ptr, c.O_RDONLY);
        if (fd < 0) return error.LogOpen;
        defer _ = c.close(fd);
        const size = fileSize(fd);
        const buf = try gpa.alloc(u8, @intCast(size));
        defer gpa.free(buf);
        if (size > 0 and !preadAll(fd, buf, 0)) return error.LogRead;
        var off: usize = 0;
        var moved = false;
        var known = false;
        while (off < buf.len) {
            const rec = decodeRecord(buf[off..], start + off, self.key, &self.scratch, gpa) orelse break;
            moved = seqAfter(moved, rec.h);
            if (endsSeqRun(rec.h.kind)) known = true;
            off += @intCast(rec.h.size());
        }
        return .{ .open = moved, .known = known };
    }

    /// Scans one segment, cuts a torn tail, opens it for appending. False when it holds no record.
    fn scanSegment(self: *Log, start: u64) !bool {
        var nb: [1100]u8 = undefined;
        const name = segName(&nb, self.dir, start);
        const fd = c.open(name.ptr, c.O_RDWR);
        if (fd < 0) return error.LogOpen;
        const size = fileSize(fd);
        const buf = try gpa.alloc(u8, @intCast(size));
        defer gpa.free(buf);
        if (size > 0 and !preadAll(fd, buf, 0)) {
            _ = c.close(fd);
            return error.LogRead;
        }
        var off: usize = 0;
        var tail: Tail = .{};
        while (off < buf.len) {
            const rec = decodeRecord(buf[off..], start + off, self.key, &self.scratch, gpa) orelse break;
            tail.last_kind = rec.h.kind;
            tail.last_flags = rec.h.flags;
            tail.last_gen = rec.h.gen;
            tail.seq_open = seqAfter(tail.seq_open, rec.h);
            if (endsSeqRun(rec.h.kind)) tail.seq_known = true;
            off += @intCast(rec.h.size());
        }
        if (off == 0) {
            _ = c.close(fd);
            return false;
        }
        if (off < buf.len) {
            tail.truncated = buf.len - off;
            if (c.ftruncate(fd, @intCast(off)) != 0) {
                _ = c.close(fd);
                return error.LogTruncate;
            }
            _ = c.fsync(fd);
        }
        self.fd = fd;
        self.seg_start = start;
        self.end = start + off;
        self.tail = tail;
        return true;
    }

    fn newSegment(self: *Log, start: u64) !void {
        var nb: [1100]u8 = undefined;
        const name = segName(&nb, self.dir, start);
        const fd = c.open(name.ptr, c.O_RDWR | c.O_CREAT | c.O_TRUNC, @as(c_uint, 0o600));
        if (fd < 0) return error.LogCreate;
        if (self.fd >= 0) {
            _ = c.fsync(self.fd);
            _ = c.close(self.fd);
        }
        self.fd = fd;
        self.seg_start = start;
        try self.segs.append(gpa, start);
        fsyncDir(self.dir);
    }

    pub fn lock(self: *Log) void {
        _ = c.pthread_mutex_lock(&self.mu);
    }

    pub fn unlock(self: *Log) void {
        _ = c.pthread_mutex_unlock(&self.mu);
    }

    /// Writes already encoded records (whole records only) at the end. Caller holds the lock.
    pub fn writeRawLocked(self: *Log, bytes: []const u8) !void {
        var off: usize = 0;
        while (off < bytes.len) {
            const h = Header.decode(bytes[off..]) orelse return error.LogBadRecord;
            if (h.lsn != self.end) return error.LogGap;
            const n: usize = @intCast(h.size());
            if (off + n > bytes.len) return error.LogBadRecord;
            const used = self.end - self.seg_start;
            if (used > 0 and used + n > self.seg_size) try self.newSegment(self.end);
            if (!pwriteAll(self.fd, bytes[off .. off + n], self.end - self.seg_start)) return error.LogWrite;
            self.end += n;
            off += n;
        }
    }

    /// Encodes and writes one record. Caller holds the lock. Returns the position after it.
    pub fn appendLocked(self: *Log, kind: Kind, flags: u8, req: u8, session: u64, payload: []const u8) !u64 {
        self.scratch.clearRetainingCapacity();
        try encodeRecord(&self.scratch, gpa, self.key, .{
            .kind = kind,
            .flags = flags,
            .req = req,
            .len = @intCast(payload.len),
            .gen = self.gen,
            .session = session,
            .lsn = self.end,
        }, payload);
        try self.writeRawLocked(self.scratch.items);
        return self.end;
    }

    pub fn append(self: *Log, kind: Kind, flags: u8, req: u8, session: u64, payload: []const u8) !u64 {
        self.lock();
        defer self.unlock();
        return self.appendLocked(kind, flags, req, session, payload);
    }

    /// fsyncs everything written so far and wakes readers.
    pub fn sync(self: *Log) !void {
        self.lock();
        const target = self.end;
        const fd = self.fd;
        if (self.flushed >= target) {
            self.unlock();
            return;
        }
        if (c.fdatasync(fd) != 0) {
            self.unlock();
            return error.LogSync;
        }
        self.flushed = target;
        _ = c.pthread_cond_broadcast(&self.cv);
        self.unlock();
    }

    pub fn flushedPos(self: *Log) u64 {
        self.lock();
        defer self.unlock();
        return self.flushed;
    }

    pub fn firstPos(self: *Log) u64 {
        self.lock();
        defer self.unlock();
        return if (self.segs.items.len > 0) self.segs.items[0] else self.end;
    }

    /// Waits until the flushed position is past `pos` or `timeout_ms` passes. Returns the flushed position.
    pub fn waitFlushed(self: *Log, pos: u64, timeout_ms: u32) u64 {
        self.lock();
        defer self.unlock();
        const deadline = os.monotonicMs() + timeout_ms;
        while (self.flushed <= pos) {
            const now = os.monotonicMs();
            if (now >= deadline) break;
            timedWait(&self.cv, &self.mu, @intCast(deadline - now));
        }
        return self.flushed;
    }

    /// Appends whole flushed records starting at `from` to `out`, at most about `max` bytes
    /// (always at least one record when there is one). Returns error.Gone when `from` is before
    /// the first kept segment.
    pub fn read(self: *Log, from: u64, max: usize, out: *std.ArrayList(u8), a: std.mem.Allocator) !void {
        self.lock();
        const flushed = self.flushed;
        const first = if (self.segs.items.len > 0) self.segs.items[0] else self.end;
        var seg: u64 = first;
        var next: u64 = std.math.maxInt(u64);
        for (self.segs.items, 0..) |s, i| {
            if (s <= from) {
                seg = s;
                next = if (i + 1 < self.segs.items.len) self.segs.items[i + 1] else std.math.maxInt(u64);
            }
        }
        self.unlock();
        if (from < first) return error.Gone;
        if (from >= flushed) return;
        const limit = @min(flushed, next);
        var nb: [1100]u8 = undefined;
        const fd = c.open(segName(&nb, self.dir, seg).ptr, c.O_RDONLY);
        if (fd < 0) return error.Gone;
        defer _ = c.close(fd);
        var pos = from;
        var hb: [hdr_len]u8 = undefined;
        const base = out.items.len;
        while (pos < limit and out.items.len - base < max) {
            if (!preadAll(fd, &hb, pos - seg)) return error.LogRead;
            const h = Header.decode(&hb) orelse return error.LogBadRecord;
            if (h.lsn != pos) return error.LogBadRecord;
            const n: usize = @intCast(h.size());
            if (out.items.len > base and out.items.len - base + n > max) break;
            const at = out.items.len;
            try out.resize(a, at + n);
            if (!preadAll(fd, out.items[at..], pos - seg)) return error.LogRead;
            pos += n;
        }
    }

    /// Drops whole old segments while the log is bigger than keep_bytes; never the segment
    /// being written. `keep_from`, when not null, is a position that must stay readable.
    pub fn trim(self: *Log, keep_from: ?u64) void {
        self.lock();
        defer self.unlock();
        while (self.segs.items.len > 1) {
            const total = self.end - self.segs.items[0];
            const second = self.segs.items[1];
            // Drop the oldest segment only while the log is over its size and nobody still
            // needs to read from inside that segment.
            if (total <= self.keep_bytes) break;
            if (keep_from) |k| if (second > k) break;
            var nb: [1100]u8 = undefined;
            _ = c.unlink(segName(&nb, self.dir, self.segs.items[0]).ptr);
            _ = self.segs.orderedRemove(0);
        }
    }

    /// Cuts the log back to `pos` (a record boundary at or after the start of the last segment
    /// or earlier). Used by a replica that drops a received tail it will fetch again.
    pub fn truncateTo(self: *Log, pos: u64) !void {
        self.lock();
        defer self.unlock();
        while (self.segs.items.len > 1 and self.segs.items[self.segs.items.len - 1] > pos) {
            var nb: [1100]u8 = undefined;
            const last = self.segs.pop().?;
            _ = c.unlink(segName(&nb, self.dir, last).ptr);
        }
        const start = self.segs.items[self.segs.items.len - 1];
        if (start != self.seg_start) {
            var nb: [1100]u8 = undefined;
            const fd = c.open(segName(&nb, self.dir, start).ptr, c.O_RDWR);
            if (fd < 0) return error.LogOpen;
            if (self.fd >= 0) _ = c.close(self.fd);
            self.fd = fd;
            self.seg_start = start;
        }
        if (pos < start) return error.LogGap;
        if (c.ftruncate(self.fd, @intCast(pos - start)) != 0) return error.LogTruncate;
        _ = c.fsync(self.fd);
        fsyncDir(self.dir);
        self.end = pos;
        if (self.flushed > pos) self.flushed = pos;
    }

    /// Removes every segment and starts empty at `start` (a replica that copies a new snapshot).
    pub fn reset(self: *Log, start: u64) !void {
        self.lock();
        defer self.unlock();
        for (self.segs.items) |s| {
            var nb: [1100]u8 = undefined;
            _ = c.unlink(segName(&nb, self.dir, s).ptr);
        }
        self.segs.clearRetainingCapacity();
        if (self.fd >= 0) _ = c.close(self.fd);
        self.fd = -1;
        try self.newSegment(start);
        self.end = start;
        self.flushed = start;
    }

    pub fn sizeBytes(self: *Log) u64 {
        self.lock();
        defer self.unlock();
        return if (self.segs.items.len > 0) self.end - self.segs.items[0] else 0;
    }
};

pub fn timedWait(cv: *c.pthread_cond_t, mu: *c.pthread_mutex_t, ms: u32) void {
    var ts: c.struct_timespec = undefined;
    _ = c.clock_gettime(c.CLOCK_REALTIME, &ts);
    const add_ns: i64 = @as(i64, ms % 1000) * 1_000_000;
    ts.tv_sec += @intCast(ms / 1000);
    ts.tv_nsec += @intCast(add_ns);
    if (ts.tv_nsec >= 1_000_000_000) {
        ts.tv_sec += 1;
        ts.tv_nsec -= 1_000_000_000;
    }
    _ = c.pthread_cond_timedwait(cv, mu, &ts);
}

// ---------------------------------------------------------------- small state files

/// Writes `data` to `path` atomically (temp file, fsync, rename, fsync dir).
pub fn writeFileAtomic(path: []const u8, data: []const u8) bool {
    var tb: [1100]u8 = undefined;
    var pb: [1100]u8 = undefined;
    const tmp = std.fmt.bufPrintSentinel(&tb, "{s}.tmp", .{path}, 0) catch return false;
    const dst = std.fmt.bufPrintSentinel(&pb, "{s}", .{path}, 0) catch return false;
    const fd = c.open(tmp.ptr, c.O_WRONLY | c.O_CREAT | c.O_TRUNC, @as(c_uint, 0o600));
    if (fd < 0) return false;
    const ok = pwriteAll(fd, data, 0) and c.fsync(fd) == 0;
    _ = c.close(fd);
    if (!ok or c.rename(tmp.ptr, dst.ptr) != 0) return false;
    const dir = std.fs.path.dirname(path) orelse ".";
    var db: [1100]u8 = undefined;
    fsyncDir(std.fmt.bufPrintSentinel(&db, "{s}", .{dir}, 0) catch return true);
    return true;
}

/// Reads a small file; null when it does not exist.
pub fn readFileSmall(path: []const u8, a: std.mem.Allocator) ?[]u8 {
    var pb: [1100]u8 = undefined;
    const z = std.fmt.bufPrintSentinel(&pb, "{s}", .{path}, 0) catch return null;
    const fd = c.open(z.ptr, c.O_RDONLY);
    if (fd < 0) return null;
    defer _ = c.close(fd);
    const size = fileSize(fd);
    if (size > 16 * 1024 * 1024) return null;
    const buf = a.alloc(u8, @intCast(size)) catch return null;
    if (size > 0 and !preadAll(fd, buf, 0)) return null;
    return buf;
}

/// Epoch history: one line "epoch fork_lsn" per promotion, oldest first. Epoch 0 has no line.
pub const History = struct {
    items: std.ArrayList([2]u64) = .empty,

    pub fn load(path: []const u8) History {
        var h: History = .{};
        const data = readFileSmall(path, gpa) orelse return h;
        defer gpa.free(data);
        var it = std.mem.tokenizeScalar(u8, data, '\n');
        while (it.next()) |ln| {
            var f = std.mem.tokenizeScalar(u8, ln, ' ');
            const e = std.fmt.parseInt(u64, f.next() orelse continue, 10) catch continue;
            const l = std.fmt.parseInt(u64, f.next() orelse continue, 10) catch continue;
            h.items.append(gpa, .{ e, l }) catch {};
        }
        return h;
    }

    pub fn parse(src: []const u8) History {
        var h: History = .{};
        var it = std.mem.tokenizeScalar(u8, src, '\n');
        while (it.next()) |ln| {
            var f = std.mem.tokenizeScalar(u8, ln, ' ');
            const e = std.fmt.parseInt(u64, f.next() orelse continue, 10) catch continue;
            const l = std.fmt.parseInt(u64, f.next() orelse continue, 10) catch continue;
            h.items.append(gpa, .{ e, l }) catch {};
        }
        return h;
    }

    pub fn current(self: History) u64 {
        return if (self.items.items.len == 0) 0 else self.items.items[self.items.items.len - 1][0];
    }

    /// The position where the epoch after `epoch` forked, or null when `epoch` is the newest.
    pub fn forkAfter(self: History, epoch: u64) ?u64 {
        for (self.items.items) |it| if (it[0] > epoch) return it[1];
        return null;
    }

    pub fn text(self: History, a: std.mem.Allocator) ![]u8 {
        var out: std.ArrayList(u8) = .empty;
        for (self.items.items) |it| try out.print(a, "{d} {d}\n", .{ it[0], it[1] });
        return out.items;
    }

    pub fn save(self: History, path: []const u8) bool {
        const t = self.text(gpa) catch return false;
        defer gpa.free(t);
        return writeFileAtomic(path, t);
    }
};

test "record round trip and tamper detection" {
    const key = deriveKey("00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff").?;
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(std.testing.allocator);
    try encodeRecord(&buf, std.testing.allocator, key, .{ .kind = .frame, .flags = flag_intent, .req = 'Q', .len = 5, .gen = 3, .session = 9, .lsn = 100 }, "hello");
    var plain: std.ArrayList(u8) = .empty;
    defer plain.deinit(std.testing.allocator);
    const r = decodeRecord(buf.items, 100, key, &plain, std.testing.allocator).?;
    try std.testing.expectEqualStrings("hello", r.payload);
    try std.testing.expect(decodeRecord(buf.items, 101, key, &plain, std.testing.allocator) == null);
    buf.items[hdr_len] ^= 1;
    try std.testing.expect(decodeRecord(buf.items, 100, key, &plain, std.testing.allocator) == null);
}
