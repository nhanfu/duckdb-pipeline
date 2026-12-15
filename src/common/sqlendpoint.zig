const std = @import("std");
const builtin = @import("builtin");
const c = @import("c");
const partmanager = @import("partmanager.zig");
const sqllex = @import("sqllex.zig");
const os = @import("os.zig");
const handlers = @import("../handlers/handlers.zig");
const parquet_sink = @import("../sink/parquet_sink.zig");
const row_feed = @import("../sink/row_feed.zig");
const dlog = @import("dlog.zig");
const replog = @import("replog.zig");
const wlog = @import("wlog.zig");
const replsrc = @import("replsrc.zig");
const replica = @import("replica.zig");

const gpa = std.heap.c_allocator;

const max_frame: u32 = 256 * 1024 * 1024;

var g_db: c.duckdb_database = null;
var g_lfd: c_int = -1;
var g_path: ?[:0]u8 = null;
/// Set on a replica: the endpoint answers reads and refuses writes.
pub var g_readonly = false;
/// duck_compat with its log on (compat/zig/worker.zig): Postgres backends write in DuckDB
/// transactions of their own, side by side, and send at commit the statements that make the
/// same change on a replica ('y' frames, then 'Y'). The endpoint logs those and the commit
/// together under the write lock, so the log holds commits in the order DuckDB made them.
/// Other sessions only read.
pub var g_row_log = false;

const Session = struct {
    conn: c.duckdb_connection,
    in_txn: bool = false,
    pending_ddl: handlers.Pending = .empty,
    parts: handlers.PartTxns = .{},
    copy: ?*handlers.CopyIn = null,
    /// Duck log: the session's id in the log (0 until it logs something), whether it holds the
    /// write lock for a logged transaction, whether that transaction was opened by the endpoint
    /// around one statement or one COPY, and the file its responses are captured in.
    id: u64 = 0,
    wtxn: bool = false,
    auto: bool = false,
    cap_fd: c_int = -1,
    /// Sequence counters when the logged transaction began and after its last request (see
    /// seqState), and whether one of its requests changed data or the catalog.
    seq_begin: ?[]u8 = null,
    seq_last: ?[]u8 = null,
    wrote: bool = false,
    /// duck_compat: the session is a Postgres backend's ('b'), and the replica forms of its
    /// open transaction sent so far (g_row_log).
    backend: bool = false,
    forms: std.ArrayList(u8) = .empty,

    fn dropCopy(self: *Session) void {
        if (self.copy) |cp| handlers.copyAbort(cp);
        self.copy = null;
    }
};

pub const Config = struct {
    path: []const u8,
    db: c.duckdb_database,
    dir: []const u8,
};

fn prepareCopy(cfg: Config) void {
    const removed = parquet_sink.removeLeftovers(cfg.dir);
    if (removed > 0) std.debug.print("duck: removed {d} leftover COPY files from {s}\n", .{ removed, cfg.dir });
    var conn: c.duckdb_connection = null;
    if (!partmanager.connectFile(cfg.db, &conn)) fatal("cannot open a DuckDB connection for the COPY stream");
    defer c.duckdb_disconnect(&conn);
    if (!row_feed.register(conn)) std.debug.print("duck: cannot register the COPY stream table function; COPY into DuckDB tables will fail\n", .{});
}

var g_pipe_name: ?[:0]u8 = null;
var g_pending: c.HANDLE = null;
var g_stopping = false;

fn startPipe(cfg: Config) bool {
    const name = os.pipeName(gpa, cfg.path) catch return refuse("out of memory");
    const h = os.pipeCreate(name, true);
    if (h == c.INVALID_HANDLE_VALUE) {
        gpa.free(name);
        return refuse("cannot create the named pipe; another process may own that name");
    }
    g_pipe_name = name;
    g_pending = h;
    g_stopping = false;
    var tid: c.pthread_t = undefined;
    if (c.pthread_create(&tid, null, pipeAcceptLoop, null) != 0) {
        stopPipe();
        return refuse("cannot create the listener thread");
    }
    _ = c.pthread_detach(tid);
    return true;
}

fn stopPipe() void {
    g_stopping = true;
    if (g_pending != null) {
        os.closeHandle(g_pending);
        g_pending = null;
    }
    if (g_pipe_name) |n| gpa.free(n);
    g_pipe_name = null;
}

fn pipeAcceptLoop(arg: ?*anyopaque) callconv(.c) ?*anyopaque {
    _ = arg;
    while (!g_stopping) {
        const cur = g_pending;
        if (cur == null) break;
        const connected = os.pipeConnect(cur);
        if (g_stopping) break;
        var next: c.HANDLE = c.INVALID_HANDLE_VALUE;
        while (next == c.INVALID_HANDLE_VALUE and !g_stopping) {
            next = os.pipeCreate(g_pipe_name.?, false);
            if (next == c.INVALID_HANDLE_VALUE) pause(100);
        }
        if (g_stopping) {
            os.closeHandle(next);
            break;
        }
        g_pending = next;
        if (!connected) {
            os.closeHandle(cur);
            continue;
        }
        if (!os.pipeClientIsOwner(cur)) {
            std.debug.print("duck: SQL endpoint refused a connection from another Windows user\n", .{});
            _ = c.DisconnectNamedPipe(cur);
            os.closeHandle(cur);
            continue;
        }
        const fd = os.handleToFd(cur);
        if (fd < 0) {
            os.closeHandle(cur);
            continue;
        }
        var tid: c.pthread_t = undefined;
        if (c.pthread_create(&tid, null, clientMain, @ptrFromInt(@as(usize, @intCast(fd)))) != 0) {
            std.debug.print("duck: SQL endpoint cannot start a session thread\n", .{});
            _ = sendFrame(fd, 'E', "the SQL endpoint cannot start a session thread");
            os.closeFd(fd);
            continue;
        }
        _ = c.pthread_detach(tid);
    }
    return null;
}

pub fn start(cfg: Config) bool {
    g_db = cfg.db;
    prepareCopy(cfg);
    if (os.windows) return startPipe(cfg);
    const lfd = c.socket(c.AF_UNIX, c.SOCK_STREAM, 0);
    if (lfd < 0) return refuse("cannot create socket");
    var addr = std.mem.zeroes(std.c.sockaddr.un);
    addr.family = std.c.AF.UNIX;
    if (builtin.os.tag.isDarwin()) addr.len = @sizeOf(std.c.sockaddr.un);
    if (cfg.path.len >= addr.path.len) {
        _ = c.close(lfd);
        return refuse("socket path is too long");
    }
    @memcpy(addr.path[0..cfg.path.len], cfg.path);
    const path = std.fmt.allocPrintSentinel(gpa, "{s}", .{cfg.path}, 0) catch {
        _ = c.close(lfd);
        return refuse("out of memory");
    };
    var st: c.struct_stat = undefined;
    if (c.lstat(path.ptr, &st) == 0) {
        if ((st.st_mode & c.S_IFMT) != c.S_IFSOCK) {
            _ = c.close(lfd);
            gpa.free(path);
            return refuse("a file that is not a socket is at the socket path");
        }
        _ = c.unlink(path.ptr);
    }
    if (std.c.bind(lfd, @ptrCast(&addr), @sizeOf(std.c.sockaddr.un)) != 0) {
        _ = c.close(lfd);
        gpa.free(path);
        return refuse("cannot bind the socket");
    }
    g_lfd = lfd;
    g_path = path;
    if (c.chmod(path.ptr, 0o600) != 0) {
        stop();
        return refuse("cannot restrict the socket");
    }
    if (c.listen(lfd, c.SOMAXCONN) != 0) {
        stop();
        return refuse("cannot listen");
    }
    var all: c.sigset_t = undefined;
    var old: c.sigset_t = undefined;
    _ = c.sigfillset(&all);
    _ = c.pthread_sigmask(c.SIG_BLOCK, &all, &old);
    defer _ = c.pthread_sigmask(c.SIG_SETMASK, &old, null);
    var tid: c.pthread_t = undefined;
    if (c.pthread_create(&tid, null, acceptLoop, @ptrFromInt(@as(usize, @intCast(lfd)))) != 0) {
        stop();
        return refuse("cannot create the listener thread");
    }
    _ = c.pthread_detach(tid);
    return true;
}

pub fn stop() void {
    if (os.windows) return stopPipe();
    if (g_lfd >= 0) _ = c.close(g_lfd);
    g_lfd = -1;
    if (g_path) |p| {
        _ = c.unlink(p.ptr);
        gpa.free(p);
    }
    g_path = null;
}

fn refuse(msg: []const u8) bool {
    std.debug.print("duck: SQL endpoint not started: {s}; replication continues without it\n", .{msg});
    return false;
}

fn interrupted() bool {
    return std.c._errno().* == @backingInt(std.c.E.INTR);
}

fn pause(ms: c_long) void {
    os.sleepMs(@intCast(ms));
}

fn fatal(msg: []const u8) noreturn {
    std.debug.print("error: {s}\n", .{msg});
    std.process.exit(1);
}

fn acceptLoop(arg: ?*anyopaque) callconv(.c) ?*anyopaque {
    const lfd: c_int = @intCast(@intFromPtr(arg));
    while (true) {
        const cfd = std.c.accept(lfd, null, null);
        if (cfd >= 0) os.suppressSigpipe(cfd);
        if (cfd < 0) {
            if (!interrupted()) {
                std.debug.print("duck: SQL endpoint accept failed (errno {d}), retrying\n", .{std.c._errno().*});
                pause(100);
            }
            continue;
        }
        const uid = peerUid(cfd);
        if (uid == null or uid.? != c.geteuid()) {
            std.debug.print("duck: SQL endpoint refused a connection from uid {?d}\n", .{uid});
            _ = c.close(cfd);
            continue;
        }
        var tid: c.pthread_t = undefined;
        if (c.pthread_create(&tid, null, clientMain, @ptrFromInt(@as(usize, @intCast(cfd)))) != 0) {
            std.debug.print("duck: SQL endpoint cannot start a session thread\n", .{});
            _ = sendFrame(cfd, 'E', "the SQL endpoint cannot start a session thread");
            _ = c.close(cfd);
            continue;
        }
        _ = c.pthread_detach(tid);
    }
    return null;
}

fn readAll(fd: c_int, buf: []u8) bool {
    var off: usize = 0;
    while (off < buf.len) {
        const n = os.connRead(fd, buf[off..]);
        if (n < 0 and interrupted()) continue;
        if (n <= 0) return false;
        off += @intCast(n);
    }
    return true;
}

pub fn writeAll(fd: c_int, buf: []const u8) bool {
    var off: usize = 0;
    while (off < buf.len) {
        const n = os.connWrite(fd, buf[off..]);
        if (n < 0 and interrupted()) continue;
        if (n <= 0) return false;
        off += @intCast(n);
    }
    return true;
}

pub fn sendFrame(fd: c_int, kind: u8, payload: []const u8) bool {
    var hdr: [5]u8 = undefined;
    hdr[0] = kind;
    std.mem.writeInt(u32, hdr[1..5], @intCast(payload.len), .big);
    return writeAll(fd, &hdr) and writeAll(fd, payload);
}

pub const Request = struct {
    out: Out,
    conn: c.duckdb_connection,
    sql: []const u8,
    desc: ?[]const u8 = null,
    a: std.mem.Allocator,
    in_txn: bool,
    ctx: *partmanager.Ctx,
    parts: *handlers.PartTxns,
};

pub const Out = struct {
    fd: c_int,
    buf: ?*std.ArrayList(u8) = null,
    a: std.mem.Allocator,

    pub fn frame(self: Out, kind: u8, payload: []const u8) bool {
        const b = self.buf orelse return sendFrame(self.fd, kind, payload);
        var hdr: [5]u8 = undefined;
        hdr[0] = kind;
        std.mem.writeInt(u32, hdr[1..5], @intCast(payload.len), .big);
        b.appendSlice(self.a, &hdr) catch return false;
        b.appendSlice(self.a, payload) catch return false;
        return true;
    }

    pub fn direct(self: Out) ?Out {
        if (self.buf) |b| {
            if (!writeAll(self.fd, b.items)) return null;
            b.clearRetainingCapacity();
        }
        return .{ .fd = self.fd, .a = self.a };
    }
};

fn recvFrame(fd: c_int, a: std.mem.Allocator) !struct { kind: u8, payload: []u8 } {
    var hdr: [5]u8 = undefined;
    if (!readAll(fd, &hdr)) return error.Closed;
    const len = std.mem.readInt(u32, hdr[1..5], .big);
    if (len > max_frame) return error.TooLarge;
    const payload = try a.alloc(u8, len);
    if (!readAll(fd, payload)) return error.Closed;
    return .{ .kind = hdr[0], .payload = payload };
}

fn clientMain(arg: ?*anyopaque) callconv(.c) ?*anyopaque {
    const fd: c_int = @intCast(@intFromPtr(arg));
    defer os.closeFd(fd);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    var sess: Session = .{ .conn = undefined };
    if (!partmanager.connectFile(g_db, &sess.conn)) {
        _ = sendFrame(fd, 'E', "cannot open a DuckDB connection");
        return null;
    }
    defer {
        sess.dropCopy();
        handlers.finishPartTxns(&sess.parts, false);
        if (sess.in_txn) {
            var r: c.duckdb_result = undefined;
            _ = c.duckdb_query(sess.conn, "ROLLBACK", &r);
            c.duckdb_destroy_result(&r);
            sess.in_txn = false;
        }
        endLoggedSession(&sess);
        sess.forms.deinit(gpa);
        c.duckdb_disconnect(&sess.conn);
        handlers.dropPending(&sess.pending_ddl);
        sess.pending_ddl.deinit(gpa);
    }
    if (!sendFrame(fd, 'O', "")) return null;
    serve(fd, &arena, &sess) catch {};
    return null;
}

fn peerUid(fd: c_int) ?c.uid_t {
    if (comptime builtin.os.tag.isDarwin()) {
        var uid: c.uid_t = undefined;
        var gid: c.gid_t = undefined;
        if (c.getpeereid(fd, &uid, &gid) != 0) return null;
        return uid;
    }
    var cred: c.struct_ucred = undefined;
    var len: c.socklen_t = @sizeOf(c.struct_ucred);
    if (c.getsockopt(fd, c.SOL_SOCKET, c.SO_PEERCRED, &cred, &len) != 0) return null;
    return cred.uid;
}

fn serve(fd: c_int, arena: *std.heap.ArenaAllocator, sess: *Session) !void {
    const a = arena.allocator();
    while (true) {
        _ = arena.reset(.retain_capacity);
        const req = try recvFrame(fd, a);
        if (req.kind == 'b') {
            sess.backend = true;
            continue;
        }
        // A backend's cancel of a commit's wait for the standbys that came after the answer.
        if (req.kind == 'c') continue;
        const keep = if (isReplRequest(req.kind))
            replRequest(fd, sess, req.kind, req.payload, a)
        else if (g_readonly)
            readonlyRequest(fd, sess, req.kind, req.payload, a)
        else if (!os.windows and g_row_log and wlog.g_log != null)
            rowLogRequest(fd, sess, req.kind, req.payload, a)
        else if (!os.windows and wlog.g_log != null)
            loggedRequest(fd, sess, req.kind, req.payload, a)
        else
            exec(fd, sess, req.kind, req.payload, a);
        if (!keep) return;
    }
}

/// Runs one request of a session and writes its response to `fd`. False ends the session.
pub fn exec(fd: c_int, sess: *Session, kind: u8, payload: []const u8, a: std.mem.Allocator) bool {
    switch (kind) {
        'D' => if (sess.copy) |cp| handlers.copyData(cp, payload),
        'F' => {
            const cp = sess.copy orelse return sendFrame(fd, 'E', "no COPY is in progress");
            sess.copy = null;
            return handlers.copyEnd(fd, sess.conn, cp, a, sess.in_txn, &sess.parts);
        },
        'P' => {
            sess.dropCopy();
            sess.copy = handlers.copyBegin(fd, sess.conn, payload, a);
        },
        'Q' => {
            sess.dropCopy();
            return query(fd, sess, payload, a);
        },
        'K' => return handlers.dropLeafFile(fd, payload, a),
        'V' => return handlers.checkDefault(fd, sess.conn, payload, a),
        'X' => return false,
        else => {
            _ = sendFrame(fd, 'E', "unknown command");
            return false;
        },
    }
    return true;
}

pub const readonly_msg = "this DuckDB file is a read-only replica; send writes to the primary";

fn isReplRequest(kind: u8) bool {
    return switch (kind) {
        'L', 'S', 'T', 'U', 'Z', 'G', 'W' => true,
        else => false,
    };
}

/// Replication requests: served by the primary (replsrc); a replica only reports its status.
fn replRequest(fd: c_int, sess: *Session, kind: u8, payload: []const u8, a: std.mem.Allocator) bool {
    if (comptime os.windows) return sendFrame(fd, 'E', "duck.log is not supported on Windows");
    if (g_readonly) {
        switch (kind) {
            'Z' => {
                const js = replica.statusJson(a) catch return false;
                return sendFrame(fd, 'B', js);
            },
            'W' => {
                if (payload.len < 12) return sendFrame(fd, 'E', "bad wait request");
                const seq = std.mem.readInt(u64, payload[0..8], .little);
                const ms = std.mem.readInt(u32, payload[8..12], .little);
                return sendFrame(fd, 'B', &[_]u8{if (replica.waitApplied(seq, ms)) 1 else 0});
            },
            'G' => return sendFrame(fd, 'E', "duck.last_commit_seq() is answered by the primary; call it there after writing"),
            'L', 'S', 'T', 'U' => return replsrc.handle(fd, sess.conn, kind, payload, a, sendFrame),
            else => return sendFrame(fd, 'E', "this server is a replica; replicas copy from the primary"),
        }
    }
    return replsrc.handle(fd, sess.conn, kind, payload, a, sendFrame);
}

/// Session settings only change this connection, so a replica runs them.
fn sessionSetting(sql: []const u8) bool {
    const w = firstWord(sql);
    return std.ascii.eqlIgnoreCase(w, "SET") or std.ascii.eqlIgnoreCase(w, "RESET");
}

fn readonlyRequest(fd: c_int, sess: *Session, kind: u8, payload: []const u8, a: std.mem.Allocator) bool {
    switch (kind) {
        'P', 'K' => return sendFrame(fd, 'E', readonly_msg),
        'D', 'F' => return exec(fd, sess, kind, payload, a),
        'Q' => {
            const sql = handlers.splitDesc(payload).rest;
            if (replog.classify(sql) == .write and !sessionSetting(sql)) return sendFrame(fd, 'E', readonly_msg);
            return exec(fd, sess, kind, payload, a);
        },
        else => return exec(fd, sess, kind, payload, a),
    }
}

// ------------------------------------------------------------------ duck log (primary)

const Captured = struct { bytes: []u8, err: bool, tag: []const u8, keep: bool };

fn captureFd(sess: *Session) ?c_int {
    if (sess.cap_fd >= 0) return sess.cap_fd;
    var fd: c_int = -1;
    if (comptime @hasDecl(c, "memfd_create")) fd = c.memfd_create("duck-capture", 0);
    if (fd < 0) {
        var tmpl = "/tmp/duck-capture-XXXXXX".*;
        fd = c.mkstemp(&tmpl);
        if (fd >= 0) _ = c.unlink(&tmpl);
    }
    if (fd < 0) return null;
    sess.cap_fd = fd;
    return fd;
}

/// Runs a request with its response captured, so it can be logged with its outcome before
/// the client sees it.
fn runCaptured(sess: *Session, kind: u8, payload: []const u8, a: std.mem.Allocator) ?Captured {
    const cfd = captureFd(sess) orelse return null;
    if (c.ftruncate(cfd, 0) != 0) return null;
    _ = c.lseek(cfd, 0, c.SEEK_SET);
    const keep = exec(cfd, sess, kind, payload, a);
    const size = c.lseek(cfd, 0, c.SEEK_END);
    if (size < 0) return null;
    const bytes = a.alloc(u8, @intCast(size)) catch return null;
    var off: usize = 0;
    while (off < bytes.len) {
        const n = c.pread(cfd, bytes[off..].ptr, bytes.len - off, @intCast(off));
        if (n <= 0) return null;
        off += @intCast(n);
    }
    var last_kind: u8 = 0;
    var last: []const u8 = "";
    var i: usize = 0;
    while (i + 5 <= bytes.len) {
        const len = std.mem.readInt(u32, bytes[i + 1 ..][0..4], .big);
        if (i + 5 + len > bytes.len) break;
        last_kind = bytes[i];
        last = bytes[i + 5 .. i + 5 + len];
        i += 5 + len;
    }
    return .{ .bytes = bytes, .err = last_kind == 'E', .tag = if (last_kind == 'C') last else "", .keep = keep };
}

fn sessionId(sess: *Session) u64 {
    if (sess.id == 0) sess.id = wlog.newSession();
    return sess.id;
}

fn logRecord(sess: *Session, kind: dlog.Kind, flags: u8, req: u8, payload: []const u8) bool {
    return logRecordAt(sess, kind, flags, req, payload) != null;
}

/// Like logRecord, and returns the log position just after the record.
fn logRecordAt(sess: *Session, kind: dlog.Kind, flags: u8, req: u8, payload: []const u8) ?u64 {
    const log = wlog.g_log orelse return null;
    return log.append(kind, flags, req, sessionId(sess), payload) catch {
        std.debug.print("duck: cannot write to the duck log; closing the session\n", .{});
        return null;
    };
}

fn logFrame(sess: *Session, req: u8, cap: Captured, payload: []const u8, a: std.mem.Allocator) bool {
    const p = wlog.framePayload(a, cap.tag, payload) catch return false;
    var flags: u8 = if (cap.err) dlog.flag_error else 0;
    if (sess.wtxn) {
        if (seqMovedByLast(sess)) flags |= dlog.flag_seq;
        if (!cap.err and changesData(req, payload)) sess.wrote = true;
    }
    return logRecord(sess, .frame, flags, req, p);
}

// ------------------------------------------------------------------ sequences
//
// DuckDB keeps a sequence's counter in memory and writes it to its WAL only when a transaction
// that changed data or the catalog commits after using the sequence. A nextval() in a
// transaction that rolls back, or in one that only reads (SELECT nextval('s')), moves the
// counter in memory only: a crash loses that move. A replica that replays the log moves its
// counter the same way, but loses the move on its own crashes, not on the primary's, and later
// nextval() calls then give other values on the two servers with no error.
//
// So the endpoint keeps every moved counter on disk at the end of each logged transaction:
// a transaction that only read gets a COMMENT ON SEQUENCE (with the comment it has) before its
// COMMIT, which makes it a writing transaction; a transaction that rolled back is followed by
// one that takes one more value from each moved sequence and comments it the same way. Both are
// logged, so replicas do the same. Frames that moved a sequence carry dlog.flag_seq, so a
// primary that crashes before that commit tells its replicas to copy a new snapshot.

/// The counters of the database's own sequences, one "schema\tname\tvalue" line each, or null
/// when DuckDB cannot say (for example in a transaction that a failed statement aborted).
fn seqState(conn: c.duckdb_connection) ?[]u8 {
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    const q = "SELECT schema_name, sequence_name, last_value FROM duckdb_sequences() WHERE NOT temporary AND database_name = current_database() ORDER BY 1, 2";
    if (c.duckdb_query(conn, q, &r) != c.DuckDBSuccess) return null;
    var out: std.ArrayList(u8) = .empty;
    const rows: usize = @intCast(c.duckdb_row_count(&r));
    var i: usize = 0;
    while (i < rows) : (i += 1) {
        for (0..3) |col| {
            const v = c.duckdb_value_varchar(&r, col, i);
            if (v != null) {
                defer c.duckdb_free(v);
                out.appendSlice(gpa, std.mem.span(v)) catch {
                    out.deinit(gpa);
                    return null;
                };
            }
            out.append(gpa, if (col == 2) '\n' else '\t') catch {
                out.deinit(gpa);
                return null;
            };
        }
    }
    return out.toOwnedSlice(gpa) catch null;
}

fn freeSeq(v: *?[]u8) void {
    if (v.*) |b| gpa.free(b);
    v.* = null;
}

fn seqEql(x: ?[]const u8, y: ?[]const u8) bool {
    const p = x orelse return false;
    const q = y orelse return false;
    return std.mem.eql(u8, p, q);
}

/// Called when a logged transaction begins.
fn seqBegin(sess: *Session) void {
    freeSeq(&sess.seq_begin);
    freeSeq(&sess.seq_last);
    sess.seq_begin = seqState(sess.conn);
    if (sess.seq_begin) |b| sess.seq_last = gpa.dupe(u8, b) catch null;
    sess.wrote = false;
}

fn seqEnd(sess: *Session) void {
    freeSeq(&sess.seq_begin);
    freeSeq(&sess.seq_last);
    sess.wrote = false;
}

/// Whether the request that just ran moved a sequence. When DuckDB cannot say (an aborted
/// transaction), a database with sequences counts as moved.
fn seqMovedByLast(sess: *Session) bool {
    const now = seqState(sess.conn) orelse return sess.seq_begin == null or sess.seq_begin.?.len > 0;
    defer {
        freeSeq(&sess.seq_last);
        sess.seq_last = now;
    }
    if (sess.seq_last == null) return now.len > 0;
    return !std.mem.eql(u8, sess.seq_last.?, now);
}

/// Whether a logged request changes data or the catalog, so that DuckDB writes the counters
/// of the sequences its transaction used when it commits.
fn changesData(req: u8, payload: []const u8) bool {
    if (req != 'Q') return true;
    const sql = handlers.splitDesc(payload).rest;
    return switch (replog.classify(sql)) {
        .begin, .commit, .rollback => false,
        else => !replog.pureRead(sql),
    };
}

const SeqName = struct { schema: []const u8, name: []const u8 };

/// The sequences whose counter differs in `now` from `before`.
fn movedSequences(before: ?[]const u8, now: []const u8, a: std.mem.Allocator) []SeqName {
    var out: std.ArrayList(SeqName) = .empty;
    var it = std.mem.splitScalar(u8, now, '\n');
    while (it.next()) |line| {
        if (line.len == 0) continue;
        var unchanged = false;
        if (before) |b| {
            var bt = std.mem.splitScalar(u8, b, '\n');
            while (bt.next()) |bl| if (std.mem.eql(u8, bl, line)) {
                unchanged = true;
                break;
            };
        }
        if (unchanged) continue;
        var f = std.mem.splitScalar(u8, line, '\t');
        const schema = f.next() orelse continue;
        const name = f.next() orelse continue;
        out.append(a, .{ .schema = schema, .name = name }) catch break;
    }
    return out.items;
}

fn quoteIdent(out: *std.ArrayList(u8), a: std.mem.Allocator, s: []const u8) !void {
    try out.append(a, '"');
    for (s) |ch| {
        if (ch == '"') try out.append(a, '"');
        try out.append(a, ch);
    }
    try out.append(a, '"');
}

fn quoteLiteral(out: *std.ArrayList(u8), a: std.mem.Allocator, s: []const u8) !void {
    try out.append(a, '\'');
    for (s) |ch| {
        if (ch == '\'') try out.append(a, '\'');
        try out.append(a, ch);
    }
    try out.append(a, '\'');
}

/// COMMENT ON SEQUENCE with the comment the sequence already has: changes nothing, but makes
/// the transaction one that writes the counters of the sequences it used.
fn keepCommentSql(conn: c.duckdb_connection, sq: SeqName, a: std.mem.Allocator) ?[]const u8 {
    var q: std.ArrayList(u8) = .empty;
    q.appendSlice(a, "SELECT comment FROM duckdb_sequences() WHERE NOT temporary AND database_name = current_database() AND schema_name = ") catch return null;
    quoteLiteral(&q, a, sq.schema) catch return null;
    q.appendSlice(a, " AND sequence_name = ") catch return null;
    quoteLiteral(&q, a, sq.name) catch return null;
    q.append(a, 0) catch return null;
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, @ptrCast(q.items.ptr), &r) != c.DuckDBSuccess) return null;
    if (c.duckdb_row_count(&r) != 1) return null;
    var out: std.ArrayList(u8) = .empty;
    out.appendSlice(a, "COMMENT ON SEQUENCE ") catch return null;
    quoteIdent(&out, a, sq.schema) catch return null;
    out.append(a, '.') catch return null;
    quoteIdent(&out, a, sq.name) catch return null;
    out.appendSlice(a, " IS ") catch return null;
    const v = c.duckdb_value_varchar(&r, 0, 0);
    if (v == null) {
        out.appendSlice(a, "NULL") catch return null;
    } else {
        defer c.duckdb_free(v);
        quoteLiteral(&out, a, std.mem.span(v)) catch return null;
    }
    return out.items;
}

fn nextvalSql(sq: SeqName, a: std.mem.Allocator) ?[]const u8 {
    var name: std.ArrayList(u8) = .empty;
    quoteIdent(&name, a, sq.schema) catch return null;
    name.append(a, '.') catch return null;
    quoteIdent(&name, a, sq.name) catch return null;
    var out: std.ArrayList(u8) = .empty;
    out.appendSlice(a, "SELECT nextval(") catch return null;
    quoteLiteral(&out, a, name.items) catch return null;
    out.append(a, ')') catch return null;
    return out.items;
}

/// Runs and logs one statement the endpoint adds to the open logged transaction.
fn runAdded(sess: *Session, sql: []const u8, a: std.mem.Allocator) ?bool {
    const cap = runCaptured(sess, 'Q', sql, a) orelse return null;
    if (!logFrame(sess, 'Q', cap, sql, a)) return null;
    if (cap.err) std.debug.print("duck: cannot keep a sequence counter on disk ({s})\n", .{sql});
    return !cap.err;
}

/// Before the COMMIT of a transaction that only read: comment every sequence it moved, so the
/// commit writes their counters. False when the log cannot be written.
fn keepSequencesBeforeCommit(sess: *Session, a: std.mem.Allocator) bool {
    if (sess.wrote) return true;
    const now = seqState(sess.conn) orelse return true;
    defer gpa.free(now);
    if (seqEql(sess.seq_begin, now)) return true;
    for (movedSequences(sess.seq_begin, now, a)) |sq| {
        const sql = keepCommentSql(sess.conn, sq, a) orelse continue;
        const ok = runAdded(sess, sql, a) orelse return false;
        if (!ok) break;
    }
    return true;
}

/// After a logged transaction rolled back (in DuckDB and in the log), while the session still
/// holds the write lock: when the transaction moved sequences, a logged transaction that
/// takes one more value from each and comments it, so the counters are on disk. Releases the
/// write lock. False when the log cannot be written.
fn keepSequencesAfterRollback(sess: *Session, moved: []const SeqName, a: std.mem.Allocator) bool {
    if (moved.len == 0) {
        releaseTxn(sess);
        return true;
    }
    // The lock is still held; open the next logged transaction under it.
    sess.wtxn = false;
    const b = beginLogged(sess, "BEGIN", true, a) orelse return false;
    if (b.err) {
        releaseTxn(sess);
        return true;
    }
    var ok = true;
    for (moved) |sq| {
        const sql = nextvalSql(sq, a) orelse continue;
        ok = runAdded(sess, sql, a) orelse return false;
        if (!ok) break;
    }
    if (ok) for (moved) |sq| {
        const sql = keepCommentSql(sess.conn, sq, a) orelse continue;
        ok = runAdded(sess, sql, a) orelse return false;
        if (!ok) break;
    };
    if (!ok) {
        // Give up: the counters stay in memory; the abort keeps flag_seq so a crash before the
        // next commit makes replicas copy a new snapshot.
        _ = runCaptured(sess, 'Q', "ROLLBACK", a) orelse return false;
        if (!logRecord(sess, .abort, dlog.flag_seq, 0, "")) return false;
        seqEnd(sess);
        releaseTxn(sess);
        return true;
    }
    const cc = commitLogged(sess, "COMMIT", a) orelse return false;
    if (cc.err) std.debug.print("duck: cannot keep a sequence counter on disk: the commit failed\n", .{});
    return true;
}

/// The sequences a logged transaction moved, read after its ROLLBACK (counters do not roll back).
fn movedSinceBegin(sess: *Session, a: std.mem.Allocator) []const SeqName {
    const now = seqState(sess.conn) orelse return &.{};
    const moved = movedSequences(sess.seq_begin, a.dupe(u8, now) catch "", a);
    gpa.free(now);
    return moved;
}

fn lockFor(fd: c_int, sess: *Session) bool {
    if (wlog.lockWrites(sessionId(sess), replog.settings.lock_timeout_ms)) return true;
    _ = sendFrame(fd, 'E', "duck log: timed out waiting for another write transaction to finish (duck.write_lock_timeout)");
    return false;
}

fn releaseTxn(sess: *Session) void {
    sess.wtxn = false;
    sess.auto = false;
    seqEnd(sess);
    wlog.unlockWrites(sess.id);
}

/// Opens a logged transaction (the client's BEGIN, or one the endpoint opens around a write).
fn beginLogged(sess: *Session, payload: []const u8, auto: bool, a: std.mem.Allocator) ?Captured {
    seqBegin(sess);
    const cap = runCaptured(sess, 'Q', payload, a) orelse return null;
    if (cap.err) return cap;
    if (!logFrame(sess, 'Q', cap, payload, a)) return null;
    sess.wtxn = true;
    sess.auto = auto;
    return cap;
}

/// Commits the logged transaction: the commit is logged (and fsynced) as an intent before it
/// runs, then marked committed, or in doubt when DuckDB refused it.
fn commitLogged(sess: *Session, payload: []const u8, a: std.mem.Allocator) ?Captured {
    const log = wlog.g_log.?;
    if (!keepSequencesBeforeCommit(sess, a)) return null;
    const p = wlog.framePayload(a, "", payload) catch return null;
    if (!logRecord(sess, .frame, dlog.flag_intent, 'Q', p)) return null;
    log.sync() catch return null;
    const cap = runCaptured(sess, 'Q', payload, a) orelse {
        _ = logRecord(sess, .in_doubt, 0, 0, "");
        releaseTxn(sess);
        return null;
    };
    const end = logRecordAt(sess, if (cap.err) .in_doubt else .commit, 0, 0, "") orelse return null;
    releaseTxn(sess);
    if (!cap.err) {
        wlog.noteCommit(end);
        // The next transaction may already run; this one answers once enough replicas have
        // its commit on disk (duck.sync_replicas), or after duck.sync_timeout.
        const want = replog.syncWant();
        if (want > 0) {
            log.sync() catch return null;
            if (replsrc.waitReplicas(end, want, replog.settings.sync_timeout_ms, -1) == .stopping) return null;
        }
    }
    return cap;
}

fn rollbackLogged(sess: *Session, a: std.mem.Allocator) ?Captured {
    const cap = runCaptured(sess, 'Q', "ROLLBACK", a) orelse return null;
    const moved = movedSinceBegin(sess, a);
    if (!logRecord(sess, .abort, if (moved.len > 0) dlog.flag_seq else 0, 0, "")) return null;
    if (!keepSequencesAfterRollback(sess, moved, a)) return null;
    return cap;
}

/// A COPY the endpoint opened a transaction for was left without its end: drop it.
fn abandonAuto(sess: *Session, a: std.mem.Allocator) bool {
    if (!sess.wtxn or !sess.auto) return true;
    sess.dropCopy();
    return rollbackLogged(sess, a) != null;
}

fn forward(fd: c_int, cap: Captured) bool {
    return writeAll(fd, cap.bytes) and cap.keep;
}

fn guardMessage(sess: *Session, a: std.mem.Allocator, sql: []const u8) ?[]const u8 {
    if (replog.nondeterministic(sql)) |f| {
        return std.fmt.allocPrint(a, "duck log: {s}() gives another value on each replica, so a write that uses it cannot be replicated; compute the value in the client and pass it as a literal", .{f}) catch "duck log: a write uses a function whose value differs on each replica";
    }
    return defaultGuardMessage(sess.conn, a, sql);
}

fn defaultGuardMessage(conn: c.duckdb_connection, a: std.mem.Allocator, sql: []const u8) ?[]const u8 {
    if (!replog.writesRows(sql)) return null;
    var r: c.duckdb_result = undefined;
    const q = "SELECT table_name, column_default FROM duckdb_columns() WHERE column_default IS NOT NULL";
    if (c.duckdb_query(conn, q, &r) != c.DuckDBSuccess) {
        c.duckdb_destroy_result(&r);
        return "duck log: cannot read the column defaults, so this write cannot be checked for replication";
    }
    defer c.duckdb_destroy_result(&r);
    var i: usize = 0;
    const rows: usize = @intCast(c.duckdb_row_count(&r));
    while (i < rows) : (i += 1) {
        const tv = c.duckdb_value_varchar(&r, 0, i);
        if (tv == null) continue;
        defer c.duckdb_free(tv);
        const dv = c.duckdb_value_varchar(&r, 1, i);
        if (dv == null) continue;
        defer c.duckdb_free(dv);
        const dflt = std.mem.span(dv);
        const f = replog.nondeterministic(dflt) orelse continue;
        const table = std.mem.span(tv);
        if (!replog.mentions(sql, table)) continue;
        return std.fmt.allocPrint(a, "duck log: table {s} has a column default that calls {s}(), so writes to it cannot be replicated; drop that default first (ALTER TABLE ... ALTER COLUMN ... DROP DEFAULT)", .{ table, f }) catch "duck log: a write to a table with a volatile column default cannot be replicated";
    }
    return null;
}

fn loggedRequest(fd: c_int, sess: *Session, kind: u8, payload: []const u8, a: std.mem.Allocator) bool {
    switch (kind) {
        'V', 'X' => return exec(fd, sess, kind, payload, a),
        'D' => {
            if (sess.copy == null or !sess.wtxn) return exec(fd, sess, kind, payload, a);
            _ = exec(fd, sess, kind, payload, a);
            return logRecord(sess, .frame, 0, 'D', wlog.framePayload(a, "", payload) catch return false);
        },
        'K' => {
            if (sess.wtxn) return sendFrame(fd, 'E', "duck log: dropping a partition file is not allowed inside a transaction");
            if (!lockFor(fd, sess)) return true;
            defer wlog.unlockWrites(sess.id);
            const cap = runCaptured(sess, kind, payload, a) orelse return false;
            if (!logFrame(sess, kind, cap, payload, a)) return false;
            const end = logRecordAt(sess, if (cap.err) .abort else .commit, 0, 0, "") orelse return false;
            if (!cap.err) wlog.noteCommit(end);
            return forward(fd, cap);
        },
        'P' => {
            if (!abandonAuto(sess, a)) return false;
            if (guardMessage(sess, a, handlers.splitDesc(payload).rest)) |m| return sendFrame(fd, 'E', m);
            if (!sess.wtxn) {
                if (sess.in_txn) return sendFrame(fd, 'E', "duck log: COPY in a transaction that was opened before the duck log was on");
                if (!lockFor(fd, sess)) return true;
                const b = beginLogged(sess, "BEGIN", true, a) orelse return false;
                if (b.err) {
                    wlog.unlockWrites(sess.id);
                    return forward(fd, b);
                }
            }
            const cap = runCaptured(sess, kind, payload, a) orelse return false;
            if (!logFrame(sess, kind, cap, payload, a)) return false;
            if (sess.copy == null and sess.auto) _ = rollbackLogged(sess, a) orelse return false;
            return forward(fd, cap);
        },
        'F' => {
            if (sess.copy == null or !sess.wtxn) return exec(fd, sess, kind, payload, a);
            const cap = runCaptured(sess, kind, payload, a) orelse return false;
            if (!logFrame(sess, kind, cap, payload, a)) return false;
            if (!sess.auto) return forward(fd, cap);
            if (cap.err) {
                _ = rollbackLogged(sess, a) orelse return false;
                return forward(fd, cap);
            }
            const cc = commitLogged(sess, "COMMIT", a) orelse return false;
            return forward(fd, if (cc.err) cc else cap);
        },
        'Q' => {},
        else => return exec(fd, sess, kind, payload, a),
    }
    if (!abandonAuto(sess, a)) return false;
    const sql = handlers.splitDesc(payload).rest;
    switch (replog.classify(sql)) {
        .read => return exec(fd, sess, kind, payload, a),
        .begin => {
            if (sess.in_txn) return exec(fd, sess, kind, payload, a);
            if (!lockFor(fd, sess)) return true;
            const cap = beginLogged(sess, payload, false, a) orelse return false;
            if (cap.err) wlog.unlockWrites(sess.id);
            return forward(fd, cap);
        },
        .commit => {
            if (!sess.wtxn) return exec(fd, sess, kind, payload, a);
            const cap = commitLogged(sess, payload, a) orelse return false;
            return forward(fd, cap);
        },
        .rollback => {
            if (!sess.wtxn) return exec(fd, sess, kind, payload, a);
            const cap = rollbackLogged(sess, a) orelse return false;
            return forward(fd, cap);
        },
        .write => {
            if (guardMessage(sess, a, sql)) |m| return sendFrame(fd, 'E', m);
            if (sess.wtxn) {
                const cap = runCaptured(sess, kind, payload, a) orelse return false;
                if (!logFrame(sess, kind, cap, payload, a)) return false;
                return forward(fd, cap);
            }
            if (sess.in_txn) return sendFrame(fd, 'E', "duck log: write in a transaction that was opened before the duck log was on");
            if (!lockFor(fd, sess)) return true;
            const b = beginLogged(sess, "BEGIN", true, a) orelse return false;
            if (b.err) {
                wlog.unlockWrites(sess.id);
                return forward(fd, b);
            }
            const cap = runCaptured(sess, kind, payload, a) orelse return false;
            if (!logFrame(sess, kind, cap, payload, a)) return false;
            if (cap.err) {
                _ = rollbackLogged(sess, a) orelse return false;
                return forward(fd, cap);
            }
            const cc = commitLogged(sess, "COMMIT", a) orelse return false;
            return forward(fd, if (cc.err) cc else cap);
        },
    }
}

// ------------------------------------------------------------------ duck log of duck_compat

/// A request in g_row_log mode. Backends' transactions run as they come; every commit takes
/// the write lock (so none runs while a snapshot is copied), and a commit with replica forms
/// ('Y') is logged with them. Writes outside a transaction (duck_compat's own bookkeeping)
/// also run under the lock, unlogged. Other sessions only read.
fn rowLogRequest(fd: c_int, sess: *Session, kind: u8, payload: []const u8, a: std.mem.Allocator) bool {
    if (!sess.backend) {
        if (kind == 'Q' and std.ascii.eqlIgnoreCase(firstWord(handlers.splitDesc(payload).rest), "CHECKPOINT")) {
            if (!lockFor(fd, sess)) return true;
            defer wlog.unlockWrites(sess.id);
            return exec(fd, sess, kind, payload, a);
        }
        return readonlyRequest(fd, sess, kind, payload, a);
    }
    switch (kind) {
        'y' => {
            sess.forms.appendSlice(gpa, payload) catch return false;
            return true;
        },
        'Y' => {
            defer sess.forms.clearRetainingCapacity();
            return commitForms(fd, sess, a);
        },
        'P', 'K' => return sendFrame(fd, 'E', "duck log: this request is not replicated; duck_compat writes rows with statements"),
        'Q' => {},
        else => return exec(fd, sess, kind, payload, a),
    }
    const sql = handlers.splitDesc(payload).rest;
    switch (replog.classify(sql)) {
        .commit => {
            sess.forms.clearRetainingCapacity();
            if (!sess.in_txn) return exec(fd, sess, kind, payload, a);
            if (!lockFor(fd, sess)) return true;
            defer wlog.unlockWrites(sess.id);
            return exec(fd, sess, kind, payload, a);
        },
        .rollback, .begin => {
            sess.forms.clearRetainingCapacity();
            return exec(fd, sess, kind, payload, a);
        },
        .write => {
            if (sess.in_txn) return exec(fd, sess, kind, payload, a);
            if (!lockFor(fd, sess)) return true;
            defer wlog.unlockWrites(sess.id);
            return exec(fd, sess, kind, payload, a);
        },
        .read => return exec(fd, sess, kind, payload, a),
    }
}

/// A commit that failed for a reason that leaves DuckDB unable to say whether it was kept.
fn fatalCommitError(cap: Captured) bool {
    return std.mem.indexOf(u8, cap.bytes, "FATAL") != null or std.mem.indexOf(u8, cap.bytes, "invalidated") != null;
}

/// Reads the replica forms a backend sent: pairs of a u32 length and the SQL, a u32 length
/// and the command tag. `bad` is set when the bytes end in the middle of one.
const FormIter = struct {
    f: []const u8,
    i: usize = 0,
    bad: bool = false,

    fn field(self: *FormIter) ?[]const u8 {
        if (self.f.len - self.i < 4) return null;
        const n = std.mem.readInt(u32, self.f[self.i..][0..4], .little);
        if (self.f.len - self.i - 4 < n) return null;
        defer self.i += 4 + n;
        return self.f[self.i + 4 .. self.i + 4 + n];
    }

    fn next(self: *FormIter) ?struct { sql: []const u8, tag: []const u8 } {
        if (self.i == self.f.len) return null;
        const sql = self.field() orelse {
            self.bad = true;
            return null;
        };
        const tag = self.field() orelse {
            self.bad = true;
            return null;
        };
        return .{ .sql = sql, .tag = tag };
    }
};

/// Commits a backend's transaction with the replica forms it sent ('y': pairs of a u32 length
/// and the SQL, a u32 length and the command tag): logs BEGIN, the forms and the commit
/// intent, commits, then logs how the commit ended. Waits for synchronous replicas after the
/// lock is let go, as commitLogged does.
fn commitForms(fd: c_int, sess: *Session, a: std.mem.Allocator) bool {
    if (!sess.in_txn) return sendFrame(fd, 'E', "no transaction is open");
    const log = wlog.g_log.?;
    if (!lockFor(fd, sess)) return true;
    if (sess.forms.items.len == 0) {
        defer wlog.unlockWrites(sess.id);
        return exec(fd, sess, 'Q', "COMMIT", a);
    }
    var locked = true;
    defer if (locked) wlog.unlockWrites(sess.id);
    // Every form is read before anything is logged, so a bad one leaves nothing in the log.
    var forms: std.ArrayList([]const u8) = .empty;
    var it = FormIter{ .f = sess.forms.items };
    while (it.next()) |form| {
        const p = wlog.framePayload(a, form.tag, form.sql) catch return false;
        forms.append(a, p) catch return false;
    }
    if (it.bad) {
        _ = runCaptured(sess, 'Q', "ROLLBACK", a);
        return sendFrame(fd, 'E', "duck log: the replica forms of this transaction are malformed; it was rolled back") and false;
    }
    const begin = wlog.framePayload(a, "BEGIN", "BEGIN") catch return false;
    if (!logRecord(sess, .frame, 0, 'Q', begin)) return false;
    for (forms.items) |p| if (!logRecord(sess, .frame, 0, 'Q', p)) return false;
    const intent = wlog.framePayload(a, "", "COMMIT") catch return false;
    if (!logRecord(sess, .frame, dlog.flag_intent, 'Q', intent)) return false;
    log.sync() catch return false;
    const cap = runCaptured(sess, 'Q', "COMMIT", a) orelse {
        _ = logRecord(sess, .in_doubt, 0, 0, "");
        return false;
    };
    const how: dlog.Kind = if (!cap.err) .commit else if (fatalCommitError(cap)) .in_doubt else .abort;
    // From here on DuckDB has committed (unless cap.err): whatever goes wrong after, the
    // backend is told so ('N', a notice) with the commit's answer, never a bare hang-up that
    // it would take for a failed commit.
    const end = logRecordAt(sess, how, 0, 0, "") orelse {
        if (cap.err) return false;
        _ = sendFrame(fd, 'N', "duck log: this transaction has already committed, but the end of its commit could not be logged");
        _ = forward(fd, cap);
        return false;
    };
    locked = false;
    wlog.unlockWrites(sess.id);
    if (!cap.err) {
        wlog.noteCommit(end);
        const want = replog.syncWant();
        if (want > 0) {
            // A stopping worker waits for this answer before it exits (drainCommits).
            _ = g_commit_waits.fetchAdd(1, .seq_cst);
            defer _ = g_commit_waits.fetchSub(1, .seq_cst);
            log.sync() catch {
                _ = sendFrame(fd, 'N', "duck log: this transaction has already committed, but the log could not be synced, so it might not have reached the standbys");
                _ = forward(fd, cap);
                return false;
            };
            switch (replsrc.waitReplicas(end, want, replog.settings.sync_timeout_ms, fd)) {
                .done => {},
                .canceled => {
                    if (!sendFrame(fd, 'N', "canceled the wait for the standbys: this transaction has already committed, but might not have reached them")) return false;
                },
                .stopping => {
                    _ = sendFrame(fd, 'N', "the DuckDB worker is stopping: this transaction has already committed, but might not have reached the standbys");
                    _ = forward(fd, cap);
                    return false;
                },
            }
            return forward(fd, cap);
        }
    }
    return forward(fd, cap);
}

/// Commits of backends that DuckDB made and whose answer waits for replicas.
var g_commit_waits = std.atomic.Value(u32).init(0);

/// Before a stopping worker exits: ends the waits for replicas (replog.stopping() is true by
/// now) and lets their sessions answer that the commit was made, for up to `timeout_ms`.
/// Exiting first would leave those backends to report a commit DuckDB made as failed.
pub fn drainCommits(timeout_ms: u64) void {
    var waited: u64 = 0;
    while (g_commit_waits.load(.seq_cst) > 0 and waited < timeout_ms) : (waited += 10) {
        replsrc.wakeWaits();
        os.sleepMs(10);
    }
}

/// The client went away: a logged transaction it left open is rolled back (the caller already
/// ran ROLLBACK in DuckDB) and its session is closed in the log.
fn endLoggedSession(sess: *Session) void {
    if (comptime os.windows) return;
    defer if (sess.cap_fd >= 0) {
        _ = c.close(sess.cap_fd);
        sess.cap_fd = -1;
    };
    defer seqEnd(sess);
    if (sess.id == 0 or wlog.g_log == null) return;
    if (sess.wtxn) {
        // Sequences the transaction moved are kept on disk by one more logged transaction.
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        const a = arena.allocator();
        const moved = movedSinceBegin(sess, a);
        if (logRecord(sess, .abort, if (moved.len > 0) dlog.flag_seq else 0, 0, "")) {
            if (!keepSequencesAfterRollback(sess, moved, a)) releaseTxn(sess);
        } else releaseTxn(sess);
    }
    _ = logRecord(sess, .close, 0, 0, "");
    // A session that ends never keeps the write lock, whatever failed above.
    wlog.unlockWrites(sess.id);
}

/// True when `sql` holds at most one statement: no `;` outside strings, quoted names and
/// comments is followed by anything but another `;`. (A `;` inside a string literal, as in
/// WHERE name = 'a;b', does not end the statement.)
fn singleStatement(sql: []const u8) bool {
    var lx: sqllex.Lexer = .{ .sql = sql };
    var ended = false;
    while (lx.next()) |t| {
        const semi = !t.word and !t.quoted and std.mem.eql(u8, t.text, ";");
        if (semi) {
            ended = true;
        } else if (ended) return false;
    }
    return true;
}

pub fn firstWord(sql: []const u8) []const u8 {
    const t = std.mem.trimStart(u8, sql, " \t\r\n(");
    const end = std.mem.indexOfAny(u8, t, " \t\r\n(;") orelse t.len;
    return t[0..end];
}

fn typeName(t: c.duckdb_type) []const u8 {
    return switch (t) {
        c.DUCKDB_TYPE_BOOLEAN => "BOOLEAN",
        c.DUCKDB_TYPE_TINYINT => "TINYINT",
        c.DUCKDB_TYPE_SMALLINT => "SMALLINT",
        c.DUCKDB_TYPE_INTEGER => "INTEGER",
        c.DUCKDB_TYPE_BIGINT => "BIGINT",
        c.DUCKDB_TYPE_FLOAT => "FLOAT",
        c.DUCKDB_TYPE_DOUBLE => "DOUBLE",
        c.DUCKDB_TYPE_TIMESTAMP => "TIMESTAMP",
        c.DUCKDB_TYPE_TIMESTAMP_TZ => "TIMESTAMP_TZ",
        c.DUCKDB_TYPE_DATE => "DATE",
        c.DUCKDB_TYPE_HUGEINT => "HUGEINT",
        c.DUCKDB_TYPE_DECIMAL => "DECIMAL",
        else => "VARCHAR",
    };
}

pub fn anyOf(w: []const u8, words: []const []const u8) bool {
    for (words) |x| if (std.ascii.eqlIgnoreCase(w, x)) return true;
    return false;
}

fn runSql(conn: c.duckdb_connection, zsql: [:0]const u8, r: *c.duckdb_result) c.duckdb_state {
    return c.duckdb_query(conn, zsql.ptr, r);
}

fn control(fd: c_int, sess: *Session, duck_sql: [:0]const u8, tag: []const u8, begin: bool) bool {
    const commit = std.mem.eql(u8, tag, "COMMIT");
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (!begin) {
        if (handlers.partTxnError(&sess.parts, commit)) |msg| {
            var rb: c.duckdb_result = undefined;
            _ = c.duckdb_query(sess.conn, "ROLLBACK", &rb);
            c.duckdb_destroy_result(&rb);
            sess.in_txn = false;
            handlers.dropPending(&sess.pending_ddl);
            return sendFrame(fd, 'E', msg);
        }
    }
    if (runSql(sess.conn, duck_sql, &r) != c.DuckDBSuccess) {
        sess.in_txn = false;
        handlers.dropPending(&sess.pending_ddl);
        return sendFrame(fd, 'E', std.mem.span(c.duckdb_result_error(&r)));
    }
    sess.in_txn = begin;
    if (commit) handlers.flushPending(&sess.pending_ddl, sess.conn) else handlers.dropPending(&sess.pending_ddl);
    return sendFrame(fd, 'C', tag);
}

pub const forbidden_msg = "ATTACH, DETACH, USE, PRAGMA add_parquet_key and changes to temp_file_encryption or temp_directory are not allowed through the SQL endpoint";

pub fn forbiddenStatement(sql: []const u8) bool {
    var lx: sqllex.Lexer = .{ .sql = sql };
    var pos: usize = 0;
    var first: sqllex.Tok = undefined;
    while (lx.next()) |t| {
        if (!t.word and !t.quoted and std.mem.eql(u8, t.text, ";")) {
            pos = 0;
            continue;
        }
        if (pos == 0 and !t.word and std.mem.eql(u8, t.text, "(")) continue;
        pos += 1;
        if (pos == 1) {
            first = t;
            if (sqllex.kw(t, "ATTACH") or sqllex.kw(t, "DETACH") or sqllex.kw(t, "USE")) return true;
            continue;
        }
        if (sqllex.kw(first, "PRAGMA") or sqllex.kw(first, "CALL")) {
            if (pos == 2 and sqllex.identIs(t, "add_parquet_key")) return true;
            continue;
        }
        if (sqllex.kw(first, "SET") or sqllex.kw(first, "RESET")) {
            if (pos <= 3 and (sqllex.identIs(t, "temp_file_encryption") or sqllex.identIs(t, "temp_directory"))) return true;
        }
    }
    return false;
}

fn query(fd: c_int, sess: *Session, payload: []const u8, a: std.mem.Allocator) bool {
    const parts = handlers.splitDesc(payload);
    const sql = parts.rest;
    if (forbiddenStatement(sql)) return sendFrame(fd, 'E', forbidden_msg);
    if (!singleStatement(sql)) return sendFrame(fd, 'E', "only one statement is accepted at a time");
    const w = firstWord(sql);
    if (anyOf(w, &.{ "BEGIN", "START" })) {
        if (sess.in_txn) return sendFrame(fd, 'E', "a transaction is already open");
        return control(fd, sess, "BEGIN TRANSACTION", "BEGIN", true);
    }
    if (anyOf(w, &.{ "COMMIT", "END" })) {
        if (!sess.in_txn) return sendFrame(fd, 'E', "no transaction is open");
        return control(fd, sess, "COMMIT", "COMMIT", false);
    }
    if (anyOf(w, &.{ "ROLLBACK", "ABORT" })) {
        if (!sess.in_txn) return sendFrame(fd, 'C', "ROLLBACK");
        return control(fd, sess, "ROLLBACK", "ROLLBACK", false);
    }
    if (anyOf(w, &.{ "SAVEPOINT", "RELEASE" })) return sendFrame(fd, 'E', "SAVEPOINT is not supported through the SQL endpoint");
    if (handlers.serve(fd, sess.conn, sql, parts.desc, a, sess.in_txn, &sess.parts)) |keep| return keep;
    if (parts.desc != null) return sendFrame(fd, 'E', "partition: the statement references a partitioned table but was not routed to its partition files");

    const zsql = std.fmt.allocPrintSentinel(a, "{s}", .{sql}, 0) catch return false;
    var r: c.duckdb_result = undefined;
    const st = runSql(sess.conn, zsql, &r);
    defer c.duckdb_destroy_result(&r);
    if (st != c.DuckDBSuccess) return sendFrame(fd, 'E', std.mem.span(c.duckdb_result_error(&r)));
    if (anyOf(w, &.{ "CREATE", "ALTER", "DROP" })) handlers.afterDdl(&sess.pending_ddl, sess.in_txn, sess.conn, sql);

    const dml = std.ascii.eqlIgnoreCase(w, "INSERT") or std.ascii.eqlIgnoreCase(w, "UPDATE") or std.ascii.eqlIgnoreCase(w, "DELETE") or std.ascii.eqlIgnoreCase(w, "COPY");
    const ncols = c.duckdb_column_count(&r);
    const returning = dml and sqllex.hasReturning(sql);
    if (ncols > 0 and !dml) return sendRows(.{ .fd = fd, .a = a }, &r);

    const changed: u64 = if (returning) @intCast(c.duckdb_row_count(&r)) else @intCast(c.duckdb_rows_changed(&r));
    var tag_buf: [64]u8 = undefined;
    const tag = blk: {
        if (anyOf(w, &.{ "INSERT", "UPDATE", "DELETE" })) break :blk dmlTag(&tag_buf, w, changed);
        if (std.ascii.eqlIgnoreCase(w, "COPY")) break :blk std.fmt.bufPrint(&tag_buf, "COPY {d}", .{changed}) catch "COPY";
        break :blk std.ascii.upperString(&tag_buf, w);
    };
    if (returning) return sendRowsTag(.{ .fd = fd, .a = a }, &r, tag);
    return sendFrame(fd, 'C', tag);
}

pub fn dmlTag(buf: []u8, w: []const u8, n: u64) []const u8 {
    if (std.ascii.eqlIgnoreCase(w, "INSERT")) return std.fmt.bufPrint(buf, "INSERT 0 {d}", .{n}) catch "INSERT";
    if (std.ascii.eqlIgnoreCase(w, "UPDATE")) return std.fmt.bufPrint(buf, "UPDATE {d}", .{n}) catch "UPDATE";
    return std.fmt.bufPrint(buf, "DELETE {d}", .{n}) catch "DELETE";
}

fn longNameError(out: Out, r: *c.duckdb_result) bool {
    const ncols = c.duckdb_column_count(r);
    var i: c.idx_t = 0;
    while (i < ncols) : (i += 1) {
        if (std.mem.span(c.duckdb_column_name(r, i)).len > std.math.maxInt(u16)) {
            _ = out.frame('E', "column name is longer than 65535 bytes; use an alias for the expression");
            return true;
        }
    }
    return false;
}

fn timestamptzError(out: Out, r: *c.duckdb_result) bool {
    if (!hasTimestamptz(r)) return false;
    _ = out.frame('E', "TIMESTAMPTZ columns are not supported through the endpoint yet; use epoch_us(column) or CAST to TIMESTAMP");
    return true;
}

pub fn sendRowsTag(out: Out, r: *c.duckdb_result, tag: []const u8) bool {
    if (timestamptzError(out, r) or longNameError(out, r)) return true;
    if (!sendHeader(out, r)) return false;
    if (!sendRowFrames(out, r)) return false;
    return out.frame('C', tag);
}

pub fn sendRows(out: Out, r: *c.duckdb_result) bool {
    if (timestamptzError(out, r) or longNameError(out, r)) return true;
    var tag_buf: [64]u8 = undefined;
    const tag = std.fmt.bufPrint(&tag_buf, "SELECT {d}", .{c.duckdb_row_count(r)}) catch "SELECT";
    if (!sendHeader(out, r)) return false;
    if (!sendRowFrames(out, r)) return false;
    return out.frame('C', tag);
}

pub fn hasTimestamptz(r: *c.duckdb_result) bool {
    const ncols = c.duckdb_column_count(r);
    var i: c.idx_t = 0;
    while (i < ncols) : (i += 1) {
        if (c.duckdb_column_type(r, i) == c.DUCKDB_TYPE_TIMESTAMP_TZ) return true;
    }
    return false;
}

pub fn sendHeader(out: Out, r: *c.duckdb_result) bool {
    const a = out.a;
    const ncols = c.duckdb_column_count(r);
    var hdr: std.ArrayList(u8) = .empty;
    hdr.appendSlice(a, &std.mem.toBytes(std.mem.nativeToBig(u16, @intCast(ncols)))) catch return false;
    var col: c.idx_t = 0;
    while (col < ncols) : (col += 1) {
        const tn = typeName(c.duckdb_column_type(r, col));
        hdr.append(a, @intCast(tn.len)) catch return false;
        hdr.appendSlice(a, tn) catch return false;
        const name = std.mem.span(c.duckdb_column_name(r, col));
        hdr.appendSlice(a, &std.mem.toBytes(std.mem.nativeToBig(u16, @intCast(name.len)))) catch return false;
        hdr.appendSlice(a, name) catch return false;
    }
    return out.frame('H', hdr.items);
}

pub fn sendRowFrames(out: Out, r: *c.duckdb_result) bool {
    const a = out.a;
    const ncols = c.duckdb_column_count(r);
    const rows = c.duckdb_row_count(r);
    var col: c.idx_t = 0;
    var row: c.idx_t = 0;
    while (row < rows) : (row += 1) {
        var payload: std.ArrayList(u8) = .empty;
        payload.appendSlice(a, &std.mem.toBytes(std.mem.nativeToBig(u16, @intCast(ncols)))) catch return false;
        col = 0;
        while (col < ncols) : (col += 1) {
            if (c.duckdb_value_is_null(r, col, row)) {
                payload.appendSlice(a, &std.mem.toBytes(std.mem.nativeToBig(i32, -1))) catch return false;
                continue;
            }
            const s = c.duckdb_value_varchar(r, col, row);
            if (s == null) return false;
            const span = std.mem.span(s);
            payload.appendSlice(a, &std.mem.toBytes(std.mem.nativeToBig(i32, @intCast(span.len)))) catch return false;
            payload.appendSlice(a, span) catch return false;
            c.duckdb_free(s);
        }
        if (!out.frame('R', payload.items)) return false;
    }
    return true;
}

const stream_flush = 1 << 16;

fn putFrame(batch: *std.ArrayList(u8), a: std.mem.Allocator, kind: u8, payload: []const u8) bool {
    var hdr: [5]u8 = undefined;
    hdr[0] = kind;
    std.mem.writeInt(u32, hdr[1..5], @intCast(payload.len), .big);
    batch.appendSlice(a, &hdr) catch return false;
    batch.appendSlice(a, payload) catch return false;
    return true;
}

pub fn streamRows(buffered: Out, conn: c.duckdb_connection, sql: []const u8) bool {
    const a = buffered.a;
    const z = std.fmt.allocPrintSentinel(a, "{s}", .{sql}, 0) catch return buffered.frame('E', "out of memory");
    var stmt: c.duckdb_prepared_statement = null;
    defer c.duckdb_destroy_prepare(&stmt);
    if (c.duckdb_prepare(conn, z.ptr, &stmt) != c.DuckDBSuccess) return buffered.frame('E', std.mem.span(c.duckdb_prepare_error(stmt)));
    const ncols = c.duckdb_prepared_statement_column_count(stmt);
    var hdr: std.ArrayList(u8) = .empty;
    var wrap: std.ArrayList(u8) = .empty;
    hdr.appendSlice(a, &std.mem.toBytes(std.mem.nativeToBig(u16, @intCast(ncols)))) catch return false;
    wrap.appendSlice(a, "SELECT ") catch return false;
    for (0..ncols) |i| {
        const t = c.duckdb_prepared_statement_column_type(stmt, i);
        if (t == c.DUCKDB_TYPE_TIMESTAMP_TZ) return buffered.frame('E', "TIMESTAMPTZ columns are not supported through the endpoint yet; use epoch_us(column) or CAST to TIMESTAMP");
        const raw = c.duckdb_prepared_statement_column_name(stmt, i);
        defer c.duckdb_free(@constCast(raw));
        const name = std.mem.span(raw);
        if (name.len > std.math.maxInt(u16)) return buffered.frame('E', "column name is longer than 65535 bytes; use an alias for the expression");
        const tn = typeName(t);
        hdr.append(a, @intCast(tn.len)) catch return false;
        hdr.appendSlice(a, tn) catch return false;
        hdr.appendSlice(a, &std.mem.toBytes(std.mem.nativeToBig(u16, @intCast(name.len)))) catch return false;
        hdr.appendSlice(a, name) catch return false;
        wrap.print(a, "{s}CAST(#{d} AS VARCHAR)", .{ if (i > 0) ", " else "", i + 1 }) catch return false;
    }
    wrap.print(a, " FROM ({s}) AS __duck_q", .{sql}) catch return false;
    const zw = std.fmt.allocPrintSentinel(a, "{s}", .{wrap.items}, 0) catch return false;
    var ws: c.duckdb_prepared_statement = null;
    defer c.duckdb_destroy_prepare(&ws);
    if (c.duckdb_prepare(conn, zw.ptr, &ws) != c.DuckDBSuccess) return buffered.frame('E', std.mem.span(c.duckdb_prepare_error(ws)));
    var pend: c.duckdb_pending_result = null;
    defer c.duckdb_destroy_pending(&pend);
    if (c.duckdb_pending_prepared_streaming(ws, &pend) != c.DuckDBSuccess) return buffered.frame('E', std.mem.span(c.duckdb_pending_error(pend)));
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_execute_pending(pend, &r) != c.DuckDBSuccess) return buffered.frame('E', std.mem.span(c.duckdb_result_error(&r)));
    const out = buffered.direct() orelse return false;
    var batch: std.ArrayList(u8) = .empty;
    defer batch.deinit(a);
    var payload: std.ArrayList(u8) = .empty;
    defer payload.deinit(a);
    if (!putFrame(&batch, a, 'H', hdr.items)) return false;
    var total: u64 = 0;
    while (true) {
        var chunk = c.duckdb_fetch_chunk(r);
        if (chunk == null) break;
        defer c.duckdb_destroy_data_chunk(&chunk);
        const n = c.duckdb_data_chunk_get_size(chunk);
        const cols = a.alloc([*c]c.duckdb_string_t, ncols) catch return false;
        const valid = a.alloc([*c]u64, ncols) catch return false;
        for (0..ncols) |i| {
            const v = c.duckdb_data_chunk_get_vector(chunk, i);
            cols[i] = @ptrCast(@alignCast(c.duckdb_vector_get_data(v)));
            valid[i] = c.duckdb_vector_get_validity(v);
        }
        for (0..n) |row| {
            payload.clearRetainingCapacity();
            payload.appendSlice(a, &std.mem.toBytes(std.mem.nativeToBig(u16, @intCast(ncols)))) catch return false;
            for (0..ncols) |i| {
                if (valid[i] != null and !c.duckdb_validity_row_is_valid(valid[i], row)) {
                    payload.appendSlice(a, &std.mem.toBytes(std.mem.nativeToBig(i32, -1))) catch return false;
                    continue;
                }
                const len = c.duckdb_string_t_length(cols[i][row]);
                const ptr = c.duckdb_string_t_data(&cols[i][row]);
                payload.appendSlice(a, &std.mem.toBytes(std.mem.nativeToBig(i32, @intCast(len)))) catch return false;
                payload.appendSlice(a, ptr[0..len]) catch return false;
            }
            if (!putFrame(&batch, a, 'R', payload.items)) return false;
            if (batch.items.len >= stream_flush) {
                if (!writeAll(out.fd, batch.items)) return false;
                batch.clearRetainingCapacity();
            }
        }
        total += n;
    }
    if (c.duckdb_result_error(&r)) |e| {
        if (!writeAll(out.fd, batch.items)) return false;
        return out.frame('E', std.mem.span(e));
    }
    var tag_buf: [64]u8 = undefined;
    if (!putFrame(&batch, a, 'C', std.fmt.bufPrint(&tag_buf, "SELECT {d}", .{total}) catch "SELECT")) return false;
    return writeAll(out.fd, batch.items);
}

// ------------------------------------------------------------------ replay (replica)

/// A session on a replica that replays one primary session's logged frames.
pub const Replay = struct {
    sess: Session,

    pub fn open() ?*Replay {
        const r = gpa.create(Replay) catch return null;
        r.* = .{ .sess = .{ .conn = undefined } };
        if (!partmanager.connectFile(g_db, &r.sess.conn)) {
            gpa.destroy(r);
            return null;
        }
        return r;
    }

    pub const Outcome = struct { err: bool, tag: []const u8, message: []const u8 };

    /// Runs one logged request and reports how it ended. Null when it could not run at all.
    pub fn run(self: *Replay, kind: u8, req: []const u8, a: std.mem.Allocator) ?Outcome {
        if (kind == 'D') {
            _ = exec(-1, &self.sess, kind, req, a);
            return .{ .err = false, .tag = "", .message = "" };
        }
        const cap = runCaptured(&self.sess, kind, req, a) orelse return null;
        var msg: []const u8 = "";
        if (cap.err) {
            var i: usize = 0;
            while (i + 5 <= cap.bytes.len) {
                const len = std.mem.readInt(u32, cap.bytes[i + 1 ..][0..4], .big);
                if (i + 5 + len > cap.bytes.len) break;
                if (cap.bytes[i] == 'E') msg = cap.bytes[i + 5 .. i + 5 + len];
                i += 5 + len;
            }
        }
        return .{ .err = cap.err, .tag = cap.tag, .message = msg };
    }

    pub fn close(self: *Replay) void {
        const sess = &self.sess;
        sess.dropCopy();
        handlers.finishPartTxns(&sess.parts, false);
        if (sess.in_txn) {
            var r: c.duckdb_result = undefined;
            _ = c.duckdb_query(sess.conn, "ROLLBACK", &r);
            c.duckdb_destroy_result(&r);
        }
        if (sess.cap_fd >= 0) _ = c.close(sess.cap_fd);
        c.duckdb_disconnect(&sess.conn);
        handlers.dropPending(&sess.pending_ddl);
        sess.pending_ddl.deinit(gpa);
        gpa.destroy(self);
    }
};
