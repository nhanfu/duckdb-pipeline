//! Replays the primary's log records into a DuckDB file. Mirrors the replica's rules
//! (src/common/replica.zig applyOne): a frame runs as soon as it is read, except a commit
//! intent, which waits for the session's next commit or abort record. Each log session is one
//! DuckDB connection of the same database.
const std = @import("std");
const c = @import("duckc");
const record = @import("record.zig");

const gpa = std.heap.c_allocator;

pub const Error = error{
    OpenFailed,
    ReplayFailed,
    Unresolved,
    InDoubt,
    Unsupported,
    OutOfMemory,
};

/// A record as the replay reads it: header plus decrypted payload.
pub const Entry = struct { h: record.Header, payload: []const u8 };

pub const Replay = struct {
    db: c.duckdb_database,
    owns: bool,
    sessions: std.AutoHashMap(u64, c.duckdb_connection),
    open_txn: std.AutoHashMap(u64, void),

    /// Opens the data file the way the primary does: an in-memory database that attaches the
    /// file with its key. The file is DuckDB-encrypted, so a plain open cannot read it.
    pub fn open(path: []const u8, key_hex: []const u8) Error!Replay {
        const db = try openDb(path, key_hex);
        return .{
            .db = db,
            .owns = true,
            .sessions = std.AutoHashMap(u64, c.duckdb_connection).init(gpa),
            .open_txn = std.AutoHashMap(u64, void).init(gpa),
        };
    }

    /// Replays into a database that another owner opened and keeps: its connections are closed
    /// here, but the database is not.
    pub fn attached(db: c.duckdb_database) Replay {
        return .{
            .db = db,
            .owns = false,
            .sessions = std.AutoHashMap(u64, c.duckdb_connection).init(gpa),
            .open_txn = std.AutoHashMap(u64, void).init(gpa),
        };
    }

    pub fn openDb(path: []const u8, key_hex: []const u8) Error!c.duckdb_database {
        var db: c.duckdb_database = undefined;
        if (c.duckdb_open(":memory:", &db) != c.DuckDBSuccess) return error.OpenFailed;
        errdefer c.duckdb_close(&db);
        const attach = std.fmt.allocPrintSentinel(gpa, "ATTACH '{s}' AS {s} (ENCRYPTION_KEY '{s}')", .{ path, file_alias, key_hex }, 0) catch return error.OutOfMemory;
        defer {
            std.crypto.secureZero(u8, attach);
            gpa.free(attach);
        }
        var conn: c.duckdb_connection = undefined;
        if (c.duckdb_connect(db, &conn) != c.DuckDBSuccess) return error.OpenFailed;
        defer closeConn(conn);
        var r: c.duckdb_result = undefined;
        defer c.duckdb_destroy_result(&r);
        if (c.duckdb_query(conn, attach.ptr, &r) != c.DuckDBSuccess) return error.OpenFailed;
        return db;
    }

    pub const file_alias = "duckfile";

    pub fn closeDb(db: *c.duckdb_database) void {
        c.duckdb_close(db);
    }

    pub fn close(self: *Replay) void {
        var it = self.sessions.valueIterator();
        while (it.next()) |conn| closeConn(conn.*);
        self.sessions.deinit();
        self.open_txn.deinit();
        if (self.owns) c.duckdb_close(&self.db);
    }

    /// True when no session has a transaction open: the database then holds exactly the records
    /// applied so far.
    pub fn quiet(self: *Replay) bool {
        return self.open_txn.count() == 0;
    }

    /// Applies the records in order. `entries` holds the whole batch, so a commit intent can
    /// look ahead to its session's decision.
    pub fn apply(self: *Replay, entries: []const Entry) Error!void {
        for (entries, 0..) |e, i| {
            switch (e.h.kind) {
                .frame => {
                    if (e.h.req != 'Q') return error.Unsupported;
                    const fp = splitFrame(e.payload) orelse return error.ReplayFailed;
                    if (e.h.flags & record.flag_intent != 0) {
                        switch (try self.resolution(entries[i + 1 ..], e.h.session)) {
                            .commit => try self.run(e.h.session, fp.sql),
                            .abort => try self.run(e.h.session, "ROLLBACK"),
                            .in_doubt => return error.InDoubt,
                        }
                        _ = self.open_txn.remove(e.h.session);
                    } else {
                        try self.run(e.h.session, fp.sql);
                        if (startsWithWord(fp.sql, "BEGIN") or startsWithWord(fp.sql, "START")) {
                            self.open_txn.put(e.h.session, {}) catch return error.OutOfMemory;
                        } else if (startsWithWord(fp.sql, "COMMIT") or startsWithWord(fp.sql, "END") or startsWithWord(fp.sql, "ROLLBACK")) {
                            _ = self.open_txn.remove(e.h.session);
                        }
                    }
                },
                .commit, .abort => {},
                .close => {
                    self.closeSession(e.h.session);
                    _ = self.open_txn.remove(e.h.session);
                },
                .restart => {
                    self.closeAll();
                    self.open_txn.clearRetainingCapacity();
                },
                .in_doubt => return error.InDoubt,
                .epoch => return error.Unsupported,
                _ => return error.Unsupported,
            }
        }
    }

    const Decision = enum { commit, abort, in_doubt };

    /// The decision for a commit intent of `session`: the next commit or abort record of that
    /// session. A restart or an in-doubt record means the outcome is unknown.
    fn resolution(self: *Replay, rest: []const Entry, session: u64) Error!Decision {
        _ = self;
        for (rest) |e| {
            switch (e.h.kind) {
                .restart, .in_doubt => return .in_doubt,
                .epoch => return error.Unsupported,
                .commit => if (e.h.session == session) return .commit,
                .abort => if (e.h.session == session) return .abort,
                else => {},
            }
        }
        return error.Unresolved;
    }

    fn connFor(self: *Replay, session: u64) Error!c.duckdb_connection {
        if (self.sessions.get(session)) |conn| return conn;
        var conn: c.duckdb_connection = undefined;
        if (c.duckdb_connect(self.db, &conn) != c.DuckDBSuccess) return error.ReplayFailed;
        self.sessions.put(session, conn) catch return error.OutOfMemory;
        try self.exec(conn, "USE " ++ file_alias);
        return conn;
    }

    fn run(self: *Replay, session: u64, sql: []const u8) Error!void {
        const conn = try self.connFor(session);
        try self.exec(conn, sql);
    }

    fn exec(self: *Replay, conn: c.duckdb_connection, sql: []const u8) Error!void {
        _ = self;
        const z = gpa.allocSentinel(u8, sql.len, 0) catch return error.OutOfMemory;
        defer gpa.free(z);
        @memcpy(z[0..sql.len], sql);
        var r: c.duckdb_result = undefined;
        defer c.duckdb_destroy_result(&r);
        if (c.duckdb_query(conn, z.ptr, &r) != c.DuckDBSuccess) return error.ReplayFailed;
    }

    fn closeSession(self: *Replay, session: u64) void {
        if (self.sessions.fetchRemove(session)) |kv| closeConn(kv.value);
    }

    fn closeAll(self: *Replay) void {
        self.open_txn.clearRetainingCapacity();
        var it = self.sessions.valueIterator();
        while (it.next()) |conn| closeConn(conn.*);
        self.sessions.clearRetainingCapacity();
    }

    fn closeConn(conn: c.duckdb_connection) void {
        var r: c.duckdb_result = undefined;
        _ = c.duckdb_query(conn, "ROLLBACK", &r);
        c.duckdb_destroy_result(&r);
        var cn = conn;
        c.duckdb_disconnect(&cn);
    }
};

fn startsWithWord(sql: []const u8, word: []const u8) bool {
    const s = std.mem.trimStart(u8, sql, " \t\r\n");
    if (s.len < word.len) return false;
    if (!std.ascii.eqlIgnoreCase(s[0..word.len], word)) return false;
    return s.len == word.len or !std.ascii.isAlphanumeric(s[word.len]);
}

test "startsWithWord matches a whole first word" {
    try std.testing.expect(startsWithWord("  begin", "BEGIN"));
    try std.testing.expect(startsWithWord("COMMIT;", "COMMIT"));
    try std.testing.expect(!startsWithWord("BEGINNING", "BEGIN"));
}

/// A frame payload: a 2-byte tag length, the tag, then the request text. The request kind is
/// the frame header's req byte.
pub const FrameParts = struct { tag: []const u8, sql: []const u8 };

pub fn splitFrame(p: []const u8) ?FrameParts {
    if (p.len < 2) return null;
    const n = std.mem.readInt(u16, p[0..2], .little);
    if (p.len < 2 + n) return null;
    return .{ .tag = p[2 .. 2 + n], .sql = p[2 + n ..] };
}

test "splitFrame reads the tag and the request text" {
    const payload = [_]u8{ 2, 0, 'a', 'b', 'S', 'E', 'L' };
    const f = splitFrame(&payload).?;
    try std.testing.expectEqualStrings("ab", f.tag);
    try std.testing.expectEqualStrings("SEL", f.sql);
}

/// How many entries can be applied now: everything before the first commit intent whose
/// decision is not in `entries` yet. The rest waits for the next batch.
pub fn safeCut(entries: []const Entry) usize {
    for (entries, 0..) |e, i| {
        if (e.h.kind != .frame or e.h.flags & record.flag_intent == 0) continue;
        var decided = false;
        for (entries[i + 1 ..]) |f| {
            switch (f.h.kind) {
                .restart, .in_doubt, .epoch => {
                    decided = true;
                    break;
                },
                .commit, .abort => if (f.h.session == e.h.session) {
                    decided = true;
                    break;
                },
                else => {},
            }
        }
        if (!decided) return i;
    }
    return entries.len;
}

test "safeCut holds back a commit intent until its decision arrives" {
    const intent: Entry = .{ .h = .{ .kind = .frame, .flags = record.flag_intent, .req = 'Q', .len = 0, .gen = 1, .session = 3, .lsn = 0 }, .payload = "" };
    const commit: Entry = .{ .h = .{ .kind = .commit, .flags = 0, .req = 0, .len = 0, .gen = 1, .session = 3, .lsn = 0 }, .payload = "" };
    const other: Entry = .{ .h = .{ .kind = .frame, .flags = 0, .req = 'Q', .len = 0, .gen = 1, .session = 4, .lsn = 0 }, .payload = "" };
    try std.testing.expectEqual(@as(usize, 1), safeCut(&.{ other, intent }));
    try std.testing.expectEqual(@as(usize, 3), safeCut(&.{ other, intent, commit }));
}

fn scalarText(db: c.duckdb_database, sql: [:0]const u8, a: std.mem.Allocator) ![]u8 {
    var conn: c.duckdb_connection = undefined;
    if (c.duckdb_connect(db, &conn) != c.DuckDBSuccess) return error.ReplayFailed;
    defer c.duckdb_disconnect(&conn);
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, sql.ptr, &r) != c.DuckDBSuccess) return error.ReplayFailed;
    const v = c.duckdb_value_varchar(&r, 0, 0);
    defer c.duckdb_free(v);
    return a.dupe(u8, std.mem.span(v));
}

test "replays a real primary's log segment into DuckDB" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();

    const seg = @embedFile("fixtures/primary-kv.seg");
    const key_hex = "0201693a7fb2bd489646bb4714306fc4f0d902d8aef85aa5706cb0782ccd5fbc";
    const key = record.deriveKey(key_hex).?;
    var plain: std.ArrayList(u8) = .empty;
    defer plain.deinit(a);
    var entries: std.ArrayList(Entry) = .empty;
    var off: usize = 0;
    while (off < seg.len) {
        const d = record.decode(seg[off..], off, key, &plain, a) orelse return error.TestUnexpectedResult;
        try entries.append(aa, .{ .h = d.h, .payload = try aa.dupe(u8, d.payload) });
        off += @intCast(d.h.size());
    }

    const path = "node-replay-test.duckdb";
    _ = std.c.unlink(path);
    var rp = try Replay.open(path, key_hex);
    defer {
        rp.close();
        _ = std.c.unlink(path);
    }
    try rp.apply(entries.items);

    const n = try scalarText(rp.db, "SELECT count(*) FROM duckfile.kv", aa);
    try std.testing.expectEqualStrings("2000", n);
    const v = try scalarText(rp.db, "SELECT v FROM duckfile.kv WHERE k = 1500", aa);
    try std.testing.expectEqualStrings("b1500", v);
}
