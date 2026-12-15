//! Replication settings, request classification and the determinism guard used by the SQL
//! endpoint when the duck log is on.
const std = @import("std");
const sqllex = @import("sqllex.zig");

pub const Settings = struct {
    /// Write every change made through the SQL endpoint to the duck log.
    log: bool = false,
    /// Size the log is trimmed to (whole segments are removed).
    keep_bytes: u64 = 50 * 1024 * 1024 * 1024,
    /// How long a write transaction waits for the per-database write lock.
    lock_timeout_ms: u32 = 60_000,
    /// Replicas that must have a commit in their own log before the commit is answered.
    sync_replicas: u32 = 1,
    /// How long a commit waits for those replicas before it answers with a warning
    /// (0: no limit).
    sync_timeout_ms: u32 = 10_000,
    /// Wait like Postgres's synchronous_standby_names: a commit waits for `sync_replicas`
    /// replicas whether or not they are connected, until they confirm it, the number is
    /// lowered (`sync_replicas_now`) or the server stops. Off: only live replicas count.
    sync_strict: bool = false,
    /// This server is a hot standby: the worker replays the primary's log instead of streaming.
    standby: bool = false,
    /// libpq connection string to the primary (standby only).
    primary_conninfo: []const u8 = "",
    /// libpq connection string of the node the standby reads the log from (a relay). Empty: the primary.
    log_source_conninfo: []const u8 = "",
    max_replicas: u32 = 32,
    /// Segment size of the log files.
    seg_size: u64 = 64 * 1024 * 1024,
};

pub var settings: Settings = .{};

/// Test hook (DUCK_TEST_LOG_SEGMENT): small log segments, kept at two of them, so that tests can
/// make the log drop old segments quickly. Called by the primary and by a replica.
pub fn applyLogSegmentEnv() void {
    if (std.c.getenv("DUCK_TEST_LOG_SEGMENT")) |v| {
        settings.seg_size = std.fmt.parseInt(u64, std.mem.span(v), 10) catch settings.seg_size;
        settings.keep_bytes = 2 * settings.seg_size;
    }
}

/// Set by the extension: 1 while the server is a hot standby, 0 once it is promoted.
pub var in_recovery: ?*const fn () callconv(.c) c_int = null;

/// Set by the extension: the current duckpg.sync_replicas (it changes on a configuration
/// reload), and whether the server is stopping.
pub var sync_replicas_now: ?*const fn () callconv(.c) c_int = null;
pub var should_stop: ?*const fn () callconv(.c) c_int = null;

/// Replicas a commit waits for now.
pub fn syncWant() u32 {
    const f = sync_replicas_now orelse return settings.sync_replicas;
    return @intCast(@max(f(), 0));
}

pub fn stopping() bool {
    const f = should_stop orelse return false;
    return f() != 0;
}

pub const Class = enum { read, write, begin, commit, rollback };

fn sym(t: sqllex.Tok, s: []const u8) bool {
    return !t.word and !t.quoted and std.mem.eql(u8, t.text, s);
}

/// Sorts one SQL statement into read, write or transaction control. Anything that is not
/// clearly a read counts as a write, so it is logged and replayed.
pub fn classify(sql: []const u8) Class {
    return classifyAs(sql, true);
}

/// True when the statement changes no data and no catalog: a read, or a read that only takes
/// sequence values (SELECT nextval('s')). DuckDB writes a sequence's counter to its WAL only
/// when a transaction that changed something used it, so a transaction made of such
/// statements leaves the counter in memory only.
pub fn pureRead(sql: []const u8) bool {
    return classifyAs(sql, false) == .read;
}

fn classifyAs(sql: []const u8, seq_writes: bool) Class {
    var lx: sqllex.Lexer = .{ .sql = sql };
    var first: ?sqllex.Tok = null;
    var second: ?sqllex.Tok = null;
    var writes = false;
    var seq_fn = false;
    var prev: ?sqllex.Tok = null;
    while (lx.next()) |t| {
        if (first == null) {
            if (sym(t, "(")) continue;
            first = t;
        } else if (second == null) second = t;
        if (sqllex.kw(t, "INSERT") or sqllex.kw(t, "UPDATE") or sqllex.kw(t, "DELETE") or sqllex.kw(t, "MERGE")) writes = true;
        if (sym(t, "(")) if (prev) |p| {
            if (sqllex.kw(p, "nextval") or sqllex.kw(p, "setval")) seq_fn = true;
        };
        prev = t;
    }
    const f = first orelse return .read;
    if (sqllex.kw(f, "BEGIN") or sqllex.kw(f, "START")) return .begin;
    if (sqllex.kw(f, "COMMIT") or sqllex.kw(f, "END")) return .commit;
    if (sqllex.kw(f, "ROLLBACK") or sqllex.kw(f, "ABORT")) return .rollback;
    if (sqllex.kw(f, "EXPLAIN")) {
        if (second) |s| if (sqllex.kw(s, "ANALYZE") or sqllex.kw(s, "ANALYSE")) return .write;
        return .read;
    }
    const reads = [_][]const u8{ "SELECT", "FROM", "VALUES", "TABLE", "SHOW", "DESCRIBE", "SUMMARIZE" };
    const seq = seq_fn and seq_writes;
    for (reads) |r| if (sqllex.kw(f, r)) return if (seq) .write else .read;
    if (sqllex.kw(f, "WITH")) return if (writes or seq) .write else .read;
    return .write;
}

/// Functions whose result differs between the primary and a replica that replays the same
/// statement later. A write that calls one would leave the replica with other data.
const volatile_fns = [_][]const u8{
    "now",                  "current_timestamp", "current_date",          "current_time",
    "localtime",            "localtimestamp",    "today",                 "get_current_timestamp",
    "get_current_time",     "transaction_timestamp", "random",            "setseed",
    "gen_random_uuid",      "uuid",              "uuidv4",                "uuidv7",
    "current_localtimestamp", "epoch_ms_now",
};

/// The keywords that read the clock without parentheses.
const volatile_kws = [_][]const u8{ "current_timestamp", "current_date", "current_time", "localtime", "localtimestamp" };

/// Returns the name of a function that would make a write differ on a replica, or null.
pub fn nondeterministic(sql: []const u8) ?[]const u8 {
    var lx: sqllex.Lexer = .{ .sql = sql };
    var prev: ?sqllex.Tok = null;
    while (lx.next()) |t| {
        if (t.word and !t.quoted) {
            for (volatile_kws) |k| if (sqllex.kw(t, k)) return k;
        }
        if (sym(t, "(")) if (prev) |p| if (p.word and !p.quoted) {
            for (volatile_fns) |f| if (sqllex.kw(p, f)) return f;
        };
        prev = t;
    }
    return null;
}

pub fn writesRows(sql: []const u8) bool {
    var lx: sqllex.Lexer = .{ .sql = sql };
    while (lx.next()) |t| {
        if (sym(t, "(")) continue;
        if (!t.word) return false;
        const dml = [_][]const u8{ "INSERT", "UPDATE", "DELETE", "MERGE", "COPY", "WITH" };
        for (dml) |k| if (sqllex.kw(t, k)) return true;
        return false;
    }
    return false;
}

test "writesRows" {
    const T = std.testing;
    try T.expect(writesRows("INSERT INTO ev VALUES (1)"));
    try T.expect(writesRows("(WITH x AS (SELECT 1) INSERT INTO ev SELECT * FROM x)"));
    try T.expect(writesRows("COPY ev FROM 'x.csv'"));
    try T.expect(!writesRows("ALTER TABLE ev ALTER COLUMN ts DROP DEFAULT"));
    try T.expect(!writesRows("SELECT * FROM ev"));
}

pub fn mentions(sql: []const u8, table: []const u8) bool {
    var lx: sqllex.Lexer = .{ .sql = sql };
    while (lx.next()) |t| {
        if (!t.word) continue;
        if (std.ascii.eqlIgnoreCase(t.text, table)) return true;
    }
    return false;
}

test "mentions" {
    const T = std.testing;
    try T.expect(mentions("INSERT INTO ev(k) VALUES (1)", "ev"));
    try T.expect(mentions("INSERT INTO main.ev VALUES (1)", "ev"));
    try T.expect(mentions("INSERT INTO \"EV\" VALUES (1)", "ev"));
    try T.expect(!mentions("INSERT INTO evx VALUES (1)", "ev"));
    try T.expect(!mentions("INSERT INTO t VALUES ('ev')", "ev"));
}

test "classify" {
    const T = std.testing;
    try T.expectEqual(Class.read, classify("SELECT * FROM t"));
    try T.expectEqual(Class.read, classify("(SELECT 1)"));
    try T.expectEqual(Class.write, classify("SELECT nextval('s')"));
    try T.expectEqual(Class.write, classify("INSERT INTO t VALUES (1)"));
    try T.expectEqual(Class.write, classify("WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x"));
    try T.expectEqual(Class.read, classify("WITH x AS (SELECT 1) SELECT * FROM x"));
    try T.expectEqual(Class.write, classify("EXPLAIN ANALYZE DELETE FROM t"));
    try T.expectEqual(Class.read, classify("explain select 1"));
    try T.expectEqual(Class.begin, classify("begin transaction"));
    try T.expectEqual(Class.write, classify("CREATE TABLE t(a int)"));
    try T.expectEqual(Class.write, classify("PRAGMA foo"));
    try T.expectEqual(Class.read, classify("SELECT 'insert into x'"));
}

test "pureRead" {
    const T = std.testing;
    try T.expect(pureRead("SELECT nextval('s')"));
    try T.expect(pureRead("WITH x AS (SELECT nextval('s') AS v) SELECT v FROM x"));
    try T.expect(!pureRead("INSERT INTO t VALUES (nextval('s'))"));
    try T.expect(!pureRead("COMMENT ON SEQUENCE s IS NULL"));
    try T.expect(!pureRead("BEGIN"));
}

test "nondeterministic" {
    const T = std.testing;
    try T.expectEqualStrings("now", nondeterministic("INSERT INTO t VALUES (now())").?);
    try T.expectEqualStrings("current_timestamp", nondeterministic("UPDATE t SET a = current_timestamp").?);
    try T.expectEqual(@as(?[]const u8, null), nondeterministic("INSERT INTO t VALUES ('now()')"));
    try T.expectEqual(@as(?[]const u8, null), nondeterministic("INSERT INTO t(now) VALUES (1)"));
    try T.expectEqualStrings("random", nondeterministic("insert into t select random()").?);
}
