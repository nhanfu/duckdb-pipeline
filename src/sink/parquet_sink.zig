const std = @import("std");
const c = @import("c");
const pm = @import("../common/partmanager.zig");
const row_feed = @import("row_feed.zig");
const os = @import("../common/os.zig");

const gpa = pm.gpa;

pub const row_group_rows: usize = 10000;
const sink_memory_limit = "128MB";
const sink_threads = "1";
const file_prefix = "duck_copy_";

pub const Column = row_feed.Column;
pub const Batch = row_feed.Batch;
pub const Error = row_feed.Error;

var g_seq = std.atomic.Value(u64).init(0);

pub const ParquetSink = struct {
    db: c.duckdb_database = null,
    conn: c.duckdb_connection = null,
    path: [:0]u8,
    lock_fd: c_int = -1,
    feed: ?*row_feed.Feed = null,
    rows: u64 = 0,

    pub fn open(dir: []const u8, cols: []const Column) Error!*ParquetSink {
        const self = try gpa.create(ParquetSink);
        self.* = .{ .path = std.fmt.allocPrintSentinel(gpa, "{s}/" ++ file_prefix ++ "{d}_{d}.parquet", .{ dir, os.getpid(), g_seq.fetchAdd(1, .monotonic) }, 0) catch {
            gpa.destroy(self);
            return error.OutOfMemory;
        } };
        errdefer self.destroy();
        self.lock_fd = os.openLockFile(self.path.ptr, true);
        if (self.lock_fd < 0) return error.Feed;
        if (!os.tryLockExclusive(self.lock_fd)) return error.Feed;
        if (!pm.openDuck(":memory:", sink_memory_limit, sink_threads, false, &self.db)) return error.Feed;
        if (c.duckdb_connect(self.db, &self.conn) != c.DuckDBSuccess) return error.Feed;
        if (!row_feed.register(self.conn)) return error.Feed;
        const feed = try row_feed.Feed.create(cols);
        self.feed = feed;
        var src_buf: [64]u8 = undefined;
        const esc = try std.mem.replaceOwned(u8, gpa, self.path, "'", "''");
        defer gpa.free(esc);
        const sql = try std.fmt.allocPrint(gpa, "COPY (SELECT * FROM {s}) TO '{s}' (FORMAT parquet, ROW_GROUP_SIZE {d}, USE_TMP_FILE false{s})", .{ feed.source(&src_buf), esc, row_group_rows, pm.parquetWriteOpts() });
        defer gpa.free(sql);
        try feed.run(self.conn, sql);
        return self;
    }

    pub fn appendBatch(self: *ParquetSink, batch: Batch) Error!void {
        const feed = self.feed orelse return error.Feed;
        try feed.appendBatch(batch);
        self.rows = feed.rows;
    }

    pub fn close(self: *ParquetSink) Error![:0]const u8 {
        const feed = self.feed orelse return error.Feed;
        try feed.close();
        self.rows = feed.rows;
        return self.path;
    }

    pub fn errorText(self: *const ParquetSink) []const u8 {
        const feed = self.feed orelse return "cannot write the temporary parquet file";
        return feed.err orelse "cannot write the temporary parquet file";
    }

    pub fn destroy(self: *ParquetSink) void {
        if (self.feed) |f| f.destroy();
        if (self.conn != null) c.duckdb_disconnect(&self.conn);
        if (self.db != null) c.duckdb_close(&self.db);
        if (os.windows and self.lock_fd >= 0) {
            os.closeFd(self.lock_fd);
            self.lock_fd = -1;
        }
        _ = os.unlink(self.path.ptr);
        if (self.lock_fd >= 0) os.closeFd(self.lock_fd);
        gpa.free(self.path);
        gpa.destroy(self);
    }
};

fn leftoverName(name: []const u8) bool {
    if (!std.mem.startsWith(u8, name, file_prefix)) return false;
    return std.mem.endsWith(u8, name, ".parquet") or std.mem.endsWith(u8, name, ".csv");
}

fn inUse(path: [:0]const u8) bool {
    const fd = os.openLockFile(path.ptr, false);
    if (fd < 0) return false;
    defer os.closeFd(fd);
    return !os.tryLockExclusive(fd);
}

pub fn removeLeftovers(dir: []const u8) usize {
    const zdir = std.fmt.allocPrintSentinel(gpa, "{s}", .{dir}, 0) catch return 0;
    defer gpa.free(zdir);
    const d = c.opendir(zdir.ptr) orelse return 0;
    defer _ = c.closedir(d);
    var removed: usize = 0;
    while (c.readdir(d)) |ent| {
        const name = std.mem.sliceTo(&ent.*.d_name, 0);
        if (!leftoverName(name)) continue;
        const full = std.fmt.allocPrintSentinel(gpa, "{s}/{s}", .{ dir, name }, 0) catch continue;
        defer gpa.free(full);
        if (inUse(full)) continue;
        if (os.unlink(full.ptr) == 0) removed += 1;
    }
    return removed;
}
