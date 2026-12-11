const std = @import("std");
const c = @import("c");
const pm = @import("../common/partmanager.zig");
const pgo = @import("../common/pgoutput.zig");
const partsink = @import("partsink.zig");

const gpa = pm.gpa;
const Kind = pm.Kind;

pub const function_name = "duck_copy_feed";

pub const Column = struct { name: []const u8, kind: Kind };

pub const Batch = struct { rows: usize, values: []const pgo.Value };

pub const Error = error{ Feed, OutOfMemory };

var g_seq = std.atomic.Value(u64).init(1);
var g_mu: c.pthread_mutex_t = std.mem.zeroes(c.pthread_mutex_t);
var g_feeds: std.AutoHashMapUnmanaged(u64, *Feed) = .empty;

pub fn register(conn: c.duckdb_connection) bool {
    var f = c.duckdb_create_table_function();
    defer c.duckdb_destroy_table_function(&f);
    c.duckdb_table_function_set_name(f, function_name);
    var ty = c.duckdb_create_logical_type(c.DUCKDB_TYPE_BIGINT);
    defer c.duckdb_destroy_logical_type(&ty);
    c.duckdb_table_function_add_parameter(f, ty);
    c.duckdb_table_function_set_bind(f, feedBind);
    c.duckdb_table_function_set_init(f, feedInit);
    c.duckdb_table_function_set_function(f, feedNext);
    return c.duckdb_register_table_function(conn, f) == c.DuckDBSuccess;
}

pub const Feed = struct {
    id: u64,
    conn: c.duckdb_connection = null,
    sql: ?[:0]u8 = null,
    cols: []Column,
    vecs: []c.duckdb_vector,
    cap: usize,
    mu: c.pthread_mutex_t = undefined,
    cv: c.pthread_cond_t = undefined,
    thread: c.pthread_t = undefined,
    running: bool = false,
    out: c.duckdb_data_chunk = null,
    out_rows: usize = 0,
    ready: bool = false,
    ended: bool = false,
    aborted: bool = false,
    finished: bool = false,
    failed: bool = false,
    err: ?[]u8 = null,
    rows: u64 = 0,

    pub fn create(cols: []const Column) Error!*Feed {
        const self = try gpa.create(Feed);
        errdefer gpa.destroy(self);
        const owned = try gpa.alloc(Column, cols.len);
        errdefer gpa.free(owned);
        var named: usize = 0;
        errdefer for (owned[0..named]) |o| gpa.free(o.name);
        for (cols, owned) |col, *o| {
            o.* = .{ .name = try gpa.dupe(u8, col.name), .kind = col.kind };
            named += 1;
        }
        const vecs = try gpa.alloc(c.duckdb_vector, cols.len);
        errdefer gpa.free(vecs);
        self.* = .{ .id = g_seq.fetchAdd(1, .monotonic), .cols = owned, .vecs = vecs, .cap = @intCast(c.duckdb_vector_size()) };
        _ = c.pthread_mutex_init(&self.mu, null);
        _ = c.pthread_cond_init(&self.cv, null);
        _ = c.pthread_mutex_lock(&g_mu);
        defer _ = c.pthread_mutex_unlock(&g_mu);
        g_feeds.put(gpa, self.id, self) catch {
            _ = c.pthread_cond_destroy(&self.cv);
            _ = c.pthread_mutex_destroy(&self.mu);
            return error.OutOfMemory;
        };
        return self;
    }

    pub fn source(self: *const Feed, buf: []u8) []const u8 {
        return std.fmt.bufPrint(buf, function_name ++ "({d})", .{self.id}) catch unreachable;
    }

    pub fn run(self: *Feed, conn: c.duckdb_connection, sql: []const u8) Error!void {
        self.sql = try std.fmt.allocPrintSentinel(gpa, "{s}", .{sql}, 0);
        self.conn = conn;
        if (c.pthread_create(&self.thread, null, worker, self) != 0) return error.Feed;
        self.running = true;
    }

    pub fn appendBatch(self: *Feed, batch: Batch) Error!void {
        const n = self.cols.len;
        if (batch.values.len != batch.rows * n) return error.Feed;
        _ = c.pthread_mutex_lock(&self.mu);
        defer _ = c.pthread_mutex_unlock(&self.mu);
        var r: usize = 0;
        while (r < batch.rows) {
            while (self.out == null and !self.finished) _ = c.pthread_cond_wait(&self.cv, &self.mu);
            if (self.out == null) return error.Feed;
            if (self.out_rows == 0) {
                for (self.vecs, 0..) |*v, i| {
                    v.* = c.duckdb_data_chunk_get_vector(self.out, @intCast(i));
                    c.duckdb_vector_ensure_validity_writable(v.*);
                }
            }
            const row = batch.values[r * n .. (r + 1) * n];
            for (row, self.vecs, self.cols) |v, vec, col| partsink.writeCell(vec, col.kind, self.out_rows, v);
            self.out_rows += 1;
            self.rows += 1;
            r += 1;
            if (self.out_rows == self.cap) self.handBack();
        }
    }

    fn handBack(self: *Feed) void {
        c.duckdb_data_chunk_set_size(self.out, @intCast(self.out_rows));
        self.out = null;
        self.out_rows = 0;
        self.ready = true;
        _ = c.pthread_cond_broadcast(&self.cv);
    }

    fn finish(self: *Feed, abort: bool) void {
        if (!self.running) return;
        _ = c.pthread_mutex_lock(&self.mu);
        if (self.out != null) {
            if (abort) self.out_rows = 0;
            self.handBack();
        }
        self.ended = true;
        self.aborted = abort;
        _ = c.pthread_cond_broadcast(&self.cv);
        _ = c.pthread_mutex_unlock(&self.mu);
        _ = c.pthread_join(self.thread, null);
        self.running = false;
    }

    pub fn close(self: *Feed) Error!void {
        self.finish(false);
        if (self.failed) return error.Feed;
    }

    pub fn errorText(self: *const Feed) []const u8 {
        return self.err orelse "the COPY stream into DuckDB failed";
    }

    pub fn destroy(self: *Feed) void {
        self.finish(true);
        _ = c.pthread_mutex_lock(&g_mu);
        _ = g_feeds.remove(self.id);
        _ = c.pthread_mutex_unlock(&g_mu);
        _ = c.pthread_cond_destroy(&self.cv);
        _ = c.pthread_mutex_destroy(&self.mu);
        if (self.err) |e| gpa.free(e);
        if (self.sql) |s| gpa.free(s);
        for (self.cols) |col| gpa.free(col.name);
        gpa.free(self.cols);
        gpa.free(self.vecs);
        gpa.destroy(self);
    }
};

fn lookup(id: u64) ?*Feed {
    _ = c.pthread_mutex_lock(&g_mu);
    defer _ = c.pthread_mutex_unlock(&g_mu);
    return g_feeds.get(id);
}

fn feedBind(info: c.duckdb_bind_info) callconv(.c) void {
    var v = c.duckdb_bind_get_parameter(info, 0);
    defer c.duckdb_destroy_value(&v);
    const id: u64 = @bitCast(c.duckdb_get_int64(v));
    const self = lookup(id) orelse {
        c.duckdb_bind_set_error(info, "no COPY stream with this id is open");
        return;
    };
    for (self.cols) |col| {
        var ty = c.duckdb_create_logical_type(partsink.duckId(col.kind));
        defer c.duckdb_destroy_logical_type(&ty);
        const name = std.fmt.allocPrintSentinel(gpa, "{s}", .{col.name}, 0) catch {
            c.duckdb_bind_set_error(info, "out of memory");
            return;
        };
        defer gpa.free(name);
        c.duckdb_bind_add_result_column(info, name.ptr, ty);
    }
    c.duckdb_bind_set_bind_data(info, self, null);
}

fn feedInit(info: c.duckdb_init_info) callconv(.c) void {
    _ = info;
}

fn feedNext(info: c.duckdb_function_info, output: c.duckdb_data_chunk) callconv(.c) void {
    const self: *Feed = @ptrCast(@alignCast(c.duckdb_function_get_bind_data(info).?));
    _ = c.pthread_mutex_lock(&self.mu);
    defer _ = c.pthread_mutex_unlock(&self.mu);
    if (!self.ended) {
        self.out = output;
        self.out_rows = 0;
        self.ready = false;
        _ = c.pthread_cond_broadcast(&self.cv);
        while (!self.ready and !self.ended) _ = c.pthread_cond_wait(&self.cv, &self.mu);
        if (self.ready) {
            self.ready = false;
            if (!self.aborted) return;
        }
        self.out = null;
    }
    c.duckdb_data_chunk_set_size(output, 0);
    if (self.aborted) c.duckdb_function_set_error(info, "the COPY stream was aborted");
}

fn worker(arg: ?*anyopaque) callconv(.c) ?*anyopaque {
    const self: *Feed = @ptrCast(@alignCast(arg.?));
    var r: c.duckdb_result = undefined;
    const ok = c.duckdb_query(self.conn, self.sql.?.ptr, &r) == c.DuckDBSuccess;
    _ = c.pthread_mutex_lock(&self.mu);
    if (!ok) {
        self.failed = true;
        const e = c.duckdb_result_error(&r);
        if (e != null) self.err = gpa.dupe(u8, std.mem.span(e)) catch null;
    }
    c.duckdb_destroy_result(&r);
    self.finished = true;
    _ = c.pthread_cond_broadcast(&self.cv);
    _ = c.pthread_mutex_unlock(&self.mu);
    return null;
}
