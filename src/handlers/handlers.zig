const std = @import("std");
const c = @import("c");
const dblock = @import("../common/dblock.zig");
const partmanager = @import("../common/partmanager.zig");
const sqlendpoint = @import("../common/sqlendpoint.zig");
const replicator = @import("replicator.zig");
const partread = @import("partread.zig");
const duckonly_writer = @import("duckonly_writer.zig");
const partition_dml = @import("partition_dml.zig");
const copy_in = @import("copy_in.zig");
const partbounds = @import("partbounds.zig");

pub const Config = replicator.Config;
pub const Pending = duckonly_writer.Pending;
pub const flushPending = duckonly_writer.flushPending;
pub const dropPending = duckonly_writer.dropPending;
pub const PartTxns = duckonly_writer.PartTxns;
pub const partTxnError = duckonly_writer.partTxnError;
pub const finishPartTxns = duckonly_writer.finishPartTxns;
pub const afterDdl = duckonly_writer.afterDdl;

pub const CopyIn = copy_in.CopyIn;
pub const copyData = copy_in.data;
pub const copyAbort = copy_in.abort;

pub fn copyBegin(fd: c_int, conn: c.duckdb_connection, payload: []const u8, a: std.mem.Allocator) ?*CopyIn {
    const parts = partbounds.split(payload);
    return copy_in.begin(.{ .fd = fd, .a = a }, conn, parts.rest, parts.desc);
}

pub fn copyEnd(fd: c_int, conn: c.duckdb_connection, cp: *CopyIn, a: std.mem.Allocator, in_txn: bool, parts: *PartTxns) bool {
    return copy_in.end(.{ .fd = fd, .a = a }, conn, cp, a, if (in_txn) parts else null);
}

pub fn run(cfg: Config) !void {
    return replicator.run(cfg);
}

pub const splitDesc = partbounds.split;
pub const dropLeafFile = partread.dropLeafFile;
pub const checkDefault = partread.checkDefault;

pub fn serve(fd: c_int, conn: c.duckdb_connection, sql: []const u8, desc: ?[]const u8, a: std.mem.Allocator, in_txn: bool, parts: *PartTxns) ?bool {
    var buf: std.ArrayList(u8) = .empty;
    const out: sqlendpoint.Out = .{ .fd = fd, .buf = &buf, .a = a };
    const seen = partmanager.g_ctx orelse return null;
    if (desc == null and !partread.mentions(seen, sql)) return null;
    dblock.lock();
    const handled = blk: {
        const ctx = partmanager.g_ctx orelse break :blk false;
        if (desc == null and !partread.mentions(ctx, sql)) break :blk false;
        break :blk route(.{ .out = out, .conn = conn, .sql = sql, .desc = desc, .a = a, .in_txn = in_txn, .ctx = ctx, .parts = parts });
    };
    dblock.unlock();
    if (!handled) return null;
    return sqlendpoint.writeAll(fd, buf.items);
}

fn route(req: sqlendpoint.Request) bool {
    const w = sqlendpoint.firstWord(req.sql);
    if (req.desc == null and !sqlendpoint.anyOf(w, &.{ "CREATE", "ALTER", "DROP", "COMMENT", "DESCRIBE", "SHOW", "PRAGMA", "SUMMARIZE" })) {
        if (partread.declaredTable(req.ctx, req.conn, req.sql, req.a)) |name| return partread.rejectFmt(req.out, "table {s} is partitioned in Postgres; read and write it through Postgres so that its partition bounds apply", .{name});
    }
    if (std.ascii.eqlIgnoreCase(w, "INSERT")) return duckonly_writer.handle(req);
    if (sqlendpoint.anyOf(w, &.{ "UPDATE", "DELETE" })) return partition_dml.handle(req, w);
    if (sqlendpoint.anyOf(w, &.{ "MERGE", "COPY", "TRUNCATE" })) {
        if (!partread.refsPartition(req.ctx, req.sql)) return false;
        return partread.reject(req.out, "partition: MERGE, COPY and TRUNCATE are not supported on partition tables; use INSERT, or UPDATE/DELETE with WHERE <key> = constant");
    }
    return partread.read(req, w);
}
