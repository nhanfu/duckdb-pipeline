const std = @import("std");
const c = @import("c");
const dblock = @import("../common/dblock.zig");
const partmanager = @import("../common/partmanager.zig");
const sqlendpoint = @import("../common/sqlendpoint.zig");
const replicator = @import("replicator.zig");
const partread = @import("partread.zig");
const duckonly_writer = @import("duckonly_writer.zig");

pub const Config = replicator.Config;
pub const Pending = duckonly_writer.Pending;
pub const flushPending = duckonly_writer.flushPending;
pub const dropPending = duckonly_writer.dropPending;
pub const afterDdl = duckonly_writer.afterDdl;

pub fn run(cfg: Config) !void {
    return replicator.run(cfg);
}

pub fn serve(fd: c_int, conn: c.duckdb_connection, sql: []const u8, a: std.mem.Allocator, in_txn: bool) ?bool {
    const ctx = partmanager.g_ctx orelse return null;
    if (!partread.mentions(ctx, sql)) return null;
    var buf: std.ArrayList(u8) = .empty;
    const out: sqlendpoint.Out = .{ .fd = fd, .buf = &buf, .a = a };
    dblock.lock();
    const handled = route(.{ .out = out, .conn = conn, .sql = sql, .a = a, .in_txn = in_txn, .ctx = ctx });
    dblock.unlock();
    if (!handled) return null;
    return sqlendpoint.writeAll(fd, buf.items);
}

fn route(req: sqlendpoint.Request) bool {
    const w = sqlendpoint.firstWord(req.sql);
    if (std.ascii.eqlIgnoreCase(w, "INSERT")) {
        if (!req.ctx.sql_part_writes) return partread.reject(req.out, "partition: ghi trực tiếp vào bảng partition qua endpoint chỉ được hỗ trợ khi database bật only=on");
        return duckonly_writer.handle(req);
    }
    if (sqlendpoint.anyOf(w, &.{ "UPDATE", "DELETE", "MERGE", "COPY", "TRUNCATE" }))
        return partread.reject(req.out, "partition: bảng partition chỉ nhận INSERT ... VALUES hoặc INSERT ... SELECT, không hỗ trợ UPDATE/DELETE/MERGE/COPY/TRUNCATE");
    return partread.read(req, w);
}
