const std = @import("std");
const c = @import("duckc");
const wire = @import("wire");
const common = @import("common.zig");
const db = @import("db.zig");
const inherit = @import("inherit.zig");
const session = @import("session.zig");

pub const Snap = struct { table: []const u8, path: []const u8 };

pub const Frame = struct { name: []const u8, snaps: std.ArrayList(Snap) = .empty, ddl_count: usize };

pub const DdlEntry = struct { sql: []const u8, drop_first: ?[]const u8 = null };

pub const Savepoints = struct {
    frames: std.ArrayList(Frame) = .empty,
    touched: std.ArrayList([]const u8) = .empty,
    ddl: std.ArrayList(DdlEntry) = .empty,
    snap_seq: u64 = 0,
    scratch_made: bool = false,
};

pub fn hasSnap(f: *const Frame, table: []const u8) bool {
    for (f.snaps.items) |sn| {
        if (std.mem.eql(u8, sn.table, table)) return true;
    }
    return false;
}

pub fn scratchDir(sess: *session.Session) ![]const u8 {
    const dir = try std.fmt.allocPrint(sess.ext.alloc(), "{s}/.savepoints/{d}", .{ sess.shared.data_dir, sess.txid });
    if (!sess.sp.scratch_made) {
        try std.Io.Dir.cwd().createDirPath(sess.shared.io, dir);
        sess.sp.scratch_made = true;
    }
    return dir;
}

pub fn snapshotTable(sess: *session.Session, conn: c.duckdb_connection, table: []const u8) !void {
    const al = sess.ext.alloc();
    for (sess.sp.frames.items) |*f| {
        if (hasSnap(f, table)) continue;
        sess.sp.snap_seq += 1;
        const path = try std.fmt.allocPrint(al, "{s}/{d}.parquet", .{ try scratchDir(sess), sess.sp.snap_seq });
        try db.execOk(conn, try std.fmt.allocPrint(al, "COPY (SELECT {s} FROM \"{s}\") TO '{s}' (FORMAT PARQUET)", .{ try plainColumns(al, conn, table), table, path }));
        try f.snaps.append(al, .{ .table = try al.dupe(u8, table), .path = path });
    }
}

pub fn writeTarget(sql: []const u8) ?[]const u8 {
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n(");
    const verb = w.next() orelse return null;
    var name: ?[]const u8 = null;
    if (std.ascii.eqlIgnoreCase(verb, "INSERT")) {
        if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "INTO")) return null;
        name = w.next();
    } else if (std.ascii.eqlIgnoreCase(verb, "UPDATE")) {
        name = w.next();
    } else if (std.ascii.eqlIgnoreCase(verb, "DELETE")) {
        if (!std.ascii.eqlIgnoreCase(w.next() orelse "", "FROM")) return null;
        name = w.next();
    } else if (std.ascii.eqlIgnoreCase(verb, "TRUNCATE")) {
        name = w.next();
        if (name) |n| if (std.ascii.eqlIgnoreCase(n, "TABLE")) {
            name = w.next();
        };
    }
    const n = name orelse return null;
    const t = std.mem.trim(u8, n, "\"");
    if (!common.validName(t)) return null;
    return t;
}

pub fn trackWrite(sess: *session.Session, conn: c.duckdb_connection, sql: []const u8, txn: u8) !void {
    if (txn != 'T') return;
    const table = writeTarget(sql) orelse return;
    for (try inherit.targetsOf(sess.ext.alloc(), conn, table)) |t| {
        if (!common.tableExistsNow(sess.ext.alloc(), conn, t)) continue;
        try trackTable(sess, conn, t);
    }
}

pub fn findFrame(sess: *session.Session, name: []const u8) ?usize {
    var i = sess.sp.frames.items.len;
    while (i > 0) {
        i -= 1;
        if (std.ascii.eqlIgnoreCase(sess.sp.frames.items[i].name, name)) return i;
    }
    return null;
}

pub fn createdTable(sql: []const u8) ?[]const u8 {
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n(");
    _ = w.next();
    _ = w.next();
    var n = w.next() orelse return null;
    if (std.ascii.eqlIgnoreCase(n, "IF")) {
        _ = w.next();
        _ = w.next();
        n = w.next() orelse return null;
    }
    return std.mem.trim(u8, n, "\"");
}

pub fn savepointCommand(a: std.mem.Allocator, out: *std.ArrayList(u8), sess: *session.Session, conn: c.duckdb_connection, sql: []const u8, txn: *u8) !bool {
    _ = a;
    var w = std.mem.tokenizeAny(u8, sql, " \t\r\n");
    const verb = w.next() orelse return false;
    const al = sess.ext.alloc();
    if (std.ascii.eqlIgnoreCase(verb, "SAVEPOINT")) {
        const name = try al.dupe(u8, w.next() orelse return false);
        if (txn.* != 'T') {
            try wire.errorResponse(out, common.gpa, "25P01", "SAVEPOINT can only be used in transaction blocks");
            return true;
        }
        var frame = Frame{ .name = name, .ddl_count = sess.sp.ddl.items.len };
        for (sess.sp.touched.items) |table| try snapshotIntoFrame(sess, conn, &frame, table);
        try sess.sp.frames.append(al, frame);
        try wire.commandComplete(out, common.gpa, "SAVEPOINT");
        return true;
    }
    if (std.ascii.eqlIgnoreCase(verb, "RELEASE")) {
        var name = w.next() orelse return false;
        if (std.ascii.eqlIgnoreCase(name, "SAVEPOINT")) name = w.next() orelse return false;
        if (txn.* != 'T') {
            try wire.errorResponse(out, common.gpa, "25P01", "RELEASE SAVEPOINT can only be used in transaction blocks");
            return true;
        }
        const i = findFrame(sess, name) orelse {
            try wire.errorResponse(out, common.gpa, "3B001", "savepoint does not exist");
            return true;
        };
        if (i > 0) {
            for (sess.sp.frames.items[i].snaps.items) |sn| {
                if (!hasSnap(&sess.sp.frames.items[i - 1], sn.table)) try sess.sp.frames.items[i - 1].snaps.append(al, sn);
            }
        }
        sess.sp.frames.shrinkRetainingCapacity(i);
        try wire.commandComplete(out, common.gpa, "RELEASE");
        return true;
    }
    if (std.ascii.eqlIgnoreCase(verb, "ROLLBACK")) {
        var next = w.next() orelse return false;
        if (std.ascii.eqlIgnoreCase(next, "WORK")) next = w.next() orelse return false;
        if (!std.ascii.eqlIgnoreCase(next, "TO")) return false;
        var name = w.next() orelse return false;
        if (std.ascii.eqlIgnoreCase(name, "SAVEPOINT")) name = w.next() orelse return false;
        if (txn.* == 'I') {
            try wire.errorResponse(out, common.gpa, "25P01", "ROLLBACK TO SAVEPOINT can only be used in transaction blocks");
            return true;
        }
        const i = findFrame(sess, name) orelse {
            try wire.errorResponse(out, common.gpa, "3B001", "savepoint does not exist");
            return true;
        };
        if (try rollbackToFrame(sess, conn, i)) |msg| {
            try wire.errorResponse(out, common.gpa, "58000", msg);
            txn.* = 'E';
            return true;
        }
        txn.* = 'T';
        try wire.commandComplete(out, common.gpa, "ROLLBACK");
        return true;
    }
    return false;
}

pub fn plainColumns(al: std.mem.Allocator, conn: c.duckdb_connection, table: []const u8) ![]const u8 {
    const cols = (try common.firstCell(al, conn, try std.fmt.allocPrint(al, "SELECT string_agg('\"' || column_name || '\"', ', ') FROM duckdb_columns() WHERE table_name = '{s}' AND column_name NOT LIKE '\\_\\_pu\\_%' ESCAPE '\\'", .{table}))) orelse return "*";
    return cols;
}

pub fn snapshotIntoFrame(sess: *session.Session, conn: c.duckdb_connection, frame: *Frame, table: []const u8) !void {
    const al = sess.ext.alloc();
    sess.sp.snap_seq += 1;
    const path = try std.fmt.allocPrint(al, "{s}/{d}.parquet", .{ try scratchDir(sess), sess.sp.snap_seq });
    try db.execOk(conn, try std.fmt.allocPrint(al, "COPY (SELECT {s} FROM \"{s}\") TO '{s}' (FORMAT PARQUET)", .{ try plainColumns(al, conn, table), table, path }));
    try frame.snaps.append(al, .{ .table = try al.dupe(u8, table), .path = path });
}

pub fn rollbackToFrame(sess: *session.Session, conn: c.duckdb_connection, i: usize) !?[]const u8 {
    const al = sess.ext.alloc();
    const frame = &sess.sp.frames.items[i];
    if (try common.execMessage(al, conn, "ROLLBACK")) |msg| return msg;
    if (try common.execMessage(al, conn, "BEGIN TRANSACTION")) |msg| return msg;
    for (sess.sp.ddl.items[0..frame.ddl_count]) |d| {
        if (d.drop_first) |name| if (try common.execMessage(al, conn, try std.fmt.allocPrint(al, "DROP TABLE IF EXISTS \"{s}\"", .{name}))) |msg| return msg;
        if (try common.execMessage(al, conn, d.sql)) |msg| return msg;
    }
    for (frame.snaps.items) |sn| {
        if (try common.execMessage(al, conn, try std.fmt.allocPrint(al, "DELETE FROM \"{s}\"", .{sn.table}))) |msg| return msg;
        const cols = try plainColumns(al, conn, sn.table);
        if (try common.execMessage(al, conn, try std.fmt.allocPrint(al, "INSERT INTO \"{s}\" ({s}) SELECT {s} FROM read_parquet('{s}')", .{ sn.table, cols, cols, sn.path }))) |msg| return msg;
    }
    sess.sp.ddl.shrinkRetainingCapacity(frame.ddl_count);
    sess.sp.frames.shrinkRetainingCapacity(i + 1);
    return null;
}

pub fn trackTable(sess: *session.Session, conn: c.duckdb_connection, table: []const u8) !void {
    const al = sess.ext.alloc();
    var known = false;
    for (sess.sp.touched.items) |t| {
        if (std.mem.eql(u8, t, table)) known = true;
    }
    if (!known) try sess.sp.touched.append(al, try al.dupe(u8, table));
    try snapshotTable(sess, conn, table);
}

pub fn endSavepoints(sess: *session.Session) void {
    sess.sp.frames.clearRetainingCapacity();
    sess.sp.touched.clearRetainingCapacity();
    sess.sp.ddl.clearRetainingCapacity();
    if (sess.sp.scratch_made) {
        const dir = std.fmt.allocPrint(common.gpa, "{s}/.savepoints/{d}", .{ sess.shared.data_dir, sess.txid }) catch return;
        defer common.gpa.free(dir);
        std.Io.Dir.cwd().deleteTree(sess.shared.io, dir) catch {};
        sess.sp.scratch_made = false;
    }
}
