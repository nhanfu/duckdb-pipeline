const std = @import("std");
const c = @import("c");
const pgo = @import("../common/pgoutput.zig");
const dblock = @import("../common/dblock.zig");
const os = @import("../common/os.zig");
const sqllex = @import("../common/sqllex.zig");
const sqlendpoint = @import("../common/sqlendpoint.zig");
const replog = @import("../common/replog.zig");
const wlog = @import("../common/wlog.zig");
const replica = @import("../common/replica.zig");
const replsrc = @import("../common/replsrc.zig");
const build_options = @import("build_options");

const max_group_age_ms: i64 = 1000;
const copy_magic = "PGCOPY\n\xff\r\n\x00";
const retry_seconds: u32 = 5;

const partsink = @import("../sink/partsink.zig");
const partmanager = @import("../common/partmanager.zig");
const duckonly_writer = @import("duckonly_writer.zig");
const pg_epoch_us = partsink.pg_epoch_us;
const part_threads = partsink.part_threads;
const freeRow = partmanager.freeRow;
const gpa = partmanager.gpa;
const Fail = partmanager.Fail;
const Table = partmanager.Table;
const Sink = partmanager.Sink;
const zstr = partmanager.zstr;
const fail = partmanager.fail;
const markerOf = partsink.markerOf;
const PartCfg = partmanager.PartCfg;
const PartSink = partmanager.PartSink;
const validKey = partmanager.validKey;
const keyIndex = partsink.keyIndex;
const partIndex = partsink.partIndex;
const dupCols = partsink.dupCols;
const openDuck = partmanager.openDuck;
const unlinkPart = partsink.unlinkPart;
const keyFromPath = partsink.keyFromPath;
const closePartHandles = partmanager.closePartHandles;
const parsePartitions = partsink.parsePartitions;

fn nowMs() i64 {
    return os.monotonicMs();
}

fn cell(res: *c.PGresult, r: c_int, col: c_int) []const u8 {
    const p: [*]const u8 = @ptrCast(c.PQgetvalue(res, r, col));
    const n: usize = @intCast(c.PQgetlength(res, r, col));
    return p[0..n];
}

fn pqCheck(res: *c.PGresult, want: c.ExecStatusType) Fail!void {
    if (c.PQresultStatus(res) != want) return fail(std.mem.span(c.PQresultErrorMessage(res)));
}

fn pqRun(conn: *c.PGconn, sql: []const u8, want: c.ExecStatusType) !void {
    const res = c.PQexec(conn, zstr(sql).ptr) orelse return fail("PQexec returned null");
    defer c.PQclear(res);
    try pqCheck(res, want);
}

pub var g_repl: ?*Repl = null;

fn sqlOpenHook(pi: usize, key: []const u8) !*PartSink {
    return g_repl.?.sqlOpenPart(pi, key);
}

pub const Repl = struct {
    pg: *c.PGconn = undefined,
    sqlc: *c.PGconn = undefined,
    has_conns: bool = false,
    main: Sink,
    parts: []PartCfg = &.{},
    open_parts: partmanager.OpenParts = .empty,
    ctx: partmanager.Ctx = undefined,
    ddl_enabled: bool = false,
    db_dir: []const u8 = ".",
    main_path: []const u8 = "",
    txn_lsn: u64 = 0,
    tick: u64 = 0,
    snapshotting: bool = false,
    group_max: u64,
    endpos: u64,
    group_open: bool = false,
    group_opened_ms: i64 = 0,
    group_rows: u64 = 0,
    in_txn: bool = false,
    last_end: u64 = 0,
    durable: u64 = 0,
    total_rows: u64 = 0,
    done: bool = false,
    arena: std.heap.ArenaAllocator,

    fn exec(self: *Repl, sql: []const u8) !void {
        try partsink.exec(&self.main, sql);
    }

    fn rememberCols(self: *Repl, ti: usize, cols: []const pgo.Column) !void {
        if (self.main.tables[ti].part == null) return;
        self.main.tables[ti].cols = try dupCols(cols);
        self.main.tables[ti].cat = try loadColumns(self.sqlc, self.main.tables[ti].name);
    }

    fn acquirePart(self: *Repl, pi: usize, key: []const u8) !*PartSink {
        var buf: [96]u8 = undefined;
        const id = try partmanager.partId(&buf, pi, key);
        self.tick += 1;
        const ps = self.open_parts.get(id) orelse try self.openPart(pi, key, id);
        ps.last_used = self.tick;
        return ps;
    }

    fn partFor(self: *Repl, ti: usize, vals: []const pgo.Value) !?*PartSink {
        const mt = &self.main.tables[ti];
        const pi = mt.part.?;
        const idx = keyIndex(mt.cols, self.parts[pi].key) orelse return fail("partition table is missing the key column");
        if (vals[idx] == .null) return fail("partition key is NULL in the replicated row; use REPLICA IDENTITY FULL on the table");
        var kb: [32]u8 = undefined;
        const v = try partsink.keyText(mt.kinds[idx], vals[idx], &kb);
        const ps = try self.acquirePart(pi, v);
        if (!self.snapshotting and self.txn_lsn <= ps.lsn) return null;
        return ps;
    }

    fn deletePart(self: *Repl, ti: usize, vals: []const pgo.Value) !void {
        const ps = (try self.partFor(ti, vals)) orelse return;
        try partsink.deleteRow(ps, ti, &self.main.tables[ti], vals);
    }

    fn updatePart(self: *Repl, ti: usize, old_key: ?[]const pgo.Value, new: []const pgo.Value) !void {
        const mt = &self.main.tables[ti];
        const bag = partsink.isBag(mt.cat);
        if (old_key) |k| {
            try self.deletePart(ti, k);
        } else if (bag) {
            return fail("update of a table without primary key needs REPLICA IDENTITY FULL so the old row is known");
        }
        if (!bag) try self.deletePart(ti, new);
        try self.insertPart(ti, new);
    }

    fn insertPart(self: *Repl, ti: usize, vals: []const pgo.Value) !void {
        const ps = (try self.partFor(ti, vals)) orelse return;
        try partsink.insertRow(ps, ti, &self.main.tables[ti], vals);
        self.total_rows += 1;
    }

    fn routeRow(self: *Repl, ti: usize, vals: []const pgo.Value) !void {
        if (self.main.tables[ti].part != null) return self.insertPart(ti, vals);
        try self.appendRow(ti, vals);
    }

    fn openPart(self: *Repl, pi: usize, key: []const u8, id: []const u8) !*PartSink {
        const path = try partmanager.partPath(self.parts[pi], self.db_dir, key);
        if (std.mem.eql(u8, path, self.main_path)) return fail("partition file is the same as the main DuckDB file");
        const ps = try partsink.openPart(.{
            .cfg = self.parts[pi],
            .pi = pi,
            .key = key,
            .id = id,
            .path = path,
            .tables = self.main.tables,
            .fresh = self.snapshotting,
            .ddl = if (self.ddl_enabled) .{ .db = self.main.db, .tables = self.main.tables } else null,
        });
        errdefer closePartHandles(ps);
        try self.open_parts.put(gpa, ps.id, ps);
        return ps;
    }

    pub fn sqlOpenPart(self: *Repl, pi: usize, key: []const u8) !*PartSink {
        if (!validKey(key)) return fail("partition key value is not valid");
        const ps = try self.acquirePart(pi, key);
        try partsink.beginPart(ps);
        return ps;
    }

    fn recordDdl(self: *Repl, sql: []const u8) !void {
        const esc = try std.mem.replaceOwned(u8, gpa, sql, "'", "''");
        const q = try std.fmt.allocPrint(gpa, "INSERT INTO _ddl SELECT COALESCE(MAX(seq), 0) + 1, {d}, '{s}' FROM _ddl", .{ self.txn_lsn, esc });
        try self.exec(q);
    }

    fn commitParts(self: *Repl, lsn: u64) !usize {
        var n: usize = 0;
        var it = self.open_parts.valueIterator();
        while (it.next()) |pp| if (pp.*.in_group) {
            self.total_rows += try partsink.commitPart(pp.*, lsn);
            n += 1;
        };
        return n;
    }

    fn enforceCap(self: *Repl, end: u64) !void {
        const locked = !self.group_open;
        if (locked) dblock.lock();
        defer if (locked) dblock.unlock();
        for (self.parts, 0..) |pc, pi| {
            while (true) {
                const l = partsink.lruOf(&self.open_parts, pi, false);
                if (l.count <= pc.max_open or l.victim == null) break;
                self.total_rows += try partsink.evictPart(&self.open_parts, l.victim.?, end);
            }
        }
    }

    fn abortParts(self: *Repl) void {
        const locked = !self.group_open;
        if (locked) dblock.lock();
        defer if (locked) dblock.unlock();
        partmanager.closeAll(&self.open_parts);
    }

    fn tableIndex(self: *Repl, name: []const u8) ?usize {
        for (self.main.tables, 0..) |t, i| if (std.mem.eql(u8, t.name, name)) return i;
        return null;
    }

    fn byOid(self: *Repl, oid: u32) !usize {
        for (self.main.tables, 0..) |t, i| if (t.ready and t.oid == oid) return i;
        return fail("table message for a table that is not configured or has no relation yet");
    }

    fn setupTable(self: *Repl, ti: usize, cols: []const pgo.Column) !void {
        const t = &self.main.tables[ti];
        if (t.ready) return;
        const cat = try loadColumns(self.sqlc, t.name);
        return self.setupTableCat(ti, cols, cat);
    }

    fn setupTableCat(self: *Repl, ti: usize, cols: []const pgo.Column, cat: []const pgo.Column) !void {
        if (self.main.tables[ti].ready) return;
        const locked = !self.group_open;
        if (locked) dblock.lock();
        defer if (locked) dblock.unlock();
        try partsink.setupTable(&self.main, ti, cols, cat);
    }

    fn onRelation(self: *Repl, oid: u32, name: []const u8, cols: []const pgo.Column) !void {
        const ti = self.tableIndex(name) orelse {
            std.debug.print("table {s} is in the publication but not configured\n", .{name});
            return error.ReplFailed;
        };
        try self.setupTable(ti, cols);
        try self.rememberCols(ti, cols);
        self.main.tables[ti].oid = oid;
    }

    fn openGroup(self: *Repl) !void {
        if (self.group_open) return;
        dblock.lock();
        errdefer dblock.unlock();
        try self.exec("BEGIN");
        self.group_open = true;
        self.group_opened_ms = nowMs();
    }

    fn leaveAppender(self: *Repl) !void {
        try partsink.leaveAppender(&self.main);
    }

    fn appendRow(self: *Repl, ti: usize, vals: []const pgo.Value) !void {
        try partsink.appendRow(&self.main, ti, vals);
        self.total_rows += 1;
    }

    fn countChange(self: *Repl) void {
        self.group_rows += 1;
    }

    fn queueInsert(self: *Repl, ti: usize, vals: []const pgo.Value) !void {
        self.total_rows += try partsink.queueInsert(&self.main, ti, vals);
    }

    fn queueDelete(self: *Repl, ti: usize, vals: []const pgo.Value) !void {
        self.total_rows += try partsink.queueDelete(&self.main, ti, vals);
    }

    fn flushSink(self: *Repl) !void {
        self.total_rows += try partsink.flushSink(&self.main);
    }

    fn applyInsert(self: *Repl, ti: usize, vals: []const pgo.Value) !void {
        try self.openGroup();
        self.countChange();
        if (self.main.tables[ti].part != null) return self.insertPart(ti, vals);
        try self.queueInsert(ti, vals);
    }

    fn applyDelete(self: *Repl, ti: usize, key: []const pgo.Value) !void {
        if (self.main.tables[ti].part != null) {
            try self.openGroup();
            self.countChange();
            return self.deletePart(ti, key);
        }
        try self.openGroup();
        self.countChange();
        try self.queueDelete(ti, key);
    }

    fn applyDdl(self: *Repl, sql: []const u8) !void {
        try self.openGroup();
        try self.flushSink();
        try self.exec(sql);
        for (self.main.tables) |*t| t.ready = false;
        if (!self.ddl_enabled) return;
        try self.recordDdl(sql);
        var it = self.open_parts.valueIterator();
        while (it.next()) |pp| {
            try partsink.beginPart(pp.*);
            self.total_rows += try partsink.flushPart(pp.*);
            try partsink.applyDdlPart(pp.*, self.main.tables, sql);
        }
    }

    fn applyUpdate(self: *Repl, ti: usize, old_key: ?[]const pgo.Value, new: []const pgo.Value) !void {
        if (self.main.tables[ti].part != null) {
            try self.openGroup();
            self.countChange();
            return self.updatePart(ti, old_key, new);
        }
        try self.openGroup();
        self.countChange();
        if (old_key) |k| try self.queueDelete(ti, k);
        if (!self.main.tables[ti].bag) try self.queueDelete(ti, new);
        try self.queueInsert(ti, new);
    }

    fn commitGroup(self: *Repl, end: u64) !void {
        if (!self.group_open) return;
        const parts_done = try self.commitParts(end);
        if (build_options.test_hooks and parts_done > 0) crashAfterParts();
        try self.flushSink();
        try partsink.writeLsn(&self.main, end);
        try self.exec("COMMIT");
        dblock.unlock();
        self.durable = end;
        self.group_open = false;
        self.group_rows = 0;
        try self.sendStatus(end, false);
    }

    fn commitSnapshot(self: *Repl, lsn: u64) !void {
        _ = try self.commitParts(lsn);
        try self.leaveAppender();
        try partsink.writeLsn(&self.main, lsn);
        try self.exec("COMMIT");
        dblock.unlock();
        self.durable = lsn;
        self.group_open = false;
    }

    fn tupleEnd(d: []const u8, ncols: usize) !?usize {
        if (d.len < 2) return null;
        if (std.mem.readInt(u16, d[0..2], .big) != ncols) return fail("COPY field count does not match");
        var p: usize = 2;
        for (0..ncols) |_| {
            if (d.len < p + 4) return null;
            const len = std.mem.readInt(i32, d[p..][0..4], .big);
            p += 4;
            if (len == -1) continue;
            const l: usize = @intCast(len);
            if (d.len < p + l) return null;
            p += l;
        }
        return p;
    }

    fn fillCopy(d: []const u8, buf: []pgo.Value) void {
        var p: usize = 2;
        for (buf) |*v| {
            const len = std.mem.readInt(i32, d[p..][0..4], .big);
            p += 4;
            if (len == -1) {
                v.* = .null;
            } else {
                const l: usize = @intCast(len);
                v.* = .{ .binary = d[p .. p + l] };
                p += l;
            }
        }
    }

    fn loadCopy(self: *Repl, sqlc: *c.PGconn, ti: usize, ncols: usize) !void {
        const buf = try gpa.alloc(pgo.Value, ncols);
        var pending: std.ArrayList(u8) = .empty;
        var pos: usize = 0;
        var header = false;
        while (true) {
            var raw: [*c]u8 = null;
            const n = c.PQgetCopyData(sqlc, &raw, 0);
            if (n == -1) break;
            if (n < 0) return fail(std.mem.span(c.PQerrorMessage(sqlc)));
            try pending.appendSlice(gpa, raw[0..@intCast(n)]);
            c.PQfreemem(raw);
            if (!header and pending.items.len >= 19) {
                if (!std.mem.eql(u8, pending.items[0..11], copy_magic)) return fail("COPY is not in binary format");
                const ext: usize = std.mem.readInt(u32, pending.items[15..19], .big);
                if (pending.items.len >= 19 + ext) {
                    pos = 19 + ext;
                    header = true;
                }
            }
            if (header) {
                while (true) {
                    const d = pending.items[pos..];
                    if (d.len >= 2 and std.mem.readInt(u16, d[0..2], .big) == 0xFFFF) {
                        pos = pending.items.len;
                        break;
                    }
                    const l = (try tupleEnd(d, ncols)) orelse break;
                    fillCopy(d, buf);
                    try self.routeRow(ti, buf);
                    pos += l;
                }
            }
            const rem = pending.items.len - pos;
            std.mem.copyForwards(u8, pending.items[0..rem], pending.items[pos..]);
            pending.shrinkRetainingCapacity(rem);
            pos = 0;
        }
    }

    fn sendStatus(self: *Repl, lsn: u64, reply: bool) !void {
        var msg: [34]u8 = undefined;
        msg[0] = 'r';
        std.mem.writeInt(u64, msg[1..9], lsn, .big);
        std.mem.writeInt(u64, msg[9..17], lsn, .big);
        std.mem.writeInt(u64, msg[17..25], lsn, .big);
        const now_us: i64 = os.realtimeUs();
        std.mem.writeInt(u64, msg[25..33], @bitCast(now_us - pg_epoch_us), .big);
        msg[33] = if (reply) 1 else 0;
        if (c.PQputCopyData(self.pg, &msg, msg.len) != 1) return fail("cannot send feedback");
        if (c.PQflush(self.pg) != 0) return fail("cannot flush feedback");
    }

    fn handle(self: *Repl, raw: []const u8) !void {
        if (raw.len == 0) return;
        if (raw[0] == 'k') {
            if (raw.len < 18) return;
            const wal_end = std.mem.readInt(u64, raw[1..9], .big);
            const advance = !self.in_txn and !self.group_open and wal_end > self.durable;
            if (advance) self.durable = wal_end;
            if (advance or raw[17] == 1) try self.sendStatus(self.durable, false);
            return;
        }
        if (raw[0] != 'w' or raw.len < 25) return fail("invalid WAL packet");
        _ = self.arena.reset(.retain_capacity);
        const msg = pgo.parse(self.arena.allocator(), raw[25..]) catch return fail("cannot decode pgoutput");
        switch (msg) {
            .begin => |b| {
                self.in_txn = true;
                self.txn_lsn = b.final_lsn;
            },
            .commit => |cm| {
                self.in_txn = false;
                self.last_end = cm.end_lsn;
                if (self.group_rows >= self.group_max or cm.end_lsn >= self.endpos) try self.commitGroup(cm.end_lsn);
                try self.enforceCap(cm.end_lsn);
                if (cm.end_lsn >= self.endpos) self.done = true;
            },
            .relation => |r| try self.onRelation(r.oid, r.name, r.cols),
            .insert => |m| try self.applyInsert(try self.byOid(m.rel_oid), m.new),
            .update => |m| try self.applyUpdate(try self.byOid(m.rel_oid), m.key, m.new),
            .delete => |m| try self.applyDelete(try self.byOid(m.rel_oid), m.key),
            .logical_message => |m| {
                if (std.mem.eql(u8, m.prefix, "duck_ddl")) try self.applyDdl(m.content);
            },
            .other => |k| {
                std.debug.print("message {c} is not supported yet\n", .{k});
                return error.ReplFailed;
            },
        }
    }

    fn closeConns(self: *Repl) void {
        if (!self.has_conns) return;
        c.PQfinish(self.pg);
        c.PQfinish(self.sqlc);
        self.has_conns = false;
    }

    fn abortAttempt(self: *Repl) void {
        self.abortParts();
        self.closeConns();
        if (self.main.app_table != null) {
            _ = c.duckdb_appender_destroy(&self.main.app);
            self.main.app_table = null;
        }
        if (self.group_open) {
            var r: c.duckdb_result = undefined;
            _ = c.duckdb_query(self.main.db, "ROLLBACK", &r);
            c.duckdb_destroy_result(&r);
            dblock.unlock();
            self.group_open = false;
        }
        for (self.main.tables) |*t| {
            for (t.pend_ins.items) |row| freeRow(row);
            for (t.pend_del.items) |row| freeRow(row);
            t.pend_ins.clearRetainingCapacity();
            t.pend_del.clearRetainingCapacity();
            var kit = t.ins_keys.keyIterator();
            while (kit.next()) |k| gpa.free(@constCast(k.*));
            t.ins_keys.clearRetainingCapacity();
            t.rows = 0;
            t.ready = false;
        }
        self.group_rows = 0;
        self.in_txn = false;
    }

    fn stream(self: *Repl, cfg: Config) !void {
        self.sqlc = c.PQconnectdb(zstr(try std.fmt.allocPrint(gpa, "{s} application_name=duck_replicator", .{cfg.conn})).ptr) orelse return fail("PQconnectdb returned null");
        if (c.PQstatus(self.sqlc) != c.CONNECTION_OK) return fail(std.mem.span(c.PQerrorMessage(self.sqlc)));
        self.pg = c.PQconnectdb(zstr(try std.fmt.allocPrint(gpa, "{s} replication=database", .{cfg.conn})).ptr) orelse return fail("PQconnectdb returned null");
        if (c.PQstatus(self.pg) != c.CONNECTION_OK) return fail(std.mem.span(c.PQerrorMessage(self.pg)));
        self.has_conns = true;
        defer self.closeConns();

        var start_lsn: u64 = try self.readMeta();
        if (start_lsn == 0) {
            start_lsn = try self.snapshot(cfg);
        } else {
            const cres = c.PQexec(self.pg, zstr(try std.fmt.allocPrint(gpa, "CREATE_REPLICATION_SLOT {s} LOGICAL pgoutput", .{cfg.slot})).ptr) orelse return fail("PQexec returned null");
            if (c.PQresultStatus(cres) != c.PGRES_TUPLES_OK) {
                const msg = std.mem.span(c.PQresultErrorMessage(cres));
                if (std.mem.indexOf(u8, msg, "already exists") == null) return fail(msg);
            }
            c.PQclear(cres);
        }

        if (start_lsn >= cfg.endpos) {
            std.debug.print("endpos reached, nothing to stream\n", .{});
            return;
        }

        var lb: [32]u8 = undefined;
        const start_sql = try std.fmt.allocPrint(gpa, "START_REPLICATION SLOT {s} LOGICAL {s} (proto_version '1', publication_names '{s}', binary 'true', messages 'true')", .{ cfg.slot, lsnText(&lb, start_lsn), cfg.pub_name });
        const sres = c.PQexec(self.pg, zstr(start_sql).ptr) orelse return fail("PQexec returned null");
        try pqCheck(sres, c.PGRES_COPY_BOTH);
        c.PQclear(sres);
        self.durable = start_lsn;

        const t0 = nowMs();
        const rows_before = self.total_rows;
        while (!self.done) {
            if (cfg.should_stop) |stop| if (stop()) break;
            if (self.group_open and !self.in_txn and nowMs() - self.group_opened_ms >= max_group_age_ms) try self.commitGroup(self.last_end);
            var buf: [*c]u8 = null;
            const n = c.PQgetCopyData(self.pg, &buf, 1);
            if (n == 0) {
                if (self.group_open and !self.in_txn) try self.commitGroup(self.last_end);
                if (c.PQconsumeInput(self.pg) == 0) return fail(std.mem.span(c.PQerrorMessage(self.pg)));
                os.waitReadable(c.PQsocket(self.pg), 50);
                continue;
            }
            if (n == -1) break;
            if (n < 0) return fail("replication connection failed");
            defer c.PQfreemem(buf);
            try self.handle(buf[0..@intCast(n)]);
        }
        if (self.group_open) try self.commitGroup(self.last_end);
        const streamed = self.total_rows - rows_before;
        const secs = @as(f64, @floatFromInt(nowMs() - t0)) / 1000.0;
        std.debug.print("stream: {d} rows, {d:.3}s, {d:.0} rows/s, durable lsn={X}/{X}\n", .{
            streamed, secs, @as(f64, @floatFromInt(streamed)) / secs, self.durable >> 32, self.durable & 0xffffffff,
        });
    }

    fn cleanStale(self: *Repl, pi: usize) !void {
        const pc = self.parts[pi];
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        const files = partsink.listPartFiles(self.main.db, pc, self.db_dir, self.main_path, arena.allocator()) catch |e| {
            if (e == error.ReplFailed) return fail("cannot list old partition files");
            return e;
        };
        var removed: usize = 0;
        var kept: usize = 0;
        for (files) |f| {
            if (!partsink.ownedBy(f.path, pc.name, f.key)) {
                kept += 1;
                continue;
            }
            unlinkPart(f.path);
            removed += 1;
        }
        if (removed > 0 or kept > 0) std.debug.print("snapshot: removed {d} old partition files {s}, kept {d} files without the partition mark\n", .{ removed, pc.name, kept });
    }

    fn readMeta(self: *Repl) !u64 {
        var meta_res: c.duckdb_result = undefined;
        defer c.duckdb_destroy_result(&meta_res);
        if (c.duckdb_query(self.main.db, "SELECT lsn FROM _meta", &meta_res) != c.DuckDBSuccess) return fail("cannot read _meta");
        return @intCast(c.duckdb_value_int64(&meta_res, 0, 0));
    }

    fn snapshot(self: *Repl, cfg: Config) !u64 {
        self.snapshotting = true;
        self.txn_lsn = 0;
        defer self.snapshotting = false;
        self.abortParts();
        for (self.parts, 0..) |_, pi| try self.cleanStale(pi);
        try pqRun(self.sqlc, try std.fmt.allocPrint(gpa, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '{s}'", .{cfg.slot}), c.PGRES_TUPLES_OK);
        const cres = c.PQexec(self.pg, zstr(try std.fmt.allocPrint(gpa, "CREATE_REPLICATION_SLOT {s} LOGICAL pgoutput EXPORT_SNAPSHOT", .{cfg.slot})).ptr) orelse return fail("PQexec returned null");
        try pqCheck(cres, c.PGRES_TUPLES_OK);
        const consistent = try gpa.dupe(u8, cell(cres, 0, 1));
        const snap = try gpa.dupe(u8, cell(cres, 0, 2));
        c.PQclear(cres);

        const ncols = try gpa.alloc(usize, self.main.tables.len);
        const collist = try gpa.alloc([]const u8, self.main.tables.len);
        for (self.main.tables, 0..) |t, ti| {
            const cols = try loadColumns(self.sqlc, t.name);
            ncols[ti] = cols.len;
            collist[ti] = try copyColumnList(cols);
            try self.setupTable(ti, cols);
            try self.rememberCols(ti, cols);
        }
        const t0 = nowMs();
        try pqRun(self.sqlc, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", c.PGRES_COMMAND_OK);
        try pqRun(self.sqlc, try std.fmt.allocPrint(gpa, "SET TRANSACTION SNAPSHOT '{s}'", .{snap}), c.PGRES_COMMAND_OK);
        try self.openGroup();
        for (self.main.tables, 0..) |t, ti| {
            const cp = c.PQexec(self.sqlc, zstr(try std.fmt.allocPrint(gpa, "COPY (SELECT {s} FROM \"{s}\") TO STDOUT (FORMAT binary)", .{ collist[ti], t.name })).ptr) orelse return fail("PQexec returned null");
            try pqCheck(cp, c.PGRES_COPY_OUT);
            c.PQclear(cp);
            try self.loadCopy(self.sqlc, ti, ncols[ti]);
        }
        try pqRun(self.sqlc, "COMMIT", c.PGRES_COMMAND_OK);
        const snap_lsn = try parseLsn(consistent);
        try self.commitSnapshot(snap_lsn);
        try self.enforceCap(snap_lsn);
        const secs = @as(f64, @floatFromInt(nowMs() - t0)) / 1000.0;
        std.debug.print("snapshot: {d} rows, {d:.3}s, {d:.0} rows/s, from {s}\n", .{ self.total_rows, secs, @as(f64, @floatFromInt(self.total_rows)) / secs, consistent });
        return snap_lsn;
    }
};

pub fn parseLsn(s: []const u8) !u64 {
    const i = std.mem.indexOfScalar(u8, s, '/') orelse return fail("invalid LSN format");
    const hi = std.fmt.parseInt(u64, s[0..i], 16) catch return fail("lsn sai");
    const lo = std.fmt.parseInt(u64, s[i + 1 ..], 16) catch return fail("lsn sai");
    return (hi << 32) | lo;
}

fn lsnText(buf: []u8, lsn: u64) []const u8 {
    return std.fmt.bufPrint(buf, "{X}/{X}", .{ lsn >> 32, lsn & 0xffffffff }) catch unreachable;
}

fn copyColumnList(cols: []const pgo.Column) ![]const u8 {
    var list: std.ArrayList(u8) = .empty;
    for (cols, 0..) |col, i| {
        if (i > 0) try list.appendSlice(gpa, ", ");
        try list.print(gpa, "{f}", .{sqllex.ident(col.name)});
    }
    return list.items;
}

fn seqName(dflt: []const u8) !?[]const u8 {
    const prefix = "nextval('";
    if (!std.mem.startsWith(u8, dflt, prefix)) return null;
    const rest = dflt[prefix.len..];
    const end = std.mem.indexOfScalar(u8, rest, '\'') orelse return null;
    return try gpa.dupe(u8, rest[0..end]);
}

fn loadColumns(sqlc: *c.PGconn, table: []const u8) ![]pgo.Column {
    const q = try std.fmt.allocPrint(gpa, "SELECT a.attname::text, a.atttypid::int8, a.atttypmod::int4, EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = a.attrelid AND a.attnum = ANY (i.indkey::int2[]) AND (i.indisreplident OR (i.indisprimary AND NOT EXISTS (SELECT 1 FROM pg_index j WHERE j.indrelid = a.attrelid AND j.indisreplident)))), COALESCE((SELECT pg_get_expr(d.adbin, d.adrelid) FROM pg_attrdef d WHERE d.adrelid = a.attrelid AND d.adnum = a.attnum), '') FROM pg_attribute a WHERE a.attrelid = '\"{s}\"'::regclass AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' ORDER BY a.attnum", .{table});
    const res = c.PQexec(sqlc, zstr(q).ptr) orelse return fail("PQexec returned null");
    defer c.PQclear(res);
    try pqCheck(res, c.PGRES_TUPLES_OK);
    const n: usize = @intCast(c.PQntuples(res));
    const cols = try gpa.alloc(pgo.Column, n);
    for (cols, 0..) |*col, i| {
        const ri: c_int = @intCast(i);
        const oid = std.fmt.parseInt(u32, cell(res, ri, 1), 10) catch return fail("oid sai");
        const dflt = cell(res, ri, 4);
        col.* = .{
            .name = try gpa.dupe(u8, cell(res, ri, 0)),
            .type_oid = oid,
            .typmod = std.fmt.parseInt(i32, cell(res, ri, 2), 10) catch return fail("typmod sai"),
            .is_key = cell(res, ri, 3)[0] == 't',
            .seq = try seqName(dflt),
        };
    }
    return cols;
}

fn parseTables(spec: []const u8, wtdo: bool) ![]Table {
    var list: std.ArrayList(Table) = .empty;
    var it = std.mem.splitScalar(u8, spec, ',');
    while (it.next()) |item| {
        const colon = std.mem.indexOfScalar(u8, item, ':') orelse return fail("tables must have the form name:appender");
        const w = item[colon + 1 ..];
        if (std.mem.eql(u8, w, "sql") and !wtdo) {
            std.debug.print("warning: table {s} uses the sql writer while duck.wtdo is off, treated as appender\n", .{item[0..colon]});
        } else if (std.mem.eql(u8, w, "bag")) {
            std.debug.print("warning: table {s} uses the removed bag writer, treated as appender\n", .{item[0..colon]});
        } else if (!std.mem.eql(u8, w, "appender") and !std.mem.eql(u8, w, "sql")) {
            return fail("table writer must be appender, or sql when duck.wtdo = on");
        }
        try list.append(gpa, .{ .name = item[0..colon] });
    }
    if (list.items.len == 0) return fail("tables is empty");
    return list.items;
}

fn crashAfterParts() void {
    const p = std.c.getenv("DUCK_TEST_CRASH_AFTER_PARTS") orelse return;
    if (!os.fileExists(p)) return;
    _ = os.unlink(p);
    std.debug.print("duck: test hook stops the process after partition commit\n", .{});
    os.killSelf();
}

fn parseBindings(self: *Repl, spec: []const u8) !void {
    if (spec.len == 0) return;
    var it = std.mem.splitScalar(u8, spec, ';');
    while (it.next()) |item| {
        var f = std.mem.splitScalar(u8, item, '|');
        const table = f.next() orelse return fail("binding sai");
        const part = f.next() orelse return fail("binding sai");
        const read = f.next() orelse return fail("binding sai");
        const only = f.next() orelse return fail("binding sai");
        if (f.next() != null) return fail("binding sai");
        const ti = self.tableIndex(table) orelse return fail("binding references a table not in tables");
        self.main.tables[ti].only = std.mem.eql(u8, only, "1");
        if (part.len == 0) {
            if (read.len != 0) return fail("read partition must match write partition");
            continue;
        }
        self.main.tables[ti].part = partIndex(self.parts, part) orelse return fail("binding references a partition that does not exist");
        if (!std.mem.eql(u8, read, part)) return fail("read partition must match write partition");
        self.main.tables[ti].read_part = self.main.tables[ti].part;
    }
}

pub const Config = struct {
    conn: []const u8,
    slot: []const u8,
    pub_name: []const u8,
    tables_spec: []const u8,
    partitions_spec: []const u8,
    bindings_spec: []const u8,
    db_path: []const u8,
    group_max: u64,
    endpos: u64,
    should_stop: ?*const fn () bool = null,
    wtdo: bool = false,
    enc_key: []const u8 = "",
    delay_stream: bool = false,
    memory_budget: u64 = 0,
};

fn sleepUnlessStopped(cfg: Config, seconds: u32) void {
    var i: u32 = 0;
    while (i < seconds * 10) : (i += 1) {
        if (cfg.should_stop) |stop| if (stop()) return;
        os.sleepMs(100);
    }
}

pub fn run(cfg: Config) !void {
    dblock.init();
    os.raiseOpenFileLimit();
    if (cfg.enc_key.len > 0 and !partmanager.setKey(cfg.enc_key)) return fail("the encryption key is not 64 hex characters");
    partmanager.mem_temp_base = cfg.db_path;
    var db: c.duckdb_database = undefined;
    const parts = try parsePartitions(cfg.partitions_spec);
    var slots: u64 = 3;
    for (parts) |p| slots += @as(u64, p.max_open);
    if (parts.len > 0) slots += @as(u64, duckonly_writer.bulk_workers);
    partmanager.configureMemory(cfg.memory_budget, slots);
    if (os.windows and replog.settings.log) return fail("duck.log is not supported on Windows");
    const standby = !os.windows and replog.settings.log and replog.settings.standby;
    var replica_start: replica.State = .{};
    if (standby) {
        // A replica's DuckDB files come from the primary: copy a snapshot before opening them.
        replica.setPrimaryInfo(cfg.conn);
        replica_start = replica.prepare(cfg.db_path, cfg.should_stop) catch |e| {
            if (e == error.Stopped) return;
            return fail("the replica cannot copy a snapshot from the primary");
        };
    }
    if (!openDuck(cfg.db_path, partmanager.instanceLimit(), "", false, &db)) return fail("cannot open the duckdb file");
    var dbc: c.duckdb_connection = undefined;
    if (!partmanager.connectFile(db, &dbc)) return fail("cannot connect to duckdb");
    const db_dir = std.fs.path.dirname(cfg.db_path) orelse ".";
    var repl = Repl{
        .main = .{ .db = dbc, .tables = try parseTables(cfg.tables_spec, cfg.wtdo) },
        .parts = parts,
        .db_dir = db_dir,
        .main_path = try std.fs.path.join(gpa, &.{ db_dir, std.fs.path.basename(cfg.db_path) }),
        .group_max = cfg.group_max,
        .endpos = cfg.endpos,
        .arena = std.heap.ArenaAllocator.init(gpa),
    };
    try parseBindings(&repl, cfg.bindings_spec);
    repl.ddl_enabled = repl.parts.len > 0;
    repl.ctx = .{ .main = &repl.main, .parts = repl.parts, .open_parts = &repl.open_parts, .db_dir = repl.db_dir, .main_path = repl.main_path, .sql_part_writes = cfg.wtdo, .open_sql = sqlOpenHook };
    try repl.exec("CREATE TABLE IF NOT EXISTS _meta(lsn BIGINT)");
    try repl.exec("INSERT INTO _meta SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM _meta)");
    if (repl.ddl_enabled) try repl.exec("CREATE TABLE IF NOT EXISTS _ddl(seq BIGINT, lsn BIGINT, stmt VARCHAR)");
    g_repl = &repl;
    defer {
        dblock.lock();
        g_repl = null;
        partmanager.g_ctx = null;
        dblock.unlock();
    }
    partmanager.g_ctx = &repl.ctx;
    if (!os.windows and replog.settings.log) replsrc.init();
    if (!os.windows and replog.settings.log and !standby) {
        wlog.g_db_path = cfg.db_path;
        replsrc.cleanSnapshots();
        if (!wlog.openPrimary(cfg.db_path, cfg.enc_key)) return fail("cannot open the duck log (duck.log = on)");
    }
    if (standby) sqlendpoint.g_readonly = true;
    const sock_path = std.fmt.allocPrint(gpa, "{s}.sock", .{cfg.db_path}) catch return fail("out of memory");
    _ = sqlendpoint.start(.{ .path = sock_path, .db = db, .dir = db_dir });
    defer sqlendpoint.stop();

    if (standby) {
        // A replica does not stream from Postgres: tables outside wtdo are read from the
        // standby's own heap (route.c), and DuckDB follows the primary through the duck log.
        const how = replica.run(cfg.db_path, cfg.enc_key, replica_start, cfg.should_stop) catch |e| {
            std.debug.print("duck: replica stopped with error {s}\n", .{@errorName(e)});
            return fail("the replica stopped");
        };
        return switch (how) {
            .stopped => {},
            .promoted => fail("promoted; restarting as the primary"),
            .resnapshot => fail("restarting to copy a new snapshot"),
        };
    }

    if (cfg.delay_stream) sleepUnlessStopped(cfg, retry_seconds);
    while (true) {
        if (cfg.should_stop) |stop| if (stop()) return;
        repl.stream(cfg) catch |err| {
            std.debug.print("duck: stream stopped with error {s}, retrying in {d} seconds\n", .{ @errorName(err), retry_seconds });
            repl.abortAttempt();
            sleepUnlessStopped(cfg, retry_seconds);
            continue;
        };
        return;
    }
}
