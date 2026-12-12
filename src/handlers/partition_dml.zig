const std = @import("std");
const c = @import("c");
const sqllex = @import("../common/sqllex.zig");
const partsink = @import("../sink/partsink.zig");
const partmanager = @import("../common/partmanager.zig");
const partread = @import("partread.zig");
const sqlendpoint = @import("../common/sqlendpoint.zig");
const pgerr = @import("../common/pgerr.zig");
const partbounds = @import("partbounds.zig");
const writer = @import("duckonly_writer.zig");

const PartSink = partmanager.PartSink;
const Tok = sqllex.Tok;
const Out = sqlendpoint.Out;
const Col = partread.Col;

const upd_table = "temp.main.__duck_upd";

const Dml = struct {
    update: bool,
    table: []const u8,
    alias: []const u8,
    target: []const u8,
    sets: []const u8 = "",
    where: []const u8 = "",
    returning: ?[]const u8 = null,
};

const Set = struct { col: []const u8, expr: []const u8 };

const Pending = struct { dst: c.duckdb_connection, fc: []const Col, k: []const u8 };

fn start(sql: []const u8, t: Tok) usize {
    const off = @intFromPtr(t.text.ptr) - @intFromPtr(sql.ptr);
    return if (t.quoted) off - 1 else off;
}

fn sym(t: Tok, s: []const u8) bool {
    return !t.word and std.mem.eql(u8, t.text, s);
}

fn trimSql(s: []const u8) []const u8 {
    return std.mem.trim(u8, s, " \t\r\n;");
}

fn lexAll(sql: []const u8, a: std.mem.Allocator) ?[]Tok {
    var lx: sqllex.Lexer = .{ .sql = sql };
    var list: std.ArrayList(Tok) = .empty;
    while (lx.next()) |t| list.append(a, t) catch return null;
    return list.items;
}

fn parse(sql: []const u8, update: bool, a: std.mem.Allocator, why: *[]const u8) ?Dml {
    const toks = lexAll(sql, a) orelse {
        why.* = "partition: out of memory";
        return null;
    };
    var i: usize = 1;
    if (!update) {
        if (toks.len < 2 or !sqllex.kw(toks[1], "FROM")) {
            why.* = "partition: expected DELETE FROM <table>";
            return null;
        }
        i = 2;
    }
    if (i < toks.len and sqllex.kw(toks[i], "ONLY")) i += 1;
    if (i >= toks.len or !toks[i].word) {
        why.* = "partition: missing table name";
        return null;
    }
    const name_start = start(sql, toks[i]);
    var name = toks[i];
    i += 1;
    while (i + 1 < toks.len and sym(toks[i], ".") and toks[i + 1].word) {
        name = toks[i + 1];
        i += 2;
    }
    var alias = name.text;
    if (i < toks.len and sqllex.kw(toks[i], "AS")) i += 1;
    if (i < toks.len and toks[i].word and !sqllex.kw(toks[i], "SET") and !sqllex.kw(toks[i], "WHERE") and !sqllex.kw(toks[i], "USING") and !sqllex.kw(toks[i], "RETURNING")) {
        alias = toks[i].text;
        i += 1;
    }
    const target_end = if (i < toks.len) start(sql, toks[i]) else sql.len;
    var d: Dml = .{ .update = update, .table = name.text, .alias = alias, .target = trimSql(sql[name_start..target_end]) };
    if (update) {
        if (i >= toks.len or !sqllex.kw(toks[i], "SET")) {
            why.* = "partition: expected UPDATE <table> SET ...";
            return null;
        }
        i += 1;
    }
    const body_start = if (i < toks.len) start(sql, toks[i]) else sql.len;
    var where_start: ?usize = null;
    var where_kw: usize = sql.len;
    var ret_kw: usize = sql.len;
    var depth: usize = 0;
    var prev: ?Tok = null;
    while (i < toks.len) : (i += 1) {
        const t = toks[i];
        defer prev = t;
        if (sym(t, "(")) depth += 1;
        if (sym(t, ")") and depth > 0) depth -= 1;
        if (sym(t, "?") or (t.word and t.text.len > 0 and std.ascii.isDigit(t.text[0]) and prev != null and sym(prev.?, "$"))) {
            why.* = "partition: statements with bind parameters are not supported on partition tables";
            return null;
        }
        if (depth != 0) continue;
        if (where_start == null and ret_kw == sql.len and (sqllex.kw(t, "FROM") or sqllex.kw(t, "USING"))) {
            why.* = "partition: UPDATE ... FROM and DELETE ... USING are not supported on partition tables";
            return null;
        }
        if (where_start == null and ret_kw == sql.len and sqllex.kw(t, "WHERE")) {
            where_kw = start(sql, t);
            where_start = where_kw + t.text.len;
            continue;
        }
        if (ret_kw == sql.len and sqllex.kw(t, "RETURNING")) {
            ret_kw = start(sql, t);
            d.returning = trimSql(sql[ret_kw + t.text.len ..]);
            break;
        }
    }
    if (update) d.sets = trimSql(sql[body_start..@min(where_kw, ret_kw)]);
    const ws = where_start orelse {
        why.* = "";
        return d;
    };
    d.where = trimSql(sql[ws..ret_kw]);
    if (d.returning) |r| if (r.len == 0) {
        why.* = "partition: RETURNING needs a column list";
        return null;
    };
    return d;
}

fn parseSets(text: []const u8, a: std.mem.Allocator, why: *[]const u8) ?[]Set {
    const toks = lexAll(text, a) orelse return null;
    var list: std.ArrayList(Set) = .empty;
    var i: usize = 0;
    while (i < toks.len) {
        if (i + 1 >= toks.len or !toks[i].word or !sym(toks[i + 1], "=")) {
            why.* = "partition: UPDATE SET only supports <column> = <expression> assignments on partition tables";
            return null;
        }
        const col = toks[i].text;
        const e0 = i + 2;
        if (e0 >= toks.len) {
            why.* = "partition: missing value in UPDATE SET";
            return null;
        }
        var j = e0;
        var depth: usize = 0;
        while (j < toks.len) : (j += 1) {
            if (sym(toks[j], "(")) depth += 1;
            if (sym(toks[j], ")") and depth > 0) depth -= 1;
            if (depth == 0 and sym(toks[j], ",")) break;
        }
        const es = start(text, toks[e0]);
        const ee = if (j < toks.len) start(text, toks[j]) else text.len;
        const expr = trimSql(text[es..ee]);
        if (sqllex.kw(toks[e0], "DEFAULT") and j == e0 + 1) {
            why.* = "partition: UPDATE SET <column> = DEFAULT is not supported on partition tables";
            return null;
        }
        list.append(a, .{ .col = col, .expr = expr }) catch return null;
        i = if (j < toks.len) j + 1 else j;
    }
    if (list.items.len == 0) {
        why.* = "partition: UPDATE needs at least one SET assignment";
        return null;
    }
    return list.items;
}

fn reject(out: Out, msg: []const u8) bool {
    _ = out.frame('E', msg);
    return true;
}

fn rejectFmt(out: Out, comptime f: []const u8, args: anytype) bool {
    const msg = std.fmt.allocPrint(out.a, "partition: " ++ f, args) catch "partition: out of memory";
    return reject(out, msg);
}

fn findCol(cols: []const Col, name: []const u8) ?usize {
    for (cols, 0..) |col, i| if (std.ascii.eqlIgnoreCase(col.name, name)) return i;
    return null;
}

fn isIdentChar(ch: u8) bool {
    return std.ascii.isAlphanumeric(ch) or ch == '_';
}

fn wordAt(text: []const u8, i: usize, w: []const u8) bool {
    if (i + w.len > text.len) return false;
    if (i > 0 and isIdentChar(text[i - 1])) return false;
    if (i + w.len < text.len and isIdentChar(text[i + w.len])) return false;
    return std.ascii.eqlIgnoreCase(text[i .. i + w.len], w);
}

fn skipSpaces(text: []const u8, i: usize) usize {
    var j = i;
    while (j < text.len and text[j] == ' ') j += 1;
    return j;
}

fn rewriteTableoid(a: std.mem.Allocator, text: []const u8, repl: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < text.len) {
        if (wordAt(text, i, "tableoid")) {
            var j = i + "tableoid".len;
            const k = skipSpaces(text, j);
            if (k + 1 < text.len and text[k] == ':' and text[k + 1] == ':') {
                const m = skipSpaces(text, k + 2);
                if (wordAt(text, m, "regclass")) j = m + "regclass".len;
            }
            try out.appendSlice(a, repl);
            i = j;
            continue;
        }
        try out.append(a, text[i]);
        i += 1;
    }
    return out.items;
}

fn returningFor(a: std.mem.Allocator, sql: []const u8, ret_start: usize, repl: []const u8) ![]const u8 {
    const head = sql[0..ret_start];
    const tail = try rewriteTableoid(a, sql[ret_start..], repl);
    return std.fmt.allocPrint(a, "{s}{s}", .{ head, tail });
}

const Run = struct {
    out: Out,
    conn: c.duckdb_connection,
    repl: *partmanager.Ctx,
    pi: usize,
    d: Dml,
    sql: []const u8,
    txn: ?*writer.PartTxns,
    a: std.mem.Allocator,
    main_cols: []const writer.MainCol,
    key: []const u8,
    route: partbounds.Route,
    opened: std.ArrayList(*PartSink) = .empty,
    pending: std.ArrayList(Pending) = .empty,
    key_set: bool = false,
    sent_header: bool = false,
    count: u64 = 0,
    err: ?[]const u8 = null,

    fn fail(self: *Run, comptime f: []const u8, args: anytype) error{Dml} {
        self.err = std.fmt.allocPrint(self.a, "partition: " ++ f, args) catch "partition: out of memory";
        return error.Dml;
    }

    fn open(self: *Run, k: []const u8) error{Dml}!*PartSink {
        for (self.opened.items) |ps| {
            var buf: [96]u8 = undefined;
            const id = partmanager.partId(&buf, self.pi, k) catch return self.fail("key {s} is too long", .{k});
            if (std.mem.eql(u8, ps.id, id)) return ps;
        }
        const ps = self.repl.openSql(self.pi, k) catch return self.fail("cannot open the file of {s} = {s}", .{ self.key, k });
        self.opened.append(self.a, ps) catch {
            _ = partsink.endPart(ps, false);
            return self.fail("out of memory", .{});
        };
        return ps;
    }

    fn exec(self: *Run, conn: c.duckdb_connection, q: []const u8, k: []const u8) error{Dml}!void {
        if (partread.execOn(conn, q, self.a)) |e| return self.fail("{s} = {s}: {s}", .{ self.key, k, e });
    }

    fn query(self: *Run, conn: c.duckdb_connection, q: []const u8, k: []const u8, r: *c.duckdb_result) error{Dml}!void {
        const z = std.fmt.allocPrintSentinel(self.a, "{s}", .{q}, 0) catch return self.fail("out of memory", .{});
        if (c.duckdb_query(conn, z.ptr, r) != c.DuckDBSuccess) {
            defer c.duckdb_destroy_result(r);
            return self.fail("{s} = {s}: {s}", .{ self.key, k, std.mem.span(c.duckdb_result_error(r)) });
        }
    }

    fn emit(self: *Run, r: *c.duckdb_result) error{Dml}!void {
        if (sqlendpoint.hasTimestamptz(r)) return self.fail("RETURNING cannot return TIMESTAMPTZ columns through the endpoint yet", .{});
        if (!self.sent_header) {
            if (!sqlendpoint.sendHeader(self.out, r)) return self.fail("out of memory", .{});
            self.sent_header = true;
        }
        if (!sqlendpoint.sendRowFrames(self.out, r)) return self.fail("out of memory", .{});
    }

    fn routedName(self: *Run, kq: []const u8) error{Dml}![]const u8 {
        const e = self.route.expr(self.a, kq) catch return self.fail("out of memory", .{});
        return std.fmt.allocPrint(self.a, "({s})", .{e}) catch self.fail("out of memory", .{});
    }

    fn leafRet(self: *Run, ret: []const u8, repl: []const u8) error{Dml}![]const u8 {
        if (self.route.native == null) return ret;
        return rewriteTableoid(self.a, ret, repl) catch self.fail("out of memory", .{});
    }

    fn sqlFor(self: *Run, k: []const u8) error{Dml}![]const u8 {
        const ret = self.d.returning orelse return self.sql;
        if (self.route.native == null) return self.sql;
        const base = @intFromPtr(self.sql.ptr);
        const at = @intFromPtr(ret.ptr);
        if (at < base or at > base + self.sql.len) return self.sql;
        const lit = std.fmt.allocPrint(self.a, "'{s}'", .{k}) catch return self.fail("out of memory", .{});
        return returningFor(self.a, self.sql, at - base, lit) catch self.fail("out of memory", .{});
    }

    fn writeConn(self: *Run, ps: *PartSink) error{Dml}!c.duckdb_connection {
        return writer.writeConn(ps, self.txn, self.a) catch |e| self.fail("{s}", .{writer.errText(e)});
    }

    fn applyKey(self: *Run, k: []const u8) error{Dml}!void {
        const path = partmanager.partPath(self.repl.parts[self.pi], self.repl.db_dir, k) catch return self.fail("out of memory", .{});
        defer partmanager.gpa.free(path);
        if (partmanager.findOpen(self.repl.open_parts, self.pi, k) == null and !partmanager.fileExists(path)) return;
        const ps = try self.open(k);
        const fc = partread.columns(writer.findTxn(self.txn, ps) orelse ps.sink.db, null, self.d.table, self.a) orelse return self.fail("cannot read the columns of file {s}", .{path});
        if (fc.len == 0) return;
        const dst = try self.writeConn(ps);
        if (self.d.update) return self.updateKey(dst, fc, k);
        var r: c.duckdb_result = undefined;
        try self.query(dst, try self.sqlFor(k), k, &r);
        defer c.duckdb_destroy_result(&r);
        if (self.d.returning != null) {
            self.count += c.duckdb_row_count(&r);
            try self.emit(&r);
        } else self.count += c.duckdb_rows_changed(&r);
    }

    fn updateKey(self: *Run, dst: c.duckdb_connection, fc: []const Col, k: []const u8) error{Dml}!void {
        const a = self.a;
        self.pending.append(a, .{ .dst = dst, .fc = fc, .k = k }) catch return self.fail("out of memory", .{});
        var why: []const u8 = "";
        const sets = parseSets(self.d.sets, a, &why) orelse return self.fail("{s}", .{if (why.len > 0) why["partition: ".len..] else "out of memory"});
        var exprs = a.alloc(?[]const u8, fc.len) catch return self.fail("out of memory", .{});
        @memset(exprs, null);
        var key_set = false;
        for (sets) |st| {
            const ci = findCol(fc, st.col) orelse return self.fail("table {s} has no column {s}", .{ self.d.table, st.col });
            if (exprs[ci] != null) return self.fail("column {s} is assigned twice", .{st.col});
            exprs[ci] = st.expr;
            if (std.ascii.eqlIgnoreCase(fc[ci].name, self.key)) key_set = true;
        }
        var q: std.ArrayList(u8) = .empty;
        q.print(a, "CREATE OR REPLACE TEMP TABLE __duck_upd AS SELECT ", .{}) catch return self.fail("out of memory", .{});
        for (fc, exprs, 0..) |col, e, i| {
            if (i > 0) q.appendSlice(a, ", ") catch return self.fail("out of memory", .{});
            if (e) |x|
                q.print(a, "CAST(({s}) AS {s}) AS {s}", .{ x, col.type_name, writer.qi(a, col.name) }) catch return self.fail("out of memory", .{})
            else
                q.print(a, "{s}.{s}", .{ writer.qi(a, self.d.alias), writer.qi(a, col.name) }) catch return self.fail("out of memory", .{});
        }
        q.print(a, " FROM {s}{s}{s}", .{ self.d.target, if (self.d.where.len > 0) " WHERE " else "", self.d.where }) catch return self.fail("out of memory", .{});
        try self.exec(dst, q.items, k);
        const del = std.fmt.allocPrint(a, "DELETE FROM {s}{s}{s}", .{ self.d.target, if (self.d.where.len > 0) " WHERE " else "", self.d.where }) catch return self.fail("out of memory", .{});
        try self.exec(dst, del, k);
        self.key_set = key_set;
    }

    fn finishUpdate(self: *Run, dst: c.duckdb_connection, fc: []const Col, k: []const u8) error{Dml}!void {
        const a = self.a;
        const key_set = self.key_set;
        defer _ = partread.execOn(dst, "DROP TABLE IF EXISTS " ++ upd_table, a);
        const n_text = writer.scalarText(dst, "SELECT count(*) FROM " ++ upd_table, a) orelse return self.fail("cannot count the updated rows", .{});
        const n = std.fmt.parseInt(u64, n_text, 10) catch 0;
        const tq = writer.qi(a, self.d.table);
        const kq = writer.qi(a, fc[findCol(fc, self.key) orelse return self.fail("file {s} has no key column {s}", .{ k, self.key })].name);
        if (!key_set) {
            try self.exec(dst, std.fmt.allocPrint(a, "INSERT INTO {s} SELECT * FROM {s}", .{ tq, upd_table }) catch return self.fail("out of memory", .{}), k);
        } else {
            const rexpr = self.route.expr(a, kq) catch return self.fail("out of memory", .{});
            if (self.route.failingWhere(dst, a, upd_table, kq, rexpr)) |e| {
                self.err = e;
                return error.Dml;
            }
            var kr: c.duckdb_result = undefined;
            try self.query(dst, std.fmt.allocPrint(a, "SELECT DISTINCT {s} FROM {s}", .{ rexpr, upd_table }) catch return self.fail("out of memory", .{}), k, &kr);
            const nk: usize = @intCast(c.duckdb_row_count(&kr));
            const moved = a.alloc([]const u8, nk) catch {
                c.duckdb_destroy_result(&kr);
                return self.fail("out of memory", .{});
            };
            for (moved, 0..) |*m, i| {
                const v = c.duckdb_value_varchar(&kr, 0, i);
                m.* = if (v == null) "" else (a.dupe(u8, std.mem.span(v)) catch "");
                if (v != null) c.duckdb_free(v);
            }
            c.duckdb_destroy_result(&kr);
            for (moved) |k2| {
                if (!partmanager.validKey(k2)) return self.fail("value {s} = '{s}' is not valid", .{ self.key, k2 });
                const filter = std.fmt.allocPrint(a, "SELECT * FROM {s} WHERE {s} = {s}", .{ upd_table, rexpr, writer.sqlString(a, k2) catch "''" }) catch return self.fail("out of memory", .{});
                if (std.mem.eql(u8, k2, k)) {
                    try self.exec(dst, std.fmt.allocPrint(a, "INSERT INTO {s} {s}", .{ tq, filter }) catch return self.fail("out of memory", .{}), k);
                    continue;
                }
                try self.move(filter, dst, fc, k, k2);
            }
        }
        if (self.d.returning) |ret| {
            var r: c.duckdb_result = undefined;
            try self.query(dst, std.fmt.allocPrint(a, "SELECT {s} FROM {s} AS {s}", .{ try self.leafRet(ret, try self.routedName(kq)), upd_table, writer.qi(a, self.d.alias) }) catch return self.fail("out of memory", .{}), k, &r);
            defer c.duckdb_destroy_result(&r);
            try self.emit(&r);
        }
        self.count += n;
    }

    fn move(self: *Run, filter: []const u8, src: c.duckdb_connection, fc: []const Col, k: []const u8, k2: []const u8) error{Dml}!void {
        const ps2 = try self.open(k2);
        _ = writer.ensureTable(writer.mainDdl(self.conn, self.d.table, self.a), ps2, self.txn, self.d.table, self.main_cols, self.a) catch |e| return self.fail("write to file {s} = {s} failed: {s}", .{ self.key, k2, writer.errText(e) });
        const dst2 = try self.writeConn(ps2);
        var r: c.duckdb_result = undefined;
        try self.query(src, filter, k, &r);
        defer c.duckdb_destroy_result(&r);
        _ = writer.insertRows(dst2, self.d.table, fc, &r, null, self.a) catch |e| return self.fail("moving rows to file {s} = {s} failed: {s}", .{ self.key, k2, writer.errText(e) });
    }
};

fn readsPartition(req: sqlendpoint.Request, d: Dml, a: std.mem.Allocator) bool {
    var q: std.ArrayList(u8) = .empty;
    q.appendSlice(a, "SELECT 1") catch return false;
    if (d.update) {
        var why: []const u8 = "";
        if (parseSets(d.sets, a, &why)) |sets| for (sets) |st| {
            q.print(a, ", ({s})", .{st.expr}) catch return false;
        };
    }
    if (d.returning) |r| q.print(a, ", {s}", .{r}) catch return false;
    q.print(a, " FROM {s}", .{d.target}) catch return false;
    if (d.where.len > 0) q.print(a, " WHERE {s}", .{d.where}) catch return false;
    const n = partread.partitionRefs(req.ctx, req.conn, q.items, req.desc, a) orelse return false;
    return n > 1;
}

pub fn handle(req: sqlendpoint.Request, w: []const u8) bool {
    const repl = req.ctx;
    const out = req.out;
    const a = req.a;
    const update = std.ascii.eqlIgnoreCase(w, "UPDATE");
    var why: []const u8 = "";
    const d = parse(req.sql, update, a, &why) orelse {
        if (!partread.refsPartition(repl, req.sql)) return false;
        return reject(out, why);
    };
    const ti = partread.partTable(repl, d.table) orelse {
        if (!partread.refsPartition(repl, req.sql)) return false;
        return reject(out, "partition: writing to another table from data read from a partition table is not supported yet");
    };
    const pi = repl.main.tables[ti].part orelse return reject(out, "partition: table has no partition writer");
    if (!repl.writable(repl.main.tables[ti])) return reject(out, "partition: writing directly to a partition table through the endpoint requires only=on for the database or the table");
    const key = repl.parts[pi].key;
    if (readsPartition(req, d, a)) return reject(out, pgerr.make(a, pgerr.feature_not_supported, std.fmt.allocPrint(a, "duck: {s} on partition table \"{s}\" cannot read a partition table in a subquery; each partition file is changed on its own and would see only its own rows", .{ w, d.table }) catch "duck: UPDATE and DELETE on partition tables cannot read a partition table in a subquery", null));
    const main_cols = writer.mainColumns(req.conn, d.table, a) orelse return reject(out, "partition: cannot read the column list");
    if (main_cols.len == 0) return rejectFmt(out, "table {s} does not exist in DuckDB yet", .{d.table});
    const key_idx = writer.findMain(main_cols, key) orelse return rejectFmt(out, "table {s} has no key column {s}", .{ d.table, key });
    const route = switch (partbounds.routeFor(a, req.desc, d.table, main_cols[key_idx].name, main_cols[key_idx].type_name)) {
        .ok => |r| r,
        .err => |e| return reject(out, e),
    };
    const keys = if (route.native) |t| blk: {
        var list: std.ArrayList([]const u8) = .empty;
        for (t.leaves) |l| if (l.scan) list.append(a, l.name) catch return reject(out, "partition: out of memory");
        break :blk list.items;
    } else blk: {
        if (d.where.len == 0) return rejectFmt(out, "{s} on partition table {s} needs WHERE {s} = constant or {s} IN (constants, ...); statements that touch every partition file are not supported", .{ w, d.table, key, key });
        const sel = std.fmt.allocPrint(a, "SELECT 1 FROM {s} WHERE {s}", .{ d.target, d.where }) catch return reject(out, "partition: out of memory");
        break :blk switch (partread.pinnedKeys(repl, req.conn, sel, a)) {
            .ok => |p| inner: {
                if (p.pi != pi) return reject(out, "partition: a statement can only use tables of the same partition");
                break :inner p.keys;
            },
            .err => |e| return rejectFmt(out, "{s} on partition table {s} needs WHERE {s} = constant or {s} IN (constants, ...) combined with AND; statements that touch every partition file are not supported ({s})", .{ w, d.table, key, key, e }),
        };
    };

    var run: Run = .{ .out = out, .conn = req.conn, .repl = repl, .pi = pi, .d = d, .sql = req.sql, .txn = if (req.in_txn) req.parts else null, .a = a, .main_cols = main_cols, .key = key, .route = route };
    var failed = false;
    for (keys) |k| {
        if (!partmanager.validKey(k)) {
            run.err = std.fmt.allocPrint(a, "partition: value {s} = '{s}' is not valid", .{ key, k }) catch "partition: invalid key";
            failed = true;
            break;
        }
        run.applyKey(k) catch {
            failed = true;
            break;
        };
    }
    if (!failed) for (run.pending.items) |pu| {
        run.finishUpdate(pu.dst, pu.fc, pu.k) catch {
            failed = true;
            break;
        };
    };
    if (failed) {
        for (run.opened.items) |ps| {
            _ = partsink.endPart(ps, false);
            partmanager.releaseTables(ps);
        }
        partsink.capParts(repl.open_parts, repl.parts, pi);
        if (run.txn) |t| t.failed = true;
        return reject(out, run.err orelse "partition: write failed");
    }
    var done: std.ArrayList(u8) = .empty;
    var commit_err: ?[]const u8 = null;
    for (run.opened.items) |ps| {
        if (commit_err != null) {
            _ = partsink.endPart(ps, false);
            continue;
        }
        if (!partsink.endPart(ps, true)) {
            commit_err = std.fmt.allocPrint(a, "partition: commit of file {s} failed; files already committed: [{s}]; the other files were rolled back", .{ ps.path, done.items }) catch "partition: commit failed";
            continue;
        }
        if (done.items.len > 0) done.appendSlice(a, ", ") catch {};
        done.appendSlice(a, ps.path) catch {};
    }
    partsink.capParts(repl.open_parts, repl.parts, pi);
    if (commit_err) |msg| return reject(out, msg);
    var tag_buf: [64]u8 = undefined;
    const tag = sqlendpoint.dmlTag(&tag_buf, w, run.count);
    if (d.returning != null and !run.sent_header) {
        var r: c.duckdb_result = undefined;
        defer c.duckdb_destroy_result(&r);
        const hdr_ret = if (run.route.native != null) (rewriteTableoid(a, d.returning.?, "''") catch d.returning.?) else d.returning.?;
        const q = std.fmt.allocPrintSentinel(a, "SELECT {s} FROM (SELECT * FROM {s} LIMIT 0) AS {s}", .{ hdr_ret, d.table, writer.qi(a, d.alias) }, 0) catch return reject(out, "partition: out of memory");
        if (c.duckdb_query(req.conn, q.ptr, &r) == c.DuckDBSuccess) _ = sqlendpoint.sendHeader(out, &r);
    }
    return out.frame('C', tag);
}
