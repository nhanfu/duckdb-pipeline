const std = @import("std");
const c = @import("c");
const dblock = @import("../common/dblock.zig");
const partmanager = @import("../common/partmanager.zig");
const pgo = @import("../common/pgoutput.zig");
const sqlendpoint = @import("../common/sqlendpoint.zig");
const pgerr = @import("../common/pgerr.zig");
const partbounds = @import("partbounds.zig");
const partsink = @import("../sink/partsink.zig");
const parquet_sink = @import("../sink/parquet_sink.zig");
const row_feed = @import("../sink/row_feed.zig");
const partread = @import("partread.zig");
const dw = @import("duckonly_writer.zig");

const gpa = std.heap.c_allocator;
const Kind = partmanager.Kind;
const Out = sqlendpoint.Out;
const PartSink = partmanager.PartSink;
const ParquetSink = parquet_sink.ParquetSink;
const Feed = row_feed.Feed;

const decode_rows: usize = 2048;
const cell_flush_bytes: usize = 8 * 1024 * 1024;
const signature = "PGCOPY\n\xff\r\n\x00";
const header_len: usize = signature.len + 8;

const Target = enum { partition, table };
const Format = enum { binary, csv };

const Sink = union(enum) {
    none,
    parquet: *ParquetSink,
    feed: *Feed,

    fn append(self: Sink, batch: row_feed.Batch) row_feed.Error!void {
        return switch (self) {
            .none => error.Feed,
            .parquet => |p| p.appendBatch(batch),
            .feed => |f| f.appendBatch(batch),
        };
    }

    fn errorText(self: Sink) []const u8 {
        return switch (self) {
            .none => "the COPY stream is closed",
            .parquet => |p| p.errorText(),
            .feed => |f| f.errorText(),
        };
    }

    fn destroy(self: Sink) void {
        switch (self) {
            .none => {},
            .parquet => |p| p.destroy(),
            .feed => |f| f.destroy(),
        }
    }
};

const CsvOpts = struct {
    delim: u8 = ',',
    quote: u8 = '"',
    escape: u8 = '"',
    header: bool = false,
    null_str: []const u8 = "",
};

const CsvState = enum { field_start, unquoted, quoted, quoted_quote, quoted_escape, cr };

const Span = struct { off: usize, len: isize };

pub const CopyIn = struct {
    arena: std.heap.ArenaAllocator,
    sink: Sink = .none,
    target: Target = .partition,
    format: Format = .binary,
    table: []const u8 = "",
    names: []const []const u8 = &.{},
    pi: usize = 0,
    main_cols: []const dw.MainCol = &.{},
    slots: []const ?usize = &.{},
    key_idx: usize = 0,
    desc: ?[]const u8 = null,
    route: partbounds.Route = .{ .table = "", .key = "" },
    kinds: []const Kind = &.{},
    values: []pgo.Value = &.{},
    pending: std.ArrayList(u8) = .empty,
    header_done: bool = false,
    trailer: bool = false,
    err: ?[]const u8 = null,
    csv: CsvOpts = .{},
    state: CsvState = .field_start,
    rec: std.ArrayList(u8) = .empty,
    ends: std.ArrayList(usize) = .empty,
    quoted: std.ArrayList(bool) = .empty,
    cur_quoted: bool = false,
    line: u64 = 0,
    cells: std.ArrayList(u8) = .empty,
    spans: std.ArrayList(Span) = .empty,
    batch: usize = 0,

    fn prefix(self: *const CopyIn) []const u8 {
        return if (self.target == .partition) "partition: " else "";
    }

    fn fail(self: *CopyIn, comptime f: []const u8, args: anytype) void {
        if (self.err == null) self.err = std.fmt.allocPrint(self.arena.allocator(), "{s}" ++ f, .{self.prefix()} ++ args) catch "COPY: out of memory";
        self.sink.destroy();
        self.sink = .none;
        self.freeBuffers();
    }

    fn freeBuffers(self: *CopyIn) void {
        self.pending.clearAndFree(gpa);
        self.rec.clearAndFree(gpa);
        self.ends.clearAndFree(gpa);
        self.quoted.clearAndFree(gpa);
        self.cells.clearAndFree(gpa);
        self.spans.clearAndFree(gpa);
    }
};

pub fn abort(cp: *CopyIn) void {
    cp.sink.destroy();
    cp.freeBuffers();
    var arena = cp.arena;
    arena.deinit();
    gpa.destroy(cp);
}

const Reader = struct {
    buf: []const u8,
    pos: usize = 0,

    fn bytes(self: *Reader, n: usize) ?[]const u8 {
        if (self.buf.len - self.pos < n) return null;
        const s = self.buf[self.pos .. self.pos + n];
        self.pos += n;
        return s;
    }

    fn int(self: *Reader, comptime T: type) ?T {
        const s = self.bytes(@sizeOf(T)) orelse return null;
        return std.mem.readInt(T, s[0..@sizeOf(T)], .big);
    }
};

fn kindFor(oid: u32) ?Kind {
    return switch (oid) {
        21 => .i16v,
        23 => .i32v,
        20 => .i64v,
        700 => .f32v,
        701 => .f64v,
        16 => .boolv,
        1560 => .bit1,
        1114 => .ts,
        1184 => .tstz,
        25, 1043, 1042, 19 => .text,
        else => null,
    };
}

fn csvKind(oid: u32) Kind {
    return switch (oid) {
        21 => .i16v,
        23 => .i32v,
        20 => .i64v,
        700 => .f32v,
        701 => .f64v,
        16 => .boolv,
        1560 => .bit1,
        else => .text,
    };
}

fn kindLabel(kind: Kind) []const u8 {
    return switch (kind) {
        .i16v => "SMALLINT",
        .i32v => "INTEGER",
        .i64v => "BIGINT",
        .f32v => "REAL",
        .f64v => "DOUBLE",
        .boolv => "BOOLEAN",
        .bit1 => "BIT(1)",
        else => "VARCHAR",
    };
}

fn checkValue(kind: Kind, v: []const u8) ?[]const u8 {
    const want: ?usize = switch (kind) {
        .i16v => 2,
        .i32v, .f32v => 4,
        .i64v, .f64v, .ts, .tstz => 8,
        .boolv => 1,
        .bit1 => 5,
        else => null,
    };
    if (want) |n| if (v.len != n) return "binary COPY has a field with an invalid length";
    switch (kind) {
        .bit1 => if (std.mem.readInt(u32, v[0..4], .big) != 1) return "binary COPY only supports bit(1) values",
        .ts, .tstz => {
            const us = std.mem.readInt(i64, v[0..8], .big);
            if (us == std.math.maxInt(i64) or us == std.math.minInt(i64)) return "COPY does not support infinite timestamp values yet";
            if (us > std.math.maxInt(i64) - partsink.pg_epoch_us) return "binary COPY has a timestamp out of range";
        },
        .text => if (!std.unicode.utf8ValidateSlice(v)) return "binary COPY has text that is not valid UTF-8",
        else => {},
    }
    return null;
}

fn refuse(out: Out, msg: []const u8) bool {
    _ = out.frame('E', msg);
    return false;
}

fn refuseFmt(out: Out, comptime f: []const u8, args: anytype) bool {
    _ = partread.rejectFmt(out, f, args);
    return false;
}

fn parseBegin(cp: *CopyIn, payload: []const u8, oids: *std.ArrayList(u32)) bool {
    const a = cp.arena.allocator();
    var r: Reader = .{ .buf = payload };
    const tlen = r.int(u16) orelse return false;
    cp.table = a.dupe(u8, r.bytes(tlen) orelse return false) catch return false;
    const n = r.int(u16) orelse return false;
    const names = a.alloc([]const u8, n) catch return false;
    for (names) |*name| {
        const len = r.int(u16) orelse return false;
        name.* = a.dupe(u8, r.bytes(len) orelse return false) catch return false;
        oids.append(a, r.int(u32) orelse return false) catch return false;
    }
    cp.names = names;
    const opts = r.bytes(2) orelse return false;
    cp.target = switch (opts[0]) {
        'p' => .partition,
        't' => .table,
        else => return false,
    };
    cp.format = switch (opts[1]) {
        'b' => .binary,
        'c' => .csv,
        else => return false,
    };
    if (cp.format == .csv) {
        const ch = r.bytes(4) orelse return false;
        const nlen = r.int(u16) orelse return false;
        cp.csv = .{
            .delim = ch[0],
            .quote = ch[1],
            .escape = ch[2],
            .header = ch[3] != 0,
            .null_str = a.dupe(u8, r.bytes(nlen) orelse return false) catch return false,
        };
    }
    return r.pos == payload.len and n > 0;
}

pub fn begin(out: Out, conn: c.duckdb_connection, payload: []const u8, desc: ?[]const u8) ?*CopyIn {
    const cp = gpa.create(CopyIn) catch {
        _ = out.frame('E', "COPY: out of memory");
        return null;
    };
    cp.* = .{ .arena = std.heap.ArenaAllocator.init(gpa) };
    if (desc) |d| cp.desc = cp.arena.allocator().dupe(u8, d) catch {
        _ = out.frame('E', "COPY: out of memory");
        abort(cp);
        return null;
    };
    if (prepare(cp, out, conn, payload)) return cp;
    abort(cp);
    return null;
}

fn prepare(cp: *CopyIn, out: Out, conn: c.duckdb_connection, payload: []const u8) bool {
    const a = cp.arena.allocator();
    var oids: std.ArrayList(u32) = .empty;
    if (!parseBegin(cp, payload, &oids)) return refuse(out, "COPY: invalid COPY request");
    const kinds = a.alloc(Kind, cp.names.len) catch return refuse(out, "COPY: out of memory");
    const cols = a.alloc(row_feed.Column, cp.names.len) catch return refuse(out, "COPY: out of memory");
    for (cp.names, oids.items, 0..) |cn, oid, j| {
        kinds[j] = if (cp.format == .csv) csvKind(oid) else kindFor(oid) orelse return refuseFmt(out, "COPY does not support column type OID {d} (column {s})", .{ oid, cn });
        cols[j] = .{ .name = std.fmt.allocPrint(a, "c{d}", .{j}) catch return refuse(out, "COPY: out of memory"), .kind = kinds[j] };
    }
    cp.kinds = kinds;
    cp.values = a.alloc(pgo.Value, decode_rows * kinds.len) catch return refuse(out, "COPY: out of memory");
    return switch (cp.target) {
        .partition => preparePartition(cp, out, conn, cols),
        .table => prepareTable(cp, out, conn, cols),
    };
}

fn prepareTable(cp: *CopyIn, out: Out, conn: c.duckdb_connection, cols: []const row_feed.Column) bool {
    const a = cp.arena.allocator();
    if (partmanager.g_ctx) |repl| {
        if (partread.partTable(repl, cp.table) != null) return refuseFmt(out, "table {s} is a partition table", .{cp.table});
    }
    var q: std.ArrayList(u8) = .empty;
    q.print(a, "INSERT INTO {s} (", .{dw.qi(a, cp.table)}) catch return refuse(out, "COPY: out of memory");
    for (cp.names, 0..) |cn, j| q.print(a, "{s}{s}", .{ if (j > 0) ", " else "", dw.qi(a, cn) }) catch return refuse(out, "COPY: out of memory");
    q.appendSlice(a, ") SELECT ") catch return refuse(out, "COPY: out of memory");
    for (cols, 0..) |col, j| q.print(a, "{s}{s}", .{ if (j > 0) ", " else "", col.name }) catch return refuse(out, "COPY: out of memory");
    const feed = Feed.create(cols) catch return refuse(out, "COPY: out of memory");
    cp.sink = .{ .feed = feed };
    var src_buf: [64]u8 = undefined;
    q.print(a, " FROM {s}", .{feed.source(&src_buf)}) catch return refuse(out, "COPY: out of memory");
    feed.run(conn, q.items) catch return refuse(out, "COPY: cannot start the COPY stream into DuckDB");
    return out.frame('C', "COPY");
}

fn preparePartition(cp: *CopyIn, out: Out, conn: c.duckdb_connection, cols: []const row_feed.Column) bool {
    const a = cp.arena.allocator();
    const repl = partmanager.g_ctx orelse return refuse(out, "partition: the replicator is not running");
    const ti = partread.partTable(repl, cp.table) orelse return refuseFmt(out, "table {s} is not a partition table", .{cp.table});
    const mt = repl.main.tables[ti];
    dblock.lock();
    defer dblock.unlock();
    if (cp.desc == null) if (partread.declaredTable(repl, conn, cp.table, a)) |name| return refuseFmt(out, "table {s} is partitioned in Postgres; read and write it through Postgres so that its partition bounds apply", .{name});
    cp.pi = mt.part orelse return refuse(out, "partition: table has no partition writer");
    if (!repl.writable(mt)) return refuse(out, "partition: writing directly to a partition table through the endpoint requires only=on for the database or the table");
    cp.main_cols = dw.mainColumns(conn, cp.table, a) orelse return refuse(out, "partition: cannot read the column list");
    if (cp.main_cols.len == 0) return refuseFmt(out, "table {s} does not exist in DuckDB yet", .{cp.table});
    const key = repl.parts[cp.pi].key;
    cp.key_idx = dw.findMain(cp.main_cols, key) orelse return refuseFmt(out, "table {s} has no key column {s}", .{ cp.table, key });
    cp.route = switch (partbounds.routeFor(a, cp.desc, cp.table, cp.main_cols[cp.key_idx].name, cp.main_cols[cp.key_idx].type_name)) {
        .ok => |r| r,
        .err => |e| return refuse(out, e),
    };
    if (!dw.snapshotDone(conn, a)) return refuse(out, "partition: replicator has not finished the first snapshot yet, retry later");

    const slots = a.alloc(?usize, cp.main_cols.len) catch return refuse(out, "partition: out of memory");
    @memset(slots, null);
    for (cp.names, 0..) |cn, j| {
        const mi = dw.findMain(cp.main_cols, cn) orelse return refuseFmt(out, "table {s} has no column {s}", .{ cp.table, cn });
        if (slots[mi] != null) return refuseFmt(out, "column {s} appears twice", .{cn});
        slots[mi] = j;
    }
    cp.slots = slots;
    const sink = ParquetSink.open(repl.db_dir, cols) catch return refuse(out, "partition: cannot open the temporary parquet file for COPY");
    cp.sink = .{ .parquet = sink };
    return out.frame('C', "COPY");
}

pub fn data(cp: *CopyIn, payload: []const u8) void {
    if (cp.err != null or cp.trailer) return;
    switch (cp.format) {
        .binary => binaryData(cp, payload),
        .csv => csvData(cp, payload),
    }
}

fn binaryData(cp: *CopyIn, payload: []const u8) void {
    cp.pending.appendSlice(gpa, payload) catch return cp.fail("out of memory", .{});
    var r: Reader = .{ .buf = cp.pending.items };
    if (!cp.header_done) {
        const hdr = r.bytes(header_len) orelse return;
        if (!std.mem.eql(u8, hdr[0..signature.len], signature)) return cp.fail("binary COPY is missing the PGCOPY header", .{});
        const ext = std.mem.readInt(i32, hdr[signature.len + 4 ..][0..4], .big);
        if (ext < 0) return cp.fail("binary COPY has a negative header extension length", .{});
        _ = r.bytes(@intCast(ext)) orelse return;
        cp.header_done = true;
    }
    const n = cp.kinds.len;
    var rows: usize = 0;
    while (true) {
        const start = r.pos;
        const nf = r.int(i16) orelse break;
        if (nf == -1) {
            cp.trailer = true;
            break;
        }
        if (nf != n) return cp.fail("binary COPY has {d} fields, expected {d}", .{ nf, n });
        var complete = true;
        for (cp.kinds, 0..) |kind, i| {
            const len = r.int(i32) orelse {
                complete = false;
                break;
            };
            const slot = &cp.values[rows * n + i];
            if (len == -1) {
                slot.* = .null;
                continue;
            }
            if (len < 0) return cp.fail("binary COPY has a negative field length", .{});
            const v = r.bytes(@intCast(len)) orelse {
                complete = false;
                break;
            };
            if (checkValue(kind, v)) |msg| return cp.fail("{s}", .{msg});
            slot.* = .{ .binary = v };
        }
        if (!complete) {
            r.pos = start;
            break;
        }
        rows += 1;
        if (rows == decode_rows) {
            if (!flush(cp, rows)) return;
            rows = 0;
        }
    }
    if (rows > 0 and !flush(cp, rows)) return;
    if (cp.trailer) {
        cp.pending.clearAndFree(gpa);
        return;
    }
    const rest = cp.pending.items.len - r.pos;
    std.mem.copyForwards(u8, cp.pending.items[0..rest], cp.pending.items[r.pos..]);
    cp.pending.shrinkRetainingCapacity(rest);
}

fn flush(cp: *CopyIn, rows: usize) bool {
    cp.sink.append(.{ .rows = rows, .values = cp.values[0 .. rows * cp.kinds.len] }) catch {
        const text = cp.sink.errorText();
        if (cp.target == .partition)
            cp.fail("cannot write the temporary parquet file: {s}", .{text})
        else
            cp.fail("{s}", .{text});
        return false;
    };
    return true;
}

fn addBytes(cp: *CopyIn, bytes: []const u8) void {
    cp.rec.appendSlice(gpa, bytes) catch cp.fail("out of memory", .{});
}

fn endField(cp: *CopyIn) void {
    cp.ends.append(gpa, cp.rec.items.len) catch return cp.fail("out of memory", .{});
    cp.quoted.append(gpa, cp.cur_quoted) catch return cp.fail("out of memory", .{});
    cp.cur_quoted = false;
}

fn csvData(cp: *CopyIn, bytes: []const u8) void {
    const o = cp.csv;
    var i: usize = 0;
    while (i < bytes.len and cp.err == null and !cp.trailer) {
        switch (cp.state) {
            .cr => {
                if (bytes[i] == '\n') i += 1;
                cp.state = .field_start;
            },
            .field_start, .unquoted => {
                const stops = [_]u8{ o.delim, o.quote, '\n', '\r' };
                const j = std.mem.indexOfAnyPos(u8, bytes, i, &stops) orelse {
                    addBytes(cp, bytes[i..]);
                    i = bytes.len;
                    cp.state = .unquoted;
                    continue;
                };
                addBytes(cp, bytes[i..j]);
                const b = bytes[j];
                i = j + 1;
                if (b == o.quote) {
                    cp.cur_quoted = true;
                    cp.state = .quoted;
                } else if (b == o.delim) {
                    endField(cp);
                    cp.state = .field_start;
                } else {
                    endField(cp);
                    endRecord(cp);
                    cp.state = if (b == '\r') .cr else .field_start;
                }
            },
            .quoted => {
                const stops = [_]u8{ o.quote, o.escape };
                const j = std.mem.indexOfAnyPos(u8, bytes, i, &stops) orelse {
                    addBytes(cp, bytes[i..]);
                    i = bytes.len;
                    continue;
                };
                addBytes(cp, bytes[i..j]);
                i = j + 1;
                cp.state = if (bytes[j] == o.quote) .quoted_quote else .quoted_escape;
            },
            .quoted_quote => {
                if (o.escape == o.quote and bytes[i] == o.quote) {
                    addBytes(cp, bytes[i .. i + 1]);
                    i += 1;
                    cp.state = .quoted;
                } else cp.state = .unquoted;
            },
            .quoted_escape => {
                const b = bytes[i];
                if (b == o.quote or b == o.escape) {
                    addBytes(cp, bytes[i .. i + 1]);
                    i += 1;
                } else addBytes(cp, &.{o.escape});
                cp.state = .quoted;
            },
        }
    }
}

fn csvFinish(cp: *CopyIn) void {
    if (cp.err != null or cp.trailer) return;
    switch (cp.state) {
        .quoted, .quoted_escape => return cp.fail("CSV error on line {d}: unterminated quoted field", .{cp.line + 1}),
        .cr => {},
        .field_start => if (cp.ends.items.len > 0) {
            endField(cp);
            endRecord(cp);
        },
        .unquoted, .quoted_quote => {
            endField(cp);
            endRecord(cp);
        },
    }
    if (cp.err == null) _ = flushCsv(cp);
}

fn endRecord(cp: *CopyIn) void {
    if (cp.err != null) return;
    defer {
        cp.rec.clearRetainingCapacity();
        cp.ends.clearRetainingCapacity();
        cp.quoted.clearRetainingCapacity();
    }
    cp.line += 1;
    if (cp.csv.header) {
        cp.csv.header = false;
        return;
    }
    const n = cp.kinds.len;
    const nf = cp.ends.items.len;
    if (nf == 1 and !cp.quoted.items[0]) {
        const f0 = cp.rec.items[0..cp.ends.items[0]];
        if (std.mem.eql(u8, f0, "\\.")) {
            cp.trailer = true;
            return;
        }
        if (f0.len == 0 and n > 1) return;
    }
    if (nf != n) return cp.fail("CSV error on line {d}: Expected Number of Columns: {d} Found: {d}", .{ cp.line, n, nf });
    var start: usize = 0;
    for (cp.kinds, cp.ends.items, cp.quoted.items, 0..) |kind, e, q, j| {
        const f = cp.rec.items[start..e];
        start = e;
        if (!q and std.mem.eql(u8, f, cp.csv.null_str)) {
            cp.spans.append(gpa, .{ .off = 0, .len = -1 }) catch return cp.fail("out of memory", .{});
            continue;
        }
        const off = cp.cells.items.len;
        if (!convert(cp, kind, f)) {
            const shown = f[0..@min(f.len, 80)];
            return cp.fail("CSV error on line {d}, column {s}: Could not convert string \"{s}\" to {s}", .{ cp.line, cp.names[j], shown, kindLabel(kind) });
        }
        if (cp.err != null) return;
        cp.spans.append(gpa, .{ .off = off, .len = @intCast(cp.cells.items.len - off) }) catch return cp.fail("out of memory", .{});
    }
    cp.batch += 1;
    if (cp.batch == decode_rows or cp.cells.items.len >= cell_flush_bytes) _ = flushCsv(cp);
}

fn flushCsv(cp: *CopyIn) bool {
    if (cp.batch == 0) return true;
    for (cp.spans.items, 0..) |s, k| {
        cp.values[k] = if (s.len < 0) .null else .{ .binary = cp.cells.items[s.off..][0..@intCast(s.len)] };
    }
    const ok = flush(cp, cp.batch);
    cp.batch = 0;
    cp.spans.clearRetainingCapacity();
    cp.cells.clearRetainingCapacity();
    return ok;
}

fn putInt(cp: *CopyIn, comptime T: type, v: T) bool {
    var b: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &b, v, .big);
    cp.cells.appendSlice(gpa, &b) catch cp.fail("out of memory", .{});
    return true;
}

fn parseBool(s: []const u8) ?bool {
    if (s.len == 0) return null;
    const trues = [_][]const u8{ "t", "true", "y", "yes", "on", "1" };
    const falses = [_][]const u8{ "f", "false", "n", "no", "off", "0" };
    for (trues) |w| if (std.ascii.eqlIgnoreCase(s, w)) return true;
    for (falses) |w| if (std.ascii.eqlIgnoreCase(s, w)) return false;
    return null;
}

fn convert(cp: *CopyIn, kind: Kind, raw: []const u8) bool {
    const s = std.mem.trim(u8, raw, " \t");
    const numeric = switch (kind) {
        .i16v, .i32v, .i64v, .f32v, .f64v => true,
        else => false,
    };
    if (numeric and std.mem.indexOfScalar(u8, s, '_') != null) return false;
    switch (kind) {
        .i16v => return putInt(cp, i16, std.fmt.parseInt(i16, s, 10) catch return false),
        .i32v => return putInt(cp, i32, std.fmt.parseInt(i32, s, 10) catch return false),
        .i64v => return putInt(cp, i64, std.fmt.parseInt(i64, s, 10) catch return false),
        .f32v => {
            const v = std.fmt.parseFloat(f32, s) catch return false;
            return putInt(cp, u32, @bitCast(v));
        },
        .f64v => {
            const v = std.fmt.parseFloat(f64, s) catch return false;
            return putInt(cp, u64, @bitCast(v));
        },
        .boolv => {
            const v = parseBool(s) orelse return false;
            cp.cells.append(gpa, @intFromBool(v)) catch cp.fail("out of memory", .{});
            return true;
        },
        .bit1 => {
            const bit: u8 = if (std.mem.eql(u8, s, "1")) 0x80 else if (std.mem.eql(u8, s, "0")) 0 else return false;
            cp.cells.appendSlice(gpa, &.{ 0, 0, 0, 1, bit }) catch cp.fail("out of memory", .{});
            return true;
        },
        else => {
            if (!std.unicode.utf8ValidateSlice(raw)) return false;
            cp.cells.appendSlice(gpa, raw) catch cp.fail("out of memory", .{});
            return true;
        },
    }
}

fn projSql(cp: *CopyIn, path: []const u8, a: std.mem.Allocator) ![]const u8 {
    var q: std.ArrayList(u8) = .empty;
    try q.appendSlice(a, "SELECT ");
    for (cp.main_cols, cp.slots, 0..) |mc, t, i| {
        if (i > 0) try q.appendSlice(a, ", ");
        if (t) |j|
            try q.print(a, "CAST(c{d} AS {s}) AS {s}", .{ j, mc.type_name, dw.qi(a, mc.name) })
        else if (mc.default) |d|
            try q.print(a, "CAST(({s}) AS {s}) AS {s}", .{ d, mc.type_name, dw.qi(a, mc.name) })
        else
            try q.print(a, "NULL::{s} AS {s}", .{ mc.type_name, dw.qi(a, mc.name) });
    }
    try q.print(a, " FROM read_parquet({s}{s})", .{ try dw.sqlString(a, path), partmanager.parquetReadOpts() });
    return q.items;
}

fn keyList(conn: c.duckdb_connection, src: []const u8, rexpr: []const u8, a: std.mem.Allocator) ?[][]const u8 {
    const q = std.fmt.allocPrintSentinel(a, "SELECT DISTINCT {s} AS k FROM ({s}) AS __p ORDER BY k", .{ rexpr, src }, 0) catch return null;
    var r: c.duckdb_result = undefined;
    defer c.duckdb_destroy_result(&r);
    if (c.duckdb_query(conn, q.ptr, &r) != c.DuckDBSuccess) return null;
    const n: usize = @intCast(c.duckdb_row_count(&r));
    const keys = a.alloc([]const u8, n) catch return null;
    for (keys, 0..) |*k, i| k.* = dw.valueText(&r, 0, i, a) orelse return null;
    return keys;
}

pub fn end(out: Out, conn: c.duckdb_connection, cp: *CopyIn, a: std.mem.Allocator, txn: ?*dw.PartTxns) bool {
    defer abort(cp);
    switch (cp.format) {
        .binary => if (cp.err == null and !cp.trailer) cp.fail("binary COPY data is truncated", .{}),
        .csv => csvFinish(cp),
    }
    if (cp.err) |e| return out.frame('E', e);
    var tag_buf: [64]u8 = undefined;
    switch (cp.sink) {
        .none => return out.frame('E', "COPY: the COPY stream is closed"),
        .feed => |f| {
            f.close() catch return out.frame('E', f.errorText());
            return out.frame('C', std.fmt.bufPrint(&tag_buf, "COPY {d}", .{f.rows}) catch "COPY");
        },
        .parquet => |s| {
            const path = s.close() catch return partread.rejectFmt(out, "cannot write the temporary parquet file: {s}", .{s.errorText()});
            const total = s.rows;
            if (total == 0) return out.frame('C', "COPY 0");
            dblock.lock();
            defer dblock.unlock();
            return load(out, conn, cp, path, total, a, txn);
        },
    }
}

fn load(out: Out, conn: c.duckdb_connection, cp: *CopyIn, path: []const u8, total: u64, a: std.mem.Allocator, txn: ?*dw.PartTxns) bool {
    const repl = partmanager.g_ctx orelse return partread.reject(out, "partition: the replicator is not running");
    const kname = cp.main_cols[cp.key_idx].name;
    const src = projSql(cp, path, a) catch return partread.reject(out, "partition: out of memory");
    const rexpr = cp.route.expr(a, dw.qi(a, kname)) catch return partread.reject(out, "partition: out of memory");
    const from = std.fmt.allocPrint(a, "({s}) AS __p", .{src}) catch return partread.reject(out, "partition: out of memory");
    if (cp.route.failingWhere(conn, a, from, dw.qi(a, kname), rexpr)) |e| return partread.reject(out, e);
    const keys = keyList(conn, src, rexpr, a) orelse return partread.reject(out, "partition: cannot read the key list");
    for (keys) |k| if (!partmanager.validKey(k)) return partread.rejectFmt(out, "value {s} = '{s}' is not valid", .{ kname, k });

    var cols: std.ArrayList(u8) = .empty;
    for (cp.main_cols, 0..) |mc, i| {
        if (i > 0) cols.appendSlice(a, ", ") catch return partread.reject(out, "partition: out of memory");
        cols.appendSlice(a, dw.qi(a, mc.name)) catch return partread.reject(out, "partition: out of memory");
    }
    const ddl = dw.mainDdl(conn, cp.table, a);
    const workers = @max(1, @min(keys.len, dw.bulk_workers));
    const threads: usize = @min(dw.bulk_max_threads, @max(2, dw.bulk_total_threads / workers));
    const memory: []const u8 = partmanager.instanceLimit();
    var opened: std.ArrayList(*PartSink) = .empty;
    var jobs: std.ArrayList(dw.InsertJob) = .empty;
    var failed: ?[]const u8 = null;
    for (keys) |k| {
        const ps = repl.openSql(cp.pi, k) catch {
            failed = std.fmt.allocPrint(a, "partition: cannot open the file of {s} = {s}", .{ kname, k }) catch "partition: cannot open the file";
            break;
        };
        opened.append(a, ps) catch {
            _ = partsink.endPart(ps, false);
            failed = "partition: out of memory";
            break;
        };
        dw.clearErr();
        _ = dw.ensureTable(ddl, ps, txn, cp.table, cp.main_cols, a) catch |e| {
            failed = std.fmt.allocPrint(a, "partition: write to file {s} = {s} failed: {s}", .{ kname, k, dw.errText(e) }) catch "partition: file write failed";
            break;
        };
        const dst = if (txn != null) dw.writeConn(ps, txn, a) catch |e| {
            failed = std.fmt.allocPrint(a, "partition: write to file {s} = {s} failed: {s}", .{ kname, k, dw.errText(e) }) catch "partition: file write failed";
            break;
        } else ps.sink.db;
        const ins = std.fmt.allocPrint(a, "SET threads = {d}; SET memory_limit = '{s}'; INSERT INTO {s} ({s}) SELECT {s} FROM ({s}) AS __p WHERE {s} = {s}", .{ threads, memory, dw.qi(a, cp.table), cols.items, cols.items, src, rexpr, dw.sqlString(a, k) catch "''" }) catch {
            failed = "partition: out of memory";
            break;
        };
        jobs.append(a, .{ .key = k, .ps = ps, .conn = dst, .sql = ins }) catch {
            failed = "partition: out of memory";
            break;
        };
    }
    if (failed == null) dw.runInserts(jobs.items);
    if (failed == null) for (jobs.items) |j| {
        if (j.err) |e| {
            failed = std.fmt.allocPrint(a, "partition: write to file {s} = {s} failed: {s}", .{ kname, j.key, e }) catch "partition: file write failed";
            break;
        }
    };
    if (failed) |msg| {
        for (opened.items) |ps| {
            _ = partsink.endPart(ps, false);
            dw.restoreLimits(ps);
            partmanager.releaseTables(ps);
        }
        partsink.capParts(repl.open_parts, repl.parts, cp.pi);
        if (txn) |t| t.failed = true;
        return partread.reject(out, msg);
    }
    var done: std.ArrayList(u8) = .empty;
    for (opened.items, keys[0..opened.items.len]) |ps, k| {
        const committed = partsink.endPart(ps, failed == null);
        dw.restoreLimits(ps);
        if (failed != null) {
            partmanager.releaseTables(ps);
            continue;
        }
        if (!committed) {
            failed = std.fmt.allocPrint(a, "partition: commit of file {s} = {s} failed; files already committed: [{s}]; the other files were rolled back", .{ kname, k, done.items }) catch "partition: commit failed";
            continue;
        }
        if (done.items.len > 0) done.appendSlice(a, ", ") catch {};
        done.appendSlice(a, k) catch {};
    }
    partsink.capParts(repl.open_parts, repl.parts, cp.pi);
    if (failed) |msg| return partread.reject(out, msg);
    var tag_buf: [64]u8 = undefined;
    const tag = std.fmt.bufPrint(&tag_buf, "COPY {d}", .{total}) catch "COPY";
    return out.frame('C', tag);
}
