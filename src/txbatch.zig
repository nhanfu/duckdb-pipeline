//! Ghép thông điệp pgoutput thành transaction và sinh câu lệnh DuckDB.
//! Dispatcher đưa từng entry của stream vào `feed`; khi gặp Commit nhận được `Tx`.
const std = @import("std");
const pg = @import("pgoutput.zig");
const sqlgen = @import("sqlgen.zig");
const ddl = @import("ddl.zig");
const append_mod = @import("append.zig");
const pgtext = @import("pgtext.zig");
const Allocator = std.mem.Allocator;

pub const ddl_log_table = "_ddl_log";

pub const max_run_rows: usize = 10000;
pub const max_run_bytes: usize = 8 << 20;

pub const Error = error{ UnknownRelation, NotInTransaction, BadRelationMessage, BadDdlRow } ||
    pg.DecodeError || sqlgen.Error || ddl.Error;

/// Gọi khi gặp OID chưa có trong cache (dispatcher bắt đầu giữa chừng): trả thông điệp Relation thô.
pub const RelLoader = struct {
    ctx: ?*anyopaque = null,
    load: *const fn (ctx: ?*anyopaque, oid: u32) ?[]const u8,
};

pub const Tx = struct {
    /// Câu lệnh theo thứ tự áp dụng. Bộ nhớ thuộc về assembler, hợp lệ đến lần `feed` kế tiếp.
    stmts: []const []u8,
    /// Các lô INSERT có thể thay bằng appender: `at` là chỉ số trong `stmts` mà lô thay thế.
    apps: []const append_mod.Append = &.{},
    end_lsn: u64,
    /// `false`: đoạn giữa của một transaction lớn, chưa commit. Bộ nhớ được giải phóng sau khi áp dụng.
    final: bool = true,
};

pub const Assembler = struct {
    gpa: Allocator,
    ctx: sqlgen.Ctx,
    loader: ?RelLoader,
    rel_arena: std.heap.ArenaAllocator,
    tx_arena: std.heap.ArenaAllocator,
    rels: std.AutoHashMapUnmanaged(u32, pg.Relation) = .empty,
    stmts: sqlgen.StmtList = .empty,
    run: std.ArrayList(u8) = .empty,
    run_head: []const u8 = "",
    run_rows: usize = 0,
    run_rel: ?pg.Relation = null,
    run_tuples: std.ArrayList(pg.Tuple) = .empty,
    apps: std.ArrayList(append_mod.Append) = .empty,
    in_tx: bool = false,
    done: bool = false, // `stmts` thuộc về Tx đã trả, cần dọn ở lần feed sau
    /// Số thông điệp dữ liệu bị bỏ qua vì nằm ngoài transaction (phần đầu stream bị XTRIM cắt giữa chừng).
    skipped_outside_tx: u64 = 0,
    tx_bytes: usize = 0,
    chunk_bytes: usize = 8 << 20,
    skip_before: u64 = 0,
    skip_tx: bool = false,
    append_all: bool = false,

    pub fn init(gpa: Allocator, ctx: sqlgen.Ctx, loader: ?RelLoader) Assembler {
        return .{
            .gpa = gpa,
            .ctx = ctx,
            .loader = loader,
            .rel_arena = std.heap.ArenaAllocator.init(gpa),
            .tx_arena = std.heap.ArenaAllocator.init(gpa),
        };
    }

    pub fn deinit(self: *Assembler) void {
        self.rels.deinit(self.gpa);
        self.rel_arena.deinit();
        self.tx_arena.deinit();
    }

    fn resetTx(self: *Assembler) void {
        self.tx_bytes = 0;
        self.stmts = .empty;
        self.run = .empty;
        self.run_head = "";
        self.run_rows = 0;
        self.run_rel = null;
        self.run_tuples = .empty;
        self.apps = .empty;
        _ = self.tx_arena.reset(.retain_capacity);
        self.done = false;
    }

    /// Lưu Relation, sao chép chuỗi vì `raw` thuộc về buffer của người gọi.
    fn cacheRelation(self: *Assembler, r: pg.Relation) !void {
        const ra = self.rel_arena.allocator();
        const cols = try ra.alloc(pg.Column, r.columns.len);
        for (r.columns, 0..) |c, i| cols[i] = .{
            .is_key = c.is_key,
            .name = try ra.dupe(u8, c.name),
            .type_oid = c.type_oid,
            .type_mod = c.type_mod,
        };
        try self.rels.put(self.gpa, r.oid, .{
            .oid = r.oid,
            .namespace = try ra.dupe(u8, r.namespace),
            .name = try ra.dupe(u8, r.name),
            .replica_identity = r.replica_identity,
            .columns = cols,
        });
    }

    fn relation(self: *Assembler, oid: u32) Error!pg.Relation {
        if (self.rels.get(oid)) |r| return r;
        const loader = self.loader orelse return error.UnknownRelation;
        const raw = loader.load(loader.ctx, oid) orelse return error.UnknownRelation;
        const m = try pg.decode(self.tx_arena.allocator(), raw);
        if (m != .relation) return error.BadRelationMessage;
        try self.cacheRelation(m.relation);
        return self.rels.get(oid).?;
    }

    fn addDdlRow(self: *Assembler, rel: pg.Relation, new: pg.Tuple) Error!void {
        const ta = self.tx_arena.allocator();
        for (rel.columns, 0..) |c, i| {
            if (!std.mem.eql(u8, c.name, "spec")) continue;
            const text = switch (new[i]) {
                .text => |t| t,
                else => return error.BadDdlRow,
            };
            const parsed = ddl.parseSpec(ta, text) catch return error.BadDdlRow;
            return ddl.translate(ta, self.ctx, parsed.value, &self.stmts);
        }
        return error.BadDdlRow;
    }

    /// Appender chỉ nhận các kiểu mà chuỗi text ép kiểu y hệt literal SQL: bool, int, text, varchar và mảng text.
/// Timestamp, numeric, jsonb, bpchar... đi đường SQL để giữ đúng ngữ nghĩa.
fn appendable(rel: pg.Relation) bool {
    for (rel.columns) |col| switch (col.type_oid) {
        16, 20, 21, 23, 25, 1043, 1009, 1015 => {},
        else => return false,
    };
    return true;
}

fn flushRun(self: *Assembler, ta: Allocator) Error!void {
        if (self.run_rows == 0) return;
        const at = self.stmts.items.len;
        try self.stmts.append(ta, if (self.append_all) "" else self.run.items);
        const rel = self.run_rel.?;
        const cells = try ta.alloc([]const ?[]const u8, self.run_tuples.items.len);
        const kinds = try ta.alloc(u8, rel.columns.len);
        for (rel.columns, kinds) |col, *k| k.* = if (col.type_oid == 1009 or col.type_oid == 1015) append_mod.kind_text_array else append_mod.kind_scalar;
        for (self.run_tuples.items, cells) |row, *out| {
            const line = try ta.alloc(?[]const u8, row.len);
            for (row, rel.columns, kinds, line) |v, col, kind, *cell| cell.* = switch (v) {
                .null => null,
                .text => |t| if (kind == append_mod.kind_text_array) t else if (pgtext.kindOf(col.type_oid) == .array) try pgtext.arrayCell(ta, t) else t,
                .unchanged, .binary => return error.BinaryUnsupported,
            };
            out.* = line;
        }
        if (self.append_all or appendable(rel)) {
            try self.apps.append(ta, .{ .at = at, .schema = rel.namespace, .table = rel.name, .ncols = rel.columns.len, .cells = cells, .kinds = kinds, .upsert = rel.replica_identity == 'd' });
        }
        self.run = .empty;
        self.run_head = "";
        self.run_rows = 0;
        self.run_rel = null;
        self.run_tuples = .empty;
    }

    fn appendRow(self: *Assembler, ta: Allocator, rel: pg.Relation, new: pg.Tuple, plain: bool) Error!void {
        try sqlgen.checkValues(rel, new);
        if (self.append_all) {
            if (self.run_rows > 0 and (self.run_rel.?.oid != rel.oid or self.run_rows >= max_run_rows)) try self.flushRun(ta);
        } else {
            const head = try sqlgen.insertHead(ta, self.ctx, rel, plain);
            const tuple = try sqlgen.insertTuple(ta, rel, new);
            const same = self.run_rows > 0 and std.mem.eql(u8, head, self.run_head);
            if (!same or self.run_rows >= max_run_rows or self.run.items.len >= max_run_bytes) {
                try self.flushRun(ta);
                self.run_head = head;
                try self.run.appendSlice(ta, head);
            } else {
                try self.run.appendSlice(ta, ", ");
            }
            try self.run.appendSlice(ta, tuple);
        }
        self.run_rows += 1;
        self.run_rel = rel;
        const kept = try ta.alloc(pg.Value, new.len);
        for (new, kept) |v, *dst| dst.* = switch (v) {
            .text => |t| .{ .text = try ta.dupe(u8, t) },
            .null => .null,
            .unchanged => .unchanged,
            .binary => |b| .{ .binary = try ta.dupe(u8, b) },
        };
        try self.run_tuples.append(ta, kept);
    }

    fn addInsert(self: *Assembler, ta: Allocator, rel: pg.Relation, new: pg.Tuple) Error!void {
        if (rel.replica_identity == 'f') {
            try self.flushRun(ta);
            try self.stmts.append(ta, try sqlgen.deleteStmt(ta, self.ctx, rel, new));
            try self.appendRow(ta, rel, new, true);
        } else {
            try self.appendRow(ta, rel, new, false);
        }
    }

    /// Đưa một thông điệp thô vào. Trả về `Tx` khi gặp Commit.
    pub fn feed(self: *Assembler, raw: []const u8) Error!?Tx {
        if (self.done) self.resetTx();
        const ta = self.tx_arena.allocator();
        const msg = try pg.decode(ta, raw);
        switch (msg) {
            .insert, .update, .delete, .truncate => if (self.in_tx) {
                if (self.skip_tx) return null;
                self.tx_bytes += raw.len;
            },
            else => {},
        }
        switch (msg) {
            .begin => |b| {
                self.resetTx();
                self.in_tx = true;
                self.skip_tx = self.skip_before > 0 and b.final_lsn < self.skip_before;
            },
            .relation => |r| try self.cacheRelation(r),
            .insert => |m| {
                if (!self.in_tx) {
                    self.skipped_outside_tx += 1;
                    return null;
                }
                const rel = try self.relation(m.rel_oid);
                if (std.mem.eql(u8, rel.name, ddl_log_table)) {
                    try self.flushRun(ta);
                    try self.addDdlRow(rel, m.new);
                } else {
                    try self.addInsert(ta, rel, m.new);
                }
            },
            .update => |m| {
                if (!self.in_tx) {
                    self.skipped_outside_tx += 1;
                    return null;
                }
                try self.flushRun(ta);
                const rel = try self.relation(m.rel_oid);
                if (!std.mem.eql(u8, rel.name, ddl_log_table)) try sqlgen.update(ta, self.ctx, rel, m.old, m.new, &self.stmts);
            },
            .delete => |m| {
                if (!self.in_tx) {
                    self.skipped_outside_tx += 1;
                    return null;
                }
                try self.flushRun(ta);
                const rel = try self.relation(m.rel_oid);
                if (!std.mem.eql(u8, rel.name, ddl_log_table)) try sqlgen.delete(ta, self.ctx, rel, m.old, &self.stmts);
            },
            .truncate => |m| {
                if (!self.in_tx) {
                    self.skipped_outside_tx += 1;
                    return null;
                }
                try self.flushRun(ta);
                for (m.rel_oids) |oid| {
                    const rel = try self.relation(oid);
                    if (!std.mem.eql(u8, rel.name, ddl_log_table)) try sqlgen.truncate(ta, self.ctx, rel, &self.stmts);
                }
            },
            .commit => |c| {
                if (!self.in_tx) {
                    self.skipped_outside_tx += 1;
                    return null;
                }
                if (self.skip_tx) {
                    self.skip_tx = false;
                    self.in_tx = false;
                    self.done = true;
                    return .{ .stmts = &.{}, .end_lsn = c.end_lsn };
                }
                try self.flushRun(ta);
                self.in_tx = false;
                self.done = true;
                return .{ .stmts = self.stmts.items, .apps = self.apps.items, .end_lsn = c.end_lsn };
            },
            .ignored => {},
        }
        if (self.in_tx and !self.skip_tx and self.tx_bytes >= self.chunk_bytes) {
            try self.flushRun(ta);
            self.done = true;
            return .{ .stmts = self.stmts.items, .apps = self.apps.items, .end_lsn = 0, .final = false };
        }
        return null;
    }
};

// ---------------- tests ----------------
const tu = @import("testutil.zig");

const user_cols = [_]tu.Col{ .{ .name = "id", .oid = 23, .key = true }, .{ .name = "name", .oid = 25, .key = false } };

fn feedAll(asm_: *Assembler, a: Allocator, msgs: []const []u8) !?Tx {
    var last: ?Tx = null;
    for (msgs) |m| {
        if (try asm_.feed(m)) |tx| last = tx;
        _ = a;
    }
    return last;
}

fn freeMsgs(a: Allocator, msgs: []const []u8) void {
    for (msgs) |m| a.free(m);
}

test "một transaction: insert, update, delete" {
    const a = std.testing.allocator;
    var asm_ = Assembler.init(a, .{}, null);
    defer asm_.deinit();
    const msgs = [_][]u8{
        try tu.begin(a, 100),
        try tu.relation(a, 7, "public", "users", 'd', &user_cols),
        try tu.insert(a, 7, &.{ .{ .text = "1" }, .{ .text = "an" } }),
        try tu.update(a, 7, null, &.{ .{ .text = "1" }, .{ .text = "binh" } }),
        try tu.delete(a, 7, &.{.{ .text = "1" }}),
        try tu.commit(a, 120),
    };
    defer freeMsgs(a, &msgs);
    const tx = (try feedAll(&asm_, a, &msgs)).?;
    try std.testing.expectEqual(@as(u64, 120), tx.end_lsn);
    try std.testing.expectEqual(@as(usize, 3), tx.stmts.len);
    try std.testing.expect(std.mem.startsWith(u8, tx.stmts[0], "INSERT OR REPLACE INTO \"node\".\"public\".\"users\""));
    try std.testing.expectEqualStrings("UPDATE \"node\".\"public\".\"users\" SET \"id\" = '1', \"name\" = 'binh' WHERE \"id\" = '1'", tx.stmts[1]);
    try std.testing.expectEqualStrings("DELETE FROM \"node\".\"public\".\"users\" WHERE \"id\" = '1'", tx.stmts[2]);
}

test "Tx liên tiếp không rò rỉ trạng thái, relation được giữ qua transaction" {
    const a = std.testing.allocator;
    var asm_ = Assembler.init(a, .{}, null);
    defer asm_.deinit();
    const m1 = [_][]u8{
        try tu.begin(a, 1), try tu.relation(a, 7, "public", "users", 'd', &user_cols),
        try tu.insert(a, 7, &.{ .{ .text = "1" }, .{ .text = "a" } }), try tu.commit(a, 16),
    };
    defer freeMsgs(a, &m1);
    const m2 = [_][]u8{
        try tu.begin(a, 20), // không gửi lại Relation
        try tu.insert(a, 7, &.{ .{ .text = "2" }, .{ .text = "b" } }), try tu.commit(a, 40),
    };
    defer freeMsgs(a, &m2);
    const t1 = (try feedAll(&asm_, a, &m1)).?;
    try std.testing.expectEqual(@as(usize, 1), t1.stmts.len);
    const t2 = (try feedAll(&asm_, a, &m2)).?;
    try std.testing.expectEqual(@as(usize, 1), t2.stmts.len);
    try std.testing.expect(std.mem.indexOf(u8, t2.stmts[0], "'2'") != null);
}

test "relation thiếu được nạp qua loader, không có loader thì lỗi" {
    const a = std.testing.allocator;
    const rel_raw = try tu.relation(a, 9, "public", "users", 'd', &user_cols);
    defer a.free(rel_raw);
    const S = struct {
        fn load(ctx: ?*anyopaque, oid: u32) ?[]const u8 {
            const raw: *const []u8 = @ptrCast(@alignCast(ctx.?));
            return if (oid == 9) raw.* else null;
        }
    };
    var asm_ = Assembler.init(a, .{}, .{ .ctx = @constCast(@ptrCast(&rel_raw)), .load = S.load });
    defer asm_.deinit();
    const msgs = [_][]u8{
        try tu.begin(a, 1),
        try tu.insert(a, 9, &.{ .{ .text = "5" }, .{ .text = "x" } }),
        try tu.commit(a, 16),
    };
    defer freeMsgs(a, &msgs);
    const tx = (try feedAll(&asm_, a, &msgs)).?;
    try std.testing.expectEqual(@as(usize, 1), tx.stmts.len);

    var bare = Assembler.init(a, .{}, null);
    defer bare.deinit();
    _ = try bare.feed(msgs[0]);
    try std.testing.expectError(error.UnknownRelation, bare.feed(msgs[1]));
}

test "dòng _ddl_log được dịch thành DDL, đứng trước DML cùng transaction" {
    const a = std.testing.allocator;
    var asm_ = Assembler.init(a, .{}, null);
    defer asm_.deinit();
    const ddl_cols = [_]tu.Col{ .{ .name = "id", .oid = 20, .key = true }, .{ .name = "spec", .oid = 3802, .key = false } };
    const spec =
        \\{"tag":"CREATE TABLE","schema":"public","name":"users","columns":[{"name":"id","type":"integer"},{"name":"name","type":"text"}],"pk":["id"]}
    ;
    const msgs = [_][]u8{
        try tu.begin(a, 1),
        try tu.relation(a, 5, "public", "_ddl_log", 'd', &ddl_cols),
        try tu.relation(a, 7, "public", "users", 'd', &user_cols),
        try tu.insert(a, 5, &.{ .{ .text = "1" }, .{ .text = spec } }),
        try tu.insert(a, 7, &.{ .{ .text = "1" }, .{ .text = "a" } }),
        try tu.commit(a, 16),
    };
    defer freeMsgs(a, &msgs);
    const tx = (try feedAll(&asm_, a, &msgs)).?;
    try std.testing.expectEqual(@as(usize, 3), tx.stmts.len);
    try std.testing.expect(std.mem.startsWith(u8, tx.stmts[0], "CREATE SCHEMA"));
    try std.testing.expect(std.mem.startsWith(u8, tx.stmts[1], "CREATE TABLE"));
    try std.testing.expect(std.mem.startsWith(u8, tx.stmts[2], "INSERT OR REPLACE"));
}

test "phần đầu stream bị cắt giữa transaction được bỏ qua êm" {
    const a = std.testing.allocator;
    var asm_ = Assembler.init(a, .{}, null);
    defer asm_.deinit();
    // I ... C của một transaction mà Begin đã bị XTRIM: bỏ qua, không lỗi
    const ins = try tu.insert(a, 7, &.{.{ .text = "1" }});
    defer a.free(ins);
    const cm = try tu.commit(a, 40);
    defer a.free(cm);
    try std.testing.expect((try asm_.feed(ins)) == null);
    try std.testing.expect((try asm_.feed(cm)) == null);
    try std.testing.expectEqual(@as(u64, 2), asm_.skipped_outside_tx);
    // transaction đầy đủ sau đó vẫn chạy bình thường
    const msgs = [_][]u8{
        try tu.begin(a, 50),
        try tu.relation(a, 7, "public", "users", 'd', &user_cols),
        try tu.insert(a, 7, &.{ .{ .text = "2" }, .{ .text = "b" } }),
        try tu.commit(a, 64),
    };
    defer freeMsgs(a, &msgs);
    const tx = (try feedAll(&asm_, a, &msgs)).?;
    try std.testing.expectEqual(@as(usize, 1), tx.stmts.len);
}

test "lỗi: thông điệp lạ, bị cắt cụt" {
    const a = std.testing.allocator;
    var asm_ = Assembler.init(a, .{}, null);
    defer asm_.deinit();
    try std.testing.expectError(error.UnknownMessage, asm_.feed("Z"));
    try std.testing.expectError(error.Truncated, asm_.feed("I\x00"));
}

test "Begin giữa chừng loại bỏ transaction dở dang" {
    const a = std.testing.allocator;
    var asm_ = Assembler.init(a, .{}, null);
    defer asm_.deinit();
    const msgs = [_][]u8{
        try tu.begin(a, 1),
        try tu.relation(a, 7, "public", "users", 'd', &user_cols),
        try tu.insert(a, 7, &.{ .{ .text = "1" }, .{ .text = "dở" } }),
        try tu.begin(a, 50), // tx cũ không có Commit (relay restart)
        try tu.insert(a, 7, &.{ .{ .text = "2" }, .{ .text = "ok" } }),
        try tu.commit(a, 64),
    };
    defer freeMsgs(a, &msgs);
    const tx = (try feedAll(&asm_, a, &msgs)).?;
    try std.testing.expectEqual(@as(usize, 1), tx.stmts.len);
    try std.testing.expect(std.mem.indexOf(u8, tx.stmts[0], "dở") == null);
}

test "INSERT liên tiếp cùng bảng được gom thành một lệnh nhiều dòng, update chặn việc gom" {
    const a = std.testing.allocator;
    var asm_ = Assembler.init(a, .{}, null);
    defer asm_.deinit();
    const msgs = [_][]u8{
        try tu.begin(a, 100),
        try tu.relation(a, 7, "public", "users", 'd', &user_cols),
        try tu.insert(a, 7, &.{ .{ .text = "1" }, .{ .text = "an" } }),
        try tu.insert(a, 7, &.{ .{ .text = "2" }, .{ .text = "binh" } }),
        try tu.insert(a, 7, &.{ .{ .text = "3" }, .{ .null_ = {} } }),
        try tu.update(a, 7, null, &.{ .{ .text = "1" }, .{ .text = "x" } }),
        try tu.insert(a, 7, &.{ .{ .text = "4" }, .{ .text = "dong" } }),
        try tu.commit(a, 120),
    };
    defer freeMsgs(a, &msgs);
    const tx = (try feedAll(&asm_, a, &msgs)).?;
    try std.testing.expectEqual(@as(usize, 3), tx.stmts.len);
    try std.testing.expect(std.mem.indexOf(u8, tx.stmts[0], "VALUES ('1', 'an'), ('2', 'binh'), ('3', NULL)") != null);
    try std.testing.expect(std.mem.startsWith(u8, tx.stmts[1], "UPDATE"));
    try std.testing.expect(std.mem.indexOf(u8, tx.stmts[2], "VALUES ('4', 'dong')") != null);
}

test "lô INSERT có cột mảng: appender nhận chuỗi list DuckDB" {
    const a = std.testing.allocator;
    var asm_ = Assembler.init(a, .{}, null);
    defer asm_.deinit();
    const arr_cols = [_]tu.Col{ .{ .name = "id", .oid = 23, .key = true }, .{ .name = "tags", .oid = 1009, .key = false } };
    const msgs = [_][]u8{
        try tu.begin(a, 100),
        try tu.relation(a, 9, "public", "t", 'd', &arr_cols),
        try tu.insert(a, 9, &.{ .{ .text = "1" }, .{ .text = "{a,\"b c\"}" } }),
        try tu.insert(a, 9, &.{ .{ .text = "2" }, .{ .text = "{x,NULL}" } }),
        try tu.commit(a, 120),
    };
    defer freeMsgs(a, &msgs);
    const tx = (try feedAll(&asm_, a, &msgs)).?;
    try std.testing.expectEqual(@as(usize, 1), tx.apps.len);
    try std.testing.expectEqualStrings("{a,\"b c\"}", tx.apps[0].cells[0][1].?);
    try std.testing.expectEqualStrings("{x,NULL}", tx.apps[0].cells[1][1].?);
    try std.testing.expectEqualStrings("1", tx.apps[0].cells[0][0].?);
}

test "run INSERT giữ giá trị khi buffer thông điệp bị ghi đè trước commit" {
    const a = std.testing.allocator;
    var asm_ = Assembler.init(a, .{}, null);
    defer asm_.deinit();
    const arr_cols = [_]tu.Col{ .{ .name = "id", .oid = 23, .key = true }, .{ .name = "tags", .oid = 1009, .key = false } };
    const msgs = [_][]u8{
        try tu.begin(a, 100),
        try tu.relation(a, 9, "public", "t", 'd', &arr_cols),
        try tu.insert(a, 9, &.{ .{ .text = "1" }, .{ .text = "{p,q}" } }),
    };
    defer freeMsgs(a, &msgs);
    for (msgs) |m| _ = try asm_.feed(m);
    @memset(msgs[2], 0xAA);
    const commit = try tu.commit(a, 120);
    defer a.free(commit);
    const tx = (try asm_.feed(commit)).?;
    try std.testing.expectEqualStrings("{p,q}", tx.apps[0].cells[0][1].?);
    try std.testing.expectEqualStrings("1", tx.apps[0].cells[0][0].?);
}

test "transaction lớn được tách thành chunk, tổng số dòng không đổi" {
    const a = std.testing.allocator;
    var asm_ = Assembler.init(a, .{}, null);
    defer asm_.deinit();
    asm_.chunk_bytes = 300;
    var msgs: std.ArrayList([]u8) = .empty;
    defer {
        for (msgs.items) |m| a.free(m);
        msgs.deinit(a);
    }
    try msgs.append(a, try tu.begin(a, 100));
    try msgs.append(a, try tu.relation(a, 7, "public", "users", 'd', &user_cols));
    var i: usize = 0;
    while (i < 50) : (i += 1) {
        var idb: [16]u8 = undefined;
        const id = try std.fmt.bufPrint(&idb, "{d}", .{i});
        try msgs.append(a, try tu.insert(a, 7, &.{ .{ .text = id }, .{ .text = "nguoi" } }));
    }
    try msgs.append(a, try tu.commit(a, 120));
    var chunks: usize = 0;
    var rows: usize = 0;
    var final_seen = false;
    for (msgs.items) |m| {
        if (try asm_.feed(m)) |tx| {
            for (tx.apps) |ap| rows += ap.cells.len;
            if (tx.final) {
                final_seen = true;
                try std.testing.expectEqual(@as(u64, 120), tx.end_lsn);
            } else {
                chunks += 1;
            }
        }
    }
    try std.testing.expect(chunks >= 2);
    try std.testing.expect(final_seen);
    try std.testing.expectEqual(@as(usize, 50), rows);
}

test "transaction đã áp dụng (final_lsn trước skip_before) bị bỏ qua, không sinh lệnh" {
    const a = std.testing.allocator;
    var asm_ = Assembler.init(a, .{}, null);
    defer asm_.deinit();
    asm_.skip_before = 500;
    const msgs = [_][]u8{
        try tu.begin(a, 100),
        try tu.relation(a, 7, "public", "users", 'd', &user_cols),
        try tu.insert(a, 7, &.{ .{ .text = "1" }, .{ .text = "an" } }),
        try tu.commit(a, 120),
    };
    defer freeMsgs(a, &msgs);
    const tx = (try feedAll(&asm_, a, &msgs)).?;
    try std.testing.expectEqual(@as(usize, 0), tx.stmts.len);
    try std.testing.expectEqual(@as(usize, 0), tx.apps.len);
    try std.testing.expect(tx.final);
}

test "node appender (append_all): mọi INSERT đi qua append kể cả kiểu không appendable, không sinh SQL" {
    const a = std.testing.allocator;
    var asm_ = Assembler.init(a, .{}, null);
    defer asm_.deinit();
    asm_.append_all = true;
    const ts_cols = [_]tu.Col{ .{ .name = "id", .oid = 23, .key = true }, .{ .name = "at", .oid = 1184, .key = false } };
    const msgs = [_][]u8{
        try tu.begin(a, 100),
        try tu.relation(a, 7, "public", "ticks", 'd', &ts_cols),
        try tu.insert(a, 7, &.{ .{ .text = "1" }, .{ .text = "2026-12-07 10:00:00+07" } }),
        try tu.insert(a, 7, &.{ .{ .text = "2" }, .{ .text = "2026-12-07 10:00:01+07" } }),
        try tu.commit(a, 120),
    };
    defer freeMsgs(a, &msgs);
    const tx = (try feedAll(&asm_, a, &msgs)).?;
    try std.testing.expectEqual(@as(usize, 1), tx.stmts.len);
    try std.testing.expectEqualStrings("", tx.stmts[0]);
    try std.testing.expectEqual(@as(usize, 1), tx.apps.len);
    try std.testing.expectEqual(@as(usize, 0), tx.apps[0].at);
    try std.testing.expectEqual(@as(usize, 2), tx.apps[0].cells.len);
    try std.testing.expectEqualStrings("2026-12-07 10:00:00+07", tx.apps[0].cells[0][1].?);
}
