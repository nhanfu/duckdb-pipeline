//! Ghép thông điệp pgoutput thành transaction và sinh câu lệnh DuckDB.
//! Dispatcher đưa từng entry của stream vào `feed`; khi gặp Commit nhận được `Tx`.
const std = @import("std");
const pg = @import("pgoutput.zig");
const sqlgen = @import("sqlgen.zig");
const ddl = @import("ddl.zig");
const Allocator = std.mem.Allocator;

pub const ddl_log_table = "_ddl_log";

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
    end_lsn: u64,
};

pub const Assembler = struct {
    gpa: Allocator,
    ctx: sqlgen.Ctx,
    loader: ?RelLoader,
    rel_arena: std.heap.ArenaAllocator,
    tx_arena: std.heap.ArenaAllocator,
    rels: std.AutoHashMapUnmanaged(u32, pg.Relation) = .empty,
    stmts: sqlgen.StmtList = .empty,
    in_tx: bool = false,
    done: bool = false, // `stmts` thuộc về Tx đã trả, cần dọn ở lần feed sau
    /// Số thông điệp dữ liệu bị bỏ qua vì nằm ngoài transaction (phần đầu stream bị XTRIM cắt giữa chừng).
    skipped_outside_tx: u64 = 0,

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
        self.stmts = .empty;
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

    /// Đưa một thông điệp thô vào. Trả về `Tx` khi gặp Commit.
    pub fn feed(self: *Assembler, raw: []const u8) Error!?Tx {
        if (self.done) self.resetTx();
        const ta = self.tx_arena.allocator();
        const msg = try pg.decode(ta, raw);
        switch (msg) {
            .begin => {
                self.resetTx();
                self.in_tx = true;
            },
            .relation => |r| try self.cacheRelation(r),
            .insert => |m| {
                if (!self.in_tx) {
                    self.skipped_outside_tx += 1;
                    return null;
                }
                const rel = try self.relation(m.rel_oid);
                if (std.mem.eql(u8, rel.name, ddl_log_table)) try self.addDdlRow(rel, m.new) else try sqlgen.insert(ta, self.ctx, rel, m.new, &self.stmts);
            },
            .update => |m| {
                if (!self.in_tx) {
                    self.skipped_outside_tx += 1;
                    return null;
                }
                const rel = try self.relation(m.rel_oid);
                if (!std.mem.eql(u8, rel.name, ddl_log_table)) try sqlgen.update(ta, self.ctx, rel, m.old, m.new, &self.stmts);
            },
            .delete => |m| {
                if (!self.in_tx) {
                    self.skipped_outside_tx += 1;
                    return null;
                }
                const rel = try self.relation(m.rel_oid);
                if (!std.mem.eql(u8, rel.name, ddl_log_table)) try sqlgen.delete(ta, self.ctx, rel, m.old, &self.stmts);
            },
            .truncate => |m| {
                if (!self.in_tx) {
                    self.skipped_outside_tx += 1;
                    return null;
                }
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
                self.in_tx = false;
                self.done = true;
                return .{ .stmts = self.stmts.items, .end_lsn = c.end_lsn };
            },
            .ignored => {},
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
