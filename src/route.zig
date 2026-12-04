//! Định tuyến đọc tới node (ADR 0002 mục 7, 10, 11): quy tắc chọn truy vấn, chạy trên node,
//! phân loại lỗi để rơi về Postgres, và chờ LSN cho read-after-write.
const std = @import("std");
const node_mod = @import("node.zig");
const config = @import("config.zig");
const Allocator = std.mem.Allocator;

/// Chỉ một câu lệnh: không có `;` ngoài dấu kết thúc. Dấu `;` trong chuỗi bị coi là nhiều câu (an toàn).
pub fn singleStatement(sql: []const u8) bool {
    const t = std.mem.trimEnd(u8, sql, " \t\r\n;");
    return std.mem.indexOfScalar(u8, t, ';') == null;
}

pub fn stripTrailing(sql: []const u8) []const u8 {
    return std.mem.trim(u8, sql, " \t\r\n;");
}

const volatile_words = [_][]const u8{ "nextval", "currval", "setval", "random", "pg_sleep", "txid_current", "gen_random_uuid", "clock_timestamp", "for update", "for share", "for no key update" };

/// Hàm volatile hoặc khóa dòng: phải đọc từ Postgres.
pub fn looksVolatile(sql: []const u8) bool {
    for (volatile_words) |w| if (std.ascii.findIgnoreCase(sql, w) != null) return true;
    return false;
}

pub fn startsWithSelect(sql: []const u8) bool {
    const t = std.mem.trimStart(u8, sql, " \t\r\n(");
    return std.ascii.startsWithIgnoreCase(t, "select") or std.ascii.startsWithIgnoreCase(t, "with") or std.ascii.startsWithIgnoreCase(t, "values");
}

pub const Action = enum { fallback, hard_error };

/// Lỗi dữ liệu thật thì trả lỗi; còn lại (cú pháp, hàm/bảng không có, node không với tới) rơi về Postgres.
pub fn classify(err: []const u8) Action {
    const data_errs = [_][]const u8{ "Conversion Error", "Out of Range Error", "Invalid Input Error", "Divide by zero", "Constraint Error" };
    for (data_errs) |d| if (std.mem.indexOf(u8, err, d) != null) return .hard_error;
    return .fallback;
}

pub const Rows = struct {
    a: Allocator,
    ncols: usize,
    nrows: usize,
    /// Row-major, null là NULL.
    /// Mỗi ô kết thúc bằng NUL để C đọc trực tiếp.
    cells: []?[:0]u8,

    pub fn get(self: *const Rows, row: usize, col: usize) ?[]const u8 {
        return self.cells[row * self.ncols + col];
    }

    pub fn deinit(self: *Rows) void {
        for (self.cells) |c| if (c) |s| self.a.free(s);
        self.a.free(self.cells);
    }
};

/// Chạy `sql` trên node, lấy toàn bộ kết quả dạng text. `as_json` trả mỗi dòng là một JSON object.
pub fn fetch(a: Allocator, nd: *node_mod.Node, sql: []const u8, as_json: bool) !Rows {
    const body = stripTrailing(sql);
    const wrapped = if (as_json)
        try std.fmt.allocPrint(a, "SELECT to_json(_duck_q)::VARCHAR FROM ({s}) AS _duck_q", .{body})
    else
        try std.fmt.allocPrint(a, "SELECT * FROM ({s}) AS _duck_q", .{body});
    defer a.free(wrapped);
    var r: node_mod.Node.Result = undefined;
    try nd.query(wrapped, &r);
    defer r.deinit();
    const nr = r.rows();
    const nc = r.cols();
    const cells = try a.alloc(?[:0]u8, nr * nc);
    var filled: usize = 0;
    errdefer {
        for (cells[0..filled]) |c| if (c) |s| a.free(s);
        a.free(cells);
    }
    for (0..nr) |row| {
        for (0..nc) |col| {
            if (r.text(col, row)) |t| {
                defer r.freeText(t);
                cells[filled] = try a.dupeSentinel(u8, t, 0);
            } else cells[filled] = null;
            filled += 1;
        }
    }
    return .{ .a = a, .ncols = nc, .nrows = nr, .cells = cells };
}

pub const WaitResult = enum { reached, timeout, interrupted };

/// Chờ tới khi `_sync_offset` của node đạt `lsn`. `sleep`/`now` do người gọi cấp để backend Postgres
/// có thể xử lý ngắt trong lúc chờ.
pub fn waitLsn(nd: *node_mod.Node, lsn: u64, timeout_ms: i64, ctx: ?*anyopaque, sleep: *const fn (?*anyopaque, i64) bool, now: *const fn () i64) !WaitResult {
    const deadline = now() + timeout_ms;
    while (true) {
        const off = try nd.readOffset();
        if (off.lsn >= lsn) return .reached;
        if (now() >= deadline) return .timeout;
        if (!sleep(ctx, 5)) return .interrupted;
    }
}

/// Tập kết nối node của một backend: round-robin, mở lười, bỏ kết nối hỏng.
pub const Pool = struct {
    gpa: Allocator,
    cfgs: []const config.Node,
    conns: []?*node_mod.Node,
    ext_dir: ?[]const u8,
    rr: usize = 0,

    pub fn init(gpa: Allocator, cfgs: []const config.Node, ext_dir: ?[]const u8) !Pool {
        const conns = try gpa.alloc(?*node_mod.Node, cfgs.len);
        @memset(conns, null);
        return .{ .gpa = gpa, .cfgs = cfgs, .conns = conns, .ext_dir = ext_dir };
    }

    pub fn deinit(self: *Pool) void {
        for (0..self.conns.len) |i| self.invalidate(i);
        self.gpa.free(self.conns);
    }

    pub fn invalidate(self: *Pool, i: usize) void {
        if (self.conns[i]) |n| {
            n.close();
            self.gpa.destroy(n);
        }
        self.conns[i] = null;
    }

    pub fn byName(self: *const Pool, name: []const u8) ?usize {
        for (self.cfgs, 0..) |c, i| if (std.mem.eql(u8, c.name, name)) return i;
        return null;
    }

    pub fn open(self: *Pool, i: usize) !*node_mod.Node {
        if (self.conns[i]) |n| return n;
        const n = try self.gpa.create(node_mod.Node);
        errdefer self.gpa.destroy(n);
        n.* = try node_mod.Node.open(self.cfgs[i], self.ext_dir);
        errdefer n.close();
        // Truy vấn không có schema đi vào `public` như trên Postgres.
        if (!n.remote) n.exec("USE node.public") catch try n.exec("USE node.main");
        self.conns[i] = n;
        return n;
    }

    pub const Pick = struct { idx: usize, nd: *node_mod.Node };

    /// Chọn node kế tiếp mở được. `error.NoNode` nếu không node nào dùng được.
    pub fn next(self: *Pool) error{NoNode}!Pick {
        if (self.cfgs.len == 0) return error.NoNode;
        var tried: usize = 0;
        while (tried < self.cfgs.len) : (tried += 1) {
            const i = self.rr % self.cfgs.len;
            self.rr +%= 1;
            if (self.open(i)) |nd| return .{ .idx = i, .nd = nd } else |_| {}
        }
        return error.NoNode;
    }
};

// ---------------- tests ----------------
test "singleStatement" {
    try std.testing.expect(singleStatement("SELECT 1"));
    try std.testing.expect(singleStatement("select * from t;  "));
    try std.testing.expect(!singleStatement("select 1; select 2"));
    try std.testing.expect(!singleStatement("select ';' as x")); // thận trọng: không route
}

test "looksVolatile và startsWithSelect" {
    try std.testing.expect(looksVolatile("select nextval('s')"));
    try std.testing.expect(looksVolatile("SELECT * FROM t FOR UPDATE"));
    try std.testing.expect(looksVolatile("select random()"));
    try std.testing.expect(!looksVolatile("select * from users where id = 1"));
    try std.testing.expect(startsWithSelect("  SELECT 1"));
    try std.testing.expect(startsWithSelect("with x as (select 1) select * from x"));
    try std.testing.expect(!startsWithSelect("update t set a = 1"));
}

test "classify lỗi: dữ liệu thật vs không hỗ trợ" {
    try std.testing.expectEqual(Action.fallback, classify("Parser Error: syntax error at or near \"::\""));
    try std.testing.expectEqual(Action.fallback, classify("Catalog Error: Scalar Function with name pg_foo does not exist!"));
    try std.testing.expectEqual(Action.fallback, classify("IO Error: could not connect"));
    try std.testing.expectEqual(Action.hard_error, classify("Conversion Error: Could not convert string 'x' to INT32"));
    try std.testing.expectEqual(Action.hard_error, classify("Out of Range Error: overflow"));
}

fn memCfg(name: []const u8) config.Node {
    return .{ .name = name, .uri = ":memory:", .token = null };
}

test "fetch: text, NULL, json, nhiều dòng" {
    const a = std.testing.allocator;
    var nd = try node_mod.Node.open(memCfg("t"), null);
    defer nd.close();
    try nd.exec("CREATE TABLE node.main.t(id INTEGER, name VARCHAR, tags VARCHAR[])");
    try nd.exec("INSERT INTO node.main.t VALUES (1,'an',['a','b']),(2,NULL,[])");
    try nd.exec("USE node.main");
    var rows = try fetch(a, &nd, "SELECT id, name FROM t ORDER BY id;", false);
    defer rows.deinit();
    try std.testing.expectEqual(@as(usize, 2), rows.nrows);
    try std.testing.expectEqual(@as(usize, 2), rows.ncols);
    try std.testing.expectEqualStrings("an", rows.get(0, 1).?);
    // ô kết thúc bằng NUL (C đọc trực tiếp)
    try std.testing.expectEqual(@as(u8, 0), rows.cells[1].?[rows.cells[1].?.len]);
    try std.testing.expect(rows.get(1, 1) == null);

    var js = try fetch(a, &nd, "SELECT id, tags FROM t ORDER BY id", true);
    defer js.deinit();
    try std.testing.expectEqualStrings("{\"id\":1,\"tags\":[\"a\",\"b\"]}", js.get(0, 0).?);
    try std.testing.expectEqualStrings("{\"id\":2,\"tags\":[]}", js.get(1, 0).?);

    try std.testing.expectError(error.QueryFailed, fetch(a, &nd, "SELECT * FROM nonexistent", false));
    try std.testing.expectEqual(Action.fallback, classify(nd.lastError()));
}

var fake_now: i64 = 0;
fn fakeNow() i64 {
    return fake_now;
}
var interrupt_at: i64 = -1;
fn fakeSleep(ctx: ?*anyopaque, ms: i64) bool {
    const nd: *node_mod.Node = @ptrCast(@alignCast(ctx.?));
    fake_now += ms;
    if (interrupt_at >= 0 and fake_now >= interrupt_at) return false;
    // node "bắt kịp" sau 20ms mô phỏng
    if (fake_now >= 20) nd.exec("UPDATE node.main._sync_offset SET lsn = 500") catch {};
    return true;
}

test "waitLsn: đạt được, và hết hạn" {
    var nd = try node_mod.Node.open(memCfg("t"), null);
    defer nd.close();
    try nd.ensureOffsetTable();
    fake_now = 0;
    try std.testing.expectEqual(WaitResult.reached, try waitLsn(&nd, 400, 1000, &nd, fakeSleep, fakeNow));
    try std.testing.expect(fake_now >= 20);
    // node đã ở 500, yêu cầu 900 với timeout ngắn
    try std.testing.expectEqual(WaitResult.timeout, try waitLsn(&nd, 900, 30, &nd, fakeSleep, fakeNow));
    // đã đạt sẵn thì trả về ngay, không ngủ
    const t0 = fake_now;
    try std.testing.expectEqual(WaitResult.reached, try waitLsn(&nd, 10, 1000, &nd, fakeSleep, fakeNow));
    try std.testing.expectEqual(t0, fake_now);
    // bị ngắt (hủy query) khi đang chờ
    interrupt_at = fake_now + 10;
    defer interrupt_at = -1;
    try std.testing.expectEqual(WaitResult.interrupted, try waitLsn(&nd, 9999, 1000, &nd, fakeSleep, fakeNow));
}

test "Pool: round-robin, byName, bỏ qua node hỏng" {
    const a = std.testing.allocator;
    const cfgs = [_]config.Node{
        .{ .name = "bad", .uri = "quack:127.0.0.1:1", .token = null },
        memCfg("m1"),
        memCfg("m2"),
    };
    var pool = try Pool.init(a, &cfgs, "/nonexistent-dir");
    defer pool.deinit();
    try std.testing.expectEqual(@as(?usize, 2), pool.byName("m2"));
    try std.testing.expectEqual(@as(?usize, null), pool.byName("zz"));
    const p1 = try pool.next(); // bad hỏng -> m1
    try std.testing.expectEqual(@as(usize, 1), p1.idx);
    const p2 = try pool.next();
    try std.testing.expectEqual(@as(usize, 2), p2.idx);
    const p3 = try pool.next(); // quay vòng, bad vẫn hỏng -> m1
    try std.testing.expectEqual(@as(usize, 1), p3.idx);
    pool.invalidate(1);
    try std.testing.expect(pool.conns[1] == null);

    var only_bad = try Pool.init(a, cfgs[0..1], null);
    defer only_bad.deinit();
    try std.testing.expectError(error.NoNode, only_bad.next());
    var empty = try Pool.init(a, &.{}, null);
    defer empty.deinit();
    try std.testing.expectError(error.NoNode, empty.next());
}
