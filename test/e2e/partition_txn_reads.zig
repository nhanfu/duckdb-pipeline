const std = @import("std");
const cl = @import("../framework/cluster.zig");
const pc = @import("../framework/pgcompat.zig");

extern "c" fn mkfifo(path: [*:0]const u8, mode: c_uint) c_int;

const Holder = struct {
    c: cl.Cluster,
    fifo: []const u8,
    out: cl.Cluster.Outcome = .{ .ok = false, .out = "", .err = "" },

    fn main(self: *Holder) void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        self.c.gpa = arena.allocator();
        self.out = self.c.psqlFileOutcome(self.c.db_name, self.fifo) catch |e| .{ .ok = false, .out = "", .err = @errorName(e) };
    }
};

fn send(fd: c_int, text: []const u8) void {
    _ = std.c.write(fd, text.ptr, text.len);
}

test "reads of partitions see the session's own uncommitted writes, and other sessions read while a transaction holds a partition file open" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try pc.Env.init(a, "partition_txn_reads", &.{ "readings", "plain" });
    defer env.deinit();
    const c = &env.c;
    const db = c.db_name;

    try env.both("CREATE TABLE readings(id bigint NOT NULL, test_id int4, v float8) PARTITION BY LIST (test_id)");
    try env.both("CREATE TABLE readings_a PARTITION OF readings FOR VALUES IN (1)");
    try env.both("CREATE TABLE readings_b PARTITION OF readings FOR VALUES IN (2)");
    try env.both("CREATE TABLE plain(id bigint NOT NULL, test_id int4, v float8)");
    try env.ready("readings, plain");
    try env.sameTag("INSERT INTO readings VALUES (1, 1, 1), (2, 2, 1)");
    _ = try c.psql(db, "INSERT INTO plain VALUES (1, 7, 1)");

    _ = try env.same("BEGIN; INSERT INTO readings VALUES (5000, 2, 1); SELECT count(*) FROM readings WHERE test_id = 2; COMMIT;");
    _ = try env.same("BEGIN; UPDATE readings SET v = 9 WHERE id = 1; INSERT INTO readings VALUES (5001, 1, 1); SELECT string_agg(id || ':' || v::int, ',' ORDER BY id) FROM readings; ROLLBACK;");
    _ = try env.same("SELECT string_agg(id || ':' || v::int, ',' ORDER BY id) FROM readings");
    const own = try c.psql(db, "BEGIN; INSERT INTO plain VALUES (2, 7, 1); SELECT count(*) FROM plain WHERE test_id = 7; COMMIT;");
    try cl.expect(std.mem.indexOf(u8, own, "\n2\n") != null, "a read of an undeclared partition table missed the own write: '{s}'", .{own});
    const own_multi = try c.psql(db, "BEGIN; INSERT INTO plain VALUES (3, 8, 1); SELECT count(*) FROM plain WHERE test_id IN (7, 8); ROLLBACK;");
    try cl.expect(std.mem.indexOf(u8, own_multi, "\n3\n") != null, "a read of two keys missed the own write: '{s}'", .{own_multi});

    const fifo = try c.path("holder.sql");
    try cl.expect(mkfifo(try a.dupeSentinel(u8, fifo, 0), 0o600) == 0, "cannot create the FIFO", .{});
    var holder: Holder = .{ .c = c.*, .fifo = fifo };
    const t = try std.Thread.spawn(.{}, Holder.main, .{&holder});
    const fd = std.c.open(try a.dupeSentinel(u8, fifo, 0), .{ .ACCMODE = .WRONLY });
    try cl.expect(fd >= 0, "cannot open the FIFO", .{});
    send(fd, "BEGIN;\nINSERT INTO readings VALUES (6000, 2, 1);\nINSERT INTO plain VALUES (9, 7, 1);\n");
    c.sleepSec(3);
    const other = try c.psqlOutcome(db, "SELECT count(*) FROM readings");
    const other_plain = try c.psqlOutcome(db, "SELECT count(*) FROM plain WHERE test_id = 7");
    send(fd, "COMMIT;\n");
    _ = std.c.close(fd);
    t.join();
    try cl.expect(holder.out.ok, "the holding session failed: {s}", .{holder.out.err});
    try cl.expect(other.ok and std.mem.indexOf(u8, other.out, " 3\n") != null, "a read while another session holds a write transaction gave: {s}{s}", .{ other.out, other.err });
    try cl.expect(other_plain.ok and std.mem.indexOf(u8, other_plain.out, " 2\n") != null, "a read of an undeclared table while another session holds a write transaction gave: {s}{s}", .{ other_plain.out, other_plain.err });
    try cl.expect(std.mem.eql(u8, try c.psql(db, "SELECT count(*) FROM readings"), "4"), "the held transaction did not commit", .{});
    env.failed = false;
}
