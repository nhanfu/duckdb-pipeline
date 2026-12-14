const std = @import("std");
const cl = @import("../framework/cluster.zig");

const conf = "duck.tables = 'kv:sql'\nduck.wtdo = on\nduck.database = 'duck_test'";

test "duck.log refuses a write to a table whose column default calls now(), and takes it again once the default is dropped" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "duck_log_default");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db(conf);
    try c.start();
    try c.waitListening(try c.mainSock(), 100);
    _ = try c.psql(c.db_name, "CREATE TABLE kv(k int PRIMARY KEY, v text)");
    _ = try c.psql(c.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try c.waitEndpoint("SELECT count(*) FROM kv", "0", 60);

    const made = try c.query("CREATE TABLE ev(k INTEGER, ts TIMESTAMP DEFAULT now())");
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(made), "C "), "CREATE TABLE ev failed: {s}", .{made});
    _ = try c.query("INSERT INTO ev(k) VALUES (0)");

    c.stop();
    try c.appendConf("duck.log = on");
    try c.restart();
    try c.waitListening(try c.mainSock(), 100);

    const ins = try c.query("INSERT INTO ev(k) VALUES (1)");
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(ins), "E "), "a write that leaves the default to now() was accepted: {s}", .{ins});
    try cl.expect(std.mem.indexOf(u8, ins, "cannot be replicated") != null and std.mem.indexOf(u8, ins, "table ev") != null, "the refusal does not name the table: {s}", .{ins});

    const sel = try c.query("SELECT count(*) FROM ev");
    try cl.expect(std.mem.eql(u8, cl.Cluster.line(sel, 2), "1"), "the refused write changed the table: {s}", .{sel});

    const drop = try c.query("ALTER TABLE ev ALTER COLUMN ts DROP DEFAULT");
    try cl.expect(std.mem.startsWith(u8, cl.lastLine(drop), "C "), "dropping the default was refused: {s}", .{drop});
    const again = try c.query("INSERT INTO ev(k) VALUES (2)");
    try cl.expect(std.mem.eql(u8, cl.lastLine(again), "C INSERT 0 1"), "a write after the drop failed: {s}", .{again});

    c.stop();
    failed = false;
}
