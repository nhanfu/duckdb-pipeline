const std = @import("std");
const cl = @import("../framework/cluster.zig");

const conf = "duck.tables = 'kv:sql'\nduck.wtdo = on\nduck.database = 'duck_test'\nduck.log = on\nduck.max_replicas = 3";

test "max_replicas: the primary's replica table has the configured size" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = try cl.Cluster.init(a, std.testing.io, "duck_rmax_p");
    var failed = true;
    defer p.deinit(failed);
    try p.init_db(conf);
    try p.start();
    try p.waitListening(try p.mainSock(), 100);
    _ = try p.psql(p.db_name, "CREATE TABLE kv(k bigint PRIMARY KEY, v text)");
    _ = try p.psql(p.db_name, "CREATE PUBLICATION duck_ext_pub FOR TABLE kv");
    try p.waitEndpoint("SELECT count(*) FROM kv", "0", 60);
    const st = try p.psql(p.db_name, "SELECT duck.replication_status()");
    try cl.expect(std.mem.indexOf(u8, st, "\"max_replicas\":3") != null, "the primary does not use duck.max_replicas: {s}", .{st});
    p.stop();
    failed = false;
}
