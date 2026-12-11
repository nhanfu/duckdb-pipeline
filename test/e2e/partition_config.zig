const std = @import("std");
const cl = @import("../framework/cluster.zig");

test "partition and table lines of databases_file are parsed and bad lines are skipped with a warning" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "partition_config");
    c.ep = try c.dbSock(c.db_name);
    var failed = true;
    defer c.deinit(failed);

    const conf_text = try std.mem.join(a, "\n", &.{
        "db=duck_test tables=iv_basic_table:appender,aux_basic_table:appender,version_table:appender only=on",
        "partition db=duck_test name=tests key=test_id file=tests/test_{key}.duckdb",
        "partition db=duck_test name=bad key=test_id file=no_placeholder.duckdb",
        "partition db=duck_test name=zero key=test_id file=zero/{key}.duckdb max-open-files=0",
        "partition db=duck_test name=capped key=test_id file=capped/{key}.duckdb max-open-files=8",
        "partition db=duck_test name=wbad key=test_id file=wbad/{key}.duckdb writer=bulk",
        "partition db=duck_test name=wins key=test_id file=wins/{key}.duckdb writer=insert",
        "table db=duck_test name=iv_basic_table write=partition:tests>appender read=partition:tests",
        "table db=duck_test name=aux_basic_table write=partition:tests>appender read=partition:tests",
        "table db=duck_test name=version_table write=appender",
        "table db=duck_test name=nope write=appender",
        "table db=duck_test name=version_table write=appender",
        "table db=duck_test name=aux_basic_table write=partition:tests>appender read=default",
    });
    const conf = try c.writeWork("databases.conf", conf_text);
    try c.init_db(try std.fmt.allocPrint(a, "duck.databases_file = '{s}'\nduck.data_dir = '{s}'", .{ conf, c.work }));
    try c.start();
    c.sleepSec(3);

    const log = try c.readLog();
    try expectCount(log, "duck: 3 partitions, 3 table bindings", 1);
    try expectCount(log, "line 3 of duck.databases_file (partition) is invalid", 1);
    try expectCount(log, "line 4 of duck.databases_file (partition) is invalid", 1);
    try expectCount(log, "line 6 of duck.databases_file (partition) is invalid", 1);
    try expectCount(log, "line 7 of duck.databases_file", 0);
    try expectCount(log, "table nope of db", 1);
    try expectCount(log, "table version_table of db", 1);
    try expectCount(log, "table aux_basic_table of db", 1);
    failed = false;
}

fn expectCount(log: []const u8, needle: []const u8, want: usize) !void {
    const got = std.mem.count(u8, log, needle);
    try cl.expect(got == want, "log has {d} of '{s}', want {d}", .{ got, needle, want });
}
