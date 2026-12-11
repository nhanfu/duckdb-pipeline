const std = @import("std");
const cl = @import("../framework/cluster.zig");

fn parseDuckSize(text: []const u8) !f64 {
    var it = std.mem.splitScalar(u8, text, ' ');
    const num = it.next() orelse return error.BadSize;
    const unit = it.next() orelse return error.BadSize;
    const value = try std.fmt.parseFloat(f64, num);
    const scale: f64 = if (std.mem.eql(u8, unit, "bytes"))
        1
    else if (std.mem.eql(u8, unit, "KiB"))
        1024
    else if (std.mem.eql(u8, unit, "MiB"))
        1024 * 1024
    else if (std.mem.eql(u8, unit, "GiB"))
        1024 * 1024 * 1024
    else if (std.mem.eql(u8, unit, "TiB"))
        1024.0 * 1024 * 1024 * 1024
    else
        return error.BadSize;
    return value * scale;
}

fn physicalMemoryBytes(a: std.mem.Allocator) !f64 {
    const r = try std.process.run(a, std.testing.io, .{ .argv = &.{ "sh", "-c", "awk '/MemTotal/{print $2}' /proc/meminfo" } });
    const kb = try std.fmt.parseFloat(f64, std.mem.trim(u8, r.stdout, " \r\n\t"));
    return kb * 1024;
}

fn endpointMemoryLimit(c: *cl.Cluster) ![]const u8 {
    return cl.Cluster.line(try c.query("SELECT current_setting('memory_limit')"), 2);
}

test "the default memory limit of the DuckDB file is 20 percent of the server memory" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "memory_default");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'readings:appender'");
    try c.start();
    c.sleepSec(2);

    const limit_text = try endpointMemoryLimit(&c);
    const limit = try parseDuckSize(limit_text);
    const ram = try physicalMemoryBytes(a);
    try cl.expect(limit <= 0.2 * ram * 1.01, "the DuckDB memory limit is {s}, more than 20 percent of the {d:.1} GiB of server memory", .{ limit_text, ram / (1024 * 1024 * 1024) });
    failed = false;
}

test "duck.memory_limit caps the DuckDB file when it is set" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var c = try cl.Cluster.init(a, std.testing.io, "memory_setting");
    var failed = true;
    defer c.deinit(failed);

    try c.init_db("duck.tables = 'readings:appender'\nduck.memory_limit = '512MB'");
    try c.start();
    c.sleepSec(2);

    const limit_text = try endpointMemoryLimit(&c);
    const limit = try parseDuckSize(limit_text);
    try cl.expect(limit <= 512 * 1024 * 1024 * 1.01, "the DuckDB memory limit is {s} with duck.memory_limit = '512MB'", .{limit_text});
    failed = false;
}
