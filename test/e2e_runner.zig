const builtin = @import("builtin");
const std = @import("std");
const testing = std.testing;

const max_shards = 32;
const port_stride = 10;
const base_port = 5439;

fn number(environ: std.process.Environ, key: []const u8, default: usize) usize {
    const v = environ.getPosix(key) orelse return default;
    return std.fmt.parseUnsigned(usize, v, 10) catch default;
}

fn nowNs() u64 {
    var ts: std.c.timespec = undefined;
    _ = std.c.clock_gettime(.MONOTONIC, &ts);
    return @as(u64, @intCast(ts.sec)) * std.time.ns_per_s + @as(u64, @intCast(ts.nsec));
}

fn runShards(init: std.process.Init.Minimal, io: std.Io, count: usize) void {
    const tmp = init.environ.getPosix("TMPDIR") orelse "/tmp";
    const claims = std.fmt.allocPrint(std.heap.page_allocator, "{s}/e2e-claims-{d}", .{ tmp, std.c.getpid() }) catch std.process.fatal("out of memory", .{});
    std.Io.Dir.cwd().createDir(io, claims, .default_dir) catch |e| std.process.fatal("cannot create {s}: {t}", .{ claims, e });
    defer std.Io.Dir.cwd().deleteTree(io, claims) catch {};

    const args = init.args.toSlice(std.heap.page_allocator) catch std.process.fatal("cannot read the test binary path", .{});
    const exe = args[0];
    var maps: [max_shards]std.process.Environ.Map = undefined;
    var children: [max_shards]std.process.Child = undefined;
    var started: usize = 0;
    for (0..@min(count, max_shards)) |i| {
        maps[i] = init.environ.createMap(std.heap.page_allocator) catch std.process.fatal("cannot copy the environment", .{});
        var index_buf: [16]u8 = undefined;
        var count_buf: [16]u8 = undefined;
        var port_buf: [16]u8 = undefined;
        maps[i].put("E2E_SHARD", std.fmt.bufPrint(&index_buf, "{d}", .{i}) catch unreachable) catch std.process.fatal("cannot set the shard", .{});
        maps[i].put("E2E_SHARDS", std.fmt.bufPrint(&count_buf, "{d}", .{count}) catch unreachable) catch std.process.fatal("cannot set the shard count", .{});
        maps[i].put("E2E_CLAIMS", claims) catch std.process.fatal("cannot set the claims directory", .{});
        maps[i].put("PGPORT", std.fmt.bufPrint(&port_buf, "{d}", .{base_port + port_stride * i}) catch unreachable) catch std.process.fatal("cannot set the port", .{});
        children[started] = std.process.spawn(io, .{ .argv = &.{exe}, .environ_map = &maps[i] }) catch |e| std.process.fatal("cannot start shard {d}: {t}", .{ i, e });
        started += 1;
    }
    var failed: usize = 0;
    for (children[0..started], 0..) |*child, i| {
        const term = child.wait(io) catch std.process.fatal("cannot wait for shard {d}", .{i});
        switch (term) {
            .exited => |code| if (code != 0) {
                failed += 1;
            },
            else => failed += 1,
        }
    }
    std.debug.print("E2E {d} shards, {d} failed\n", .{ started, failed });
    if (failed > 0) std.process.exit(1);
}

/// Takes test `index` for this process. Creating its claim directory is atomic, so exactly one
/// shard runs each test, and a shard that finishes early takes the next one.
fn claim(io: std.Io, dir: []const u8, index: usize) bool {
    var buf: [1024]u8 = undefined;
    const path = std.fmt.bufPrint(&buf, "{s}/{d}", .{ dir, index }) catch return false;
    std.Io.Dir.cwd().createDir(io, path, .default_dir) catch return false;
    return true;
}

pub fn main(init: std.process.Init.Minimal) void {
    var threaded = std.Io.Threaded.init(std.heap.page_allocator, .{
        .argv0 = .init(init.args),
        .environ = init.environ,
    });
    const io = threaded.io();

    const count = @max(number(init.environ, "E2E_SHARDS", 1), 1);
    if (count > 1 and init.environ.getPosix("E2E_CLAIMS") == null) return runShards(init, io, count);

    const claims = init.environ.getPosix("E2E_CLAIMS");
    const filter = init.environ.getPosix("E2E_FILTER");

    var passed: usize = 0;
    var failed: usize = 0;
    for (builtin.test_functions, 0..) |t, i| {
        if (filter) |f| if (std.mem.indexOf(u8, t.name, f) == null) continue;
        if (claims) |dir| if (!claim(io, dir, i)) continue;
        testing.environ = init.environ;
        testing.allocator_instance = .init(std.heap.page_allocator, .{
            .canary = 0xc3a701ba,
            .check_write_after_free = true,
        });
        testing.io_instance = .init(testing.allocator, .{
            .argv0 = .init(init.args),
            .environ = init.environ,
        });
        const start = nowNs();
        const result = t.func();
        const ms = (nowNs() - start) / std.time.ns_per_ms;
        testing.io_instance.deinit();
        const leaks = testing.allocator_instance.deinit();
        if (result) |_| {
            if (leaks == 0) {
                passed += 1;
                std.debug.print("E2E PASS {d} ms {s}\n", .{ ms, t.name });
            } else {
                failed += 1;
                std.debug.print("E2E FAIL {d} ms {s}: {d} leaked allocations\n", .{ ms, t.name, leaks });
            }
        } else |err| {
            failed += 1;
            std.debug.print("E2E FAIL {d} ms {s}: {t}\n", .{ ms, t.name, err });
        }
    }
    std.debug.print("E2E shard {d}/{d}: {d} passed, {d} failed\n", .{ number(init.environ, "E2E_SHARD", 0), count, passed, failed });
    if (failed > 0) std.process.exit(1);
}
