const std = @import("std");
const config = @import("config.zig");
const format = @import("format.zig");
const record = @import("record.zig");
const replay = @import("replay.zig");

pub const version = "0.1.0";

pub fn main(init: std.process.Init) !void {
    const argv = try init.minimal.args.toSlice(init.arena.allocator());
    if (argv.len < 2) {
        std.debug.print("usage: duck-node <config file>\n", .{});
        std.process.exit(2);
    }
    const path = argv[1];
    const text = std.Io.Dir.cwd().readFileAlloc(init.io, path, init.arena.allocator(), .limited(1 << 20)) catch |e| {
        std.debug.print("duck-node: cannot read {s}: {s}\n", .{ path, @errorName(e) });
        std.process.exit(1);
    };
    const cfg = config.parse(text) catch |e| {
        std.debug.print("duck-node: {s}: bad config: {s}\n", .{ path, @errorName(e) });
        std.process.exit(1);
    };
    std.debug.print("duck-node {s}: config ok, read endpoint {s}:{d} (format {d}); replay, TLS and clients are not implemented yet\n", .{
        version, cfg.read_listen_host, cfg.read_listen_port, format.log_format_version,
    });
}

test {
    _ = config;
    _ = format;
    _ = record;
    _ = replay;
}
