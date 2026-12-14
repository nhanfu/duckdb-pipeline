const std = @import("std");
const config = @import("config.zig");
const format = @import("format.zig");
const record = @import("record.zig");
const replay = @import("replay.zig");
const upstream = @import("upstream.zig");
const sync = @import("sync.zig");
const snapshot = @import("snapshot.zig");
const token = @import("token.zig");

pub const version = "0.1.0";

pub fn main(init: std.process.Init) !void {
    const argv = try init.minimal.args.toSlice(init.arena.allocator());
    if (argv.len < 2) {
        std.debug.print("usage: duck-node <config file>\n", .{});
        std.process.exit(2);
    }
    const sync_mode = std.mem.eql(u8, argv[1], "sync");
    if (sync_mode and argv.len < 3) {
        std.debug.print("usage: duck-node sync <config file>\n", .{});
        std.process.exit(2);
    }
    const path = if (sync_mode) argv[2] else argv[1];
    const text = std.Io.Dir.cwd().readFileAlloc(init.io, path, init.arena.allocator(), .limited(1 << 20)) catch |e| {
        std.debug.print("duck-node: cannot read {s}: {s}\n", .{ path, @errorName(e) });
        std.process.exit(1);
    };
    const cfg = config.parse(text) catch |e| {
        std.debug.print("duck-node: {s}: bad config: {s}\n", .{ path, @errorName(e) });
        std.process.exit(1);
    };
    if (cfg.read_token_file.len > 0) {
        token.check(init.io, cfg.read_token_file) catch |e| {
            std.debug.print("duck-node: read token file {s}: {s}\n", .{ cfg.read_token_file, @errorName(e) });
            std.process.exit(1);
        };
    }
    if (sync_mode) {
        const pos = sync.catchUp(init.io, init.arena.allocator(), cfg) catch |e| {
            std.debug.print("duck-node: sync failed: {s}\n", .{@errorName(e)});
            std.process.exit(1);
        };
        std.debug.print("duck-node {s}: replayed the upstream log to position {d} into {s}\n", .{ version, pos, cfg.data_file });
        return;
    }
    std.debug.print("duck-node {s}: config ok, read endpoint {s}:{d} (format {d}); replay, TLS and clients are not implemented yet\n", .{
        version, cfg.read_listen_host, cfg.read_listen_port, format.log_format_version,
    });
}

test {
    _ = config;
    _ = format;
    _ = record;
    _ = replay;
    _ = upstream;
    _ = sync;
    _ = snapshot;
    _ = token;
}
