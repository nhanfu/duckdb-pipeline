const std = @import("std");
const server = @import("server");
const token = @import("token");

fn usage() noreturn {
    std.debug.print("usage: duck-pgserver --data-dir <dir> --password-file <file> [--host <ip>] [--port <n>]\n", .{});
    std.process.exit(2);
}

pub fn main(init: std.process.Init) !void {
    const argv = try init.minimal.args.toSlice(init.arena.allocator());
    var data_dir: ?[]const u8 = null;
    var password_file: ?[]const u8 = null;
    var host: []const u8 = "127.0.0.1";
    var port: u16 = 5433;
    var i: usize = 1;
    while (i < argv.len) : (i += 1) {
        const arg = argv[i];
        if (i + 1 >= argv.len) usage();
        const value = argv[i + 1];
        if (std.mem.eql(u8, arg, "--data-dir")) {
            data_dir = value;
        } else if (std.mem.eql(u8, arg, "--password-file")) {
            password_file = value;
        } else if (std.mem.eql(u8, arg, "--host")) {
            host = value;
        } else if (std.mem.eql(u8, arg, "--port")) {
            port = std.fmt.parseUnsigned(u16, value, 10) catch usage();
        } else {
            usage();
        }
        i += 1;
    }
    const dir = data_dir orelse usage();
    const pw_path = password_file orelse usage();

    token.check(init.io, pw_path) catch |e| {
        std.debug.print("duck-pgserver: password file {s}: {s} (it must be readable only by its owner)\n", .{ pw_path, @errorName(e) });
        std.process.exit(1);
    };
    const pw_raw = try std.Io.Dir.cwd().readFileAlloc(init.io, pw_path, init.arena.allocator(), .limited(4096));
    const password = std.mem.trimEnd(u8, pw_raw, " \r\n");

    var shared = server.Shared.init(init.io, dir, password) catch |e| {
        std.debug.print("duck-pgserver: cannot open the data directory {s}: {s}\n", .{ dir, @errorName(e) });
        std.process.exit(1);
    };

    var listener = server.listen(init.io, host, port) catch |e| {
        std.debug.print("duck-pgserver: cannot listen on {s}:{d}: {s}\n", .{ host, port, @errorName(e) });
        std.process.exit(1);
    };
    std.debug.print("duck-pgserver: serving {s} on {s}:{d}\n", .{ dir, host, port });
    server.serveOn(init.io, &listener, &shared, null);
}
