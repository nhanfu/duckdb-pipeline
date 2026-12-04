//! `duckctl`: công cụ dòng lệnh điều khiển extension duck. Xem `ctl.zig`.
const std = @import("std");
const core = @import("core");
const ctl = core.ctl;

pub fn main(init: std.process.Init) !void {
    const gpa = init.gpa;
    var args_it = try init.minimal.args.iterateAllocator(gpa);
    defer args_it.deinit();
    _ = args_it.next(); // tên chương trình
    var list: std.ArrayList([]const u8) = .empty;
    defer list.deinit(gpa);
    while (args_it.next()) |a| try list.append(gpa, a);

    var obuf: [4096]u8 = undefined;
    var ebuf: [1024]u8 = undefined;
    var ow = std.Io.File.stdout().writer(init.io, &obuf);
    var ew = std.Io.File.stderr().writer(init.io, &ebuf);
    const out = &ow.interface;
    const err = &ew.interface;

    const env_cfg = init.environ_map.get("DUCK_CONFIG");
    const opts = ctl.parseArgs(list.items, env_cfg) catch |e| {
        const msg = switch (e) {
            error.NoCommand => "thiếu lệnh",
            error.UnknownCommand => "lệnh không hợp lệ",
            error.UnknownOption => "tùy chọn không hợp lệ",
            error.MissingValue => "tùy chọn thiếu giá trị",
            error.BadNumber => "giá trị số không hợp lệ",
        };
        try err.print("duckctl: {s}\n\n{s}", .{ msg, ctl.usage });
        try err.flush();
        std.process.exit(2);
    };
    const c: ctl.Ctl = .{ .a = gpa, .out = out, .err = err };
    ctl.dispatch(c, opts) catch |e| {
        out.flush() catch {};
        err.flush() catch {};
        if (e != error.Failed) std.debug.print("duckctl: {s}\n", .{@errorName(e)});
        std.process.exit(1);
    };
    try out.flush();
}
