const std = @import("std");
const core = @import("core");
const c = @import("c");
const wire = core.wire;
const nodesrv = core.nodesrv;

fn usage(err: *std.Io.Writer) !void {
    try err.writeAll("cách dùng: duck-node serve <db> <port> <token> | duck-node query <port> <token> <sql>\n");
    try err.flush();
}

pub fn main(init: std.process.Init) !u8 {
    const gpa = init.gpa;
    var args_it = try init.minimal.args.iterateAllocator(gpa);
    defer args_it.deinit();
    _ = args_it.next();
    var list: std.ArrayList([]const u8) = .empty;
    defer list.deinit(gpa);
    while (args_it.next()) |a| try list.append(gpa, a);

    var obuf: [8192]u8 = undefined;
    var ebuf: [1024]u8 = undefined;
    var ow = std.Io.File.stdout().writer(init.io, &obuf);
    var ew = std.Io.File.stderr().writer(init.io, &ebuf);
    const out = &ow.interface;
    const err = &ew.interface;

    if (list.items.len == 0) {
        try usage(err);
        return 2;
    }
    const cmd = list.items[0];
    if (std.mem.eql(u8, cmd, "serve") and list.items.len == 4) {
        const port = std.fmt.parseInt(u16, list.items[2], 10) catch {
            try usage(err);
            return 2;
        };
        const db = try gpa.dupeSentinel(u8, list.items[1], 0);
        defer gpa.free(db);
        var srv = nodesrv.Server.open(gpa, db, list.items[3]) catch {
            try err.writeAll("không mở được cơ sở dữ liệu DuckDB\n");
            try err.flush();
            return 1;
        };
        defer srv.close();
        const lfd = nodesrv.listen(port) catch {
            try err.writeAll("không lắng nghe được cổng\n");
            try err.flush();
            return 1;
        };
        try srv.serve(lfd, null);
        return 0;
    }
    if (std.mem.eql(u8, cmd, "query") and list.items.len == 4) {
        const port = std.fmt.parseInt(u16, list.items[1], 10) catch {
            try usage(err);
            return 2;
        };
        const fd = wire.connectTcp(.{ 127, 0, 0, 1 }, port) catch {
            try err.writeAll("không kết nối được node\n");
            try err.flush();
            return 1;
        };
        defer _ = c.close(fd);
        var req: std.ArrayList(u8) = .empty;
        defer req.deinit(gpa);
        try wire.encodeRequest(gpa, &req, list.items[2], list.items[3]);
        try wire.writeAll(fd, req.items);
        var resp = try wire.readResponse(gpa, fd);
        defer switch (resp) {
            .rows => |*r| r.deinit(),
            .err => |m| gpa.free(m),
        };
        switch (resp) {
            .err => |m| {
                try err.print("{s}\n", .{m});
                try err.flush();
                return 1;
            },
            .rows => |rows| {
                var row: usize = 0;
                while (row < rows.nrows) : (row += 1) {
                    var col: usize = 0;
                    while (col < rows.ncols) : (col += 1) {
                        if (col > 0) try out.writeByte('\t');
                        if (rows.at(col, row)) |s| try out.writeAll(s);
                    }
                    try out.writeByte('\n');
                }
            },
        }
        try out.flush();
        return 0;
    }
    try usage(err);
    return 2;
}
