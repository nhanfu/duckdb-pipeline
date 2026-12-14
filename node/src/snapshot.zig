//! Bootstrap from the upstream's snapshot: the DuckDB files as they were at a log position.
//! The manifest and the chunks come from duck.snapshot_begin / snapshot_read / snapshot_end, the
//! same calls the replica uses. Files are streamed to a staging directory one chunk at a time
//! and moved into place only when all of them arrived.
const std = @import("std");
const upstream = @import("upstream.zig");

pub const chunk: u32 = 1024 * 1024;

pub const Error = error{ BadManifest, BadPath, Staging, Install, ShortSnapshot, OutOfMemory } || upstream.Error;

pub const Entry = struct { idx: u32, size: u64, rel: []const u8 };

pub const Manifest = struct {
    id: []const u8 = "",
    lsn: u64 = 0,
    entries: std.ArrayList(Entry) = .empty,

    pub fn parse(src: []const u8, a: std.mem.Allocator) Error!Manifest {
        var m: Manifest = .{};
        var it = std.mem.splitScalar(u8, src, '\n');
        var in_hist = false;
        while (it.next()) |ln| {
            if (ln.len == 0) continue;
            if (std.mem.indexOfScalar(u8, ln, '\t')) |_| {
                in_hist = false;
                var f = std.mem.splitScalar(u8, ln, '\t');
                const idx = std.fmt.parseInt(u32, f.next() orelse return error.BadManifest, 10) catch return error.BadManifest;
                const size = std.fmt.parseInt(u64, f.next() orelse return error.BadManifest, 10) catch return error.BadManifest;
                const rel = f.next() orelse return error.BadManifest;
                m.entries.append(a, .{ .idx = idx, .size = size, .rel = rel }) catch return error.OutOfMemory;
            } else if (std.mem.startsWith(u8, ln, "id ")) {
                m.id = ln[3..];
            } else if (std.mem.startsWith(u8, ln, "lsn ")) {
                m.lsn = std.fmt.parseInt(u64, ln[4..], 10) catch return error.BadManifest;
            } else if (std.mem.startsWith(u8, ln, "history ")) {
                in_hist = true;
            } else if (in_hist) {
                continue;
            }
        }
        if (m.id.len == 0 or m.entries.items.len == 0) return error.BadManifest;
        return m;
    }
};

/// Where a manifest entry goes, relative to the data file: the main file and its WAL keep their
/// names, other files stay in the data file's directory. Paths that climb out are refused.
pub fn targetPath(a: std.mem.Allocator, data_file: []const u8, rel: []const u8) Error![]const u8 {
    if (std.mem.eql(u8, rel, "@main")) return data_file;
    if (std.mem.eql(u8, rel, "@main.wal")) return std.fmt.allocPrint(a, "{s}.wal", .{data_file}) catch error.OutOfMemory;
    if (rel.len == 0 or rel[0] == '/' or rel[0] == '@') return error.BadPath;
    var it = std.mem.splitScalar(u8, rel, '/');
    while (it.next()) |part| if (part.len == 0 or std.mem.eql(u8, part, "..") or std.mem.eql(u8, part, ".")) return error.BadPath;
    const dir = std.fs.path.dirname(data_file) orelse ".";
    return std.fmt.allocPrint(a, "{s}/{s}", .{ dir, rel }) catch error.OutOfMemory;
}

fn num(a: std.mem.Allocator, v: anytype) ![:0]const u8 {
    return std.fmt.allocPrintSentinel(a, "{d}", .{v}, 0);
}

fn cz(a: std.mem.Allocator, s: []const u8) ![:0]u8 {
    const z = try a.allocSentinel(u8, s.len, 0);
    @memcpy(z[0..s.len], s);
    return z;
}

/// Copies the upstream's snapshot into `<data>` (and its WAL and other files beside it), returning
/// the manifest. The caller starts its log at `manifest.lsn`.
pub fn fetch(conn: upstream.Conn, a: std.mem.Allocator, data_file: []const u8) Error!Manifest {
    const man_text = try upstream.queryBytes(conn, a, "SELECT duck.snapshot_begin()", &.{});
    const man = try Manifest.parse(man_text, a);
    const id_z = try cz(a, man.id);
    const staging = try std.fmt.allocPrint(a, "{s}.snap", .{data_file});
    const staging_z = try cz(a, staging);
    _ = std.c.mkdir(staging_z.ptr, 0o700);

    for (man.entries.items) |e| {
        const dst = try std.fmt.allocPrintSentinel(a, "{s}/{d}", .{ staging, e.idx }, 0);
        const fd = std.c.open(dst.ptr, .{ .ACCMODE = .WRONLY, .CREAT = true, .TRUNC = true }, @as(std.c.mode_t, 0o600));
        if (fd < 0) return error.Staging;
        defer _ = std.c.close(fd);
        var off: u64 = 0;
        while (off < e.size) {
            const want: u32 = @intCast(@min(@as(u64, chunk), e.size - off));
            const params = [_][:0]const u8{ id_z, try num(a, e.idx), try num(a, off), try num(a, want) };
            const bytes = try upstream.queryBytes(conn, a, "SELECT duck.snapshot_read($1, $2::int, $3::bigint, $4::int)", &params);
            if (bytes.len == 0) return error.ShortSnapshot;
            var w: usize = 0;
            while (w < bytes.len) {
                const n = std.c.pwrite(fd, bytes[w..].ptr, bytes.len - w, @intCast(off + w));
                if (n <= 0) return error.Staging;
                w += @intCast(n);
            }
            off += bytes.len;
        }
        if (std.c.fsync(fd) != 0) return error.Staging;
    }
    _ = upstream.queryBytes(conn, a, "SELECT duck.snapshot_end($1)::text", &[_][:0]const u8{id_z}) catch {};

    unlinkZ(data_file, a);
    unlinkZ(try std.fmt.allocPrint(a, "{s}.wal", .{data_file}), a);
    for (man.entries.items) |e| {
        const target = try targetPath(a, data_file, e.rel);
        const src = try std.fmt.allocPrintSentinel(a, "{s}/{d}", .{ staging, e.idx }, 0);
        const tz = try cz(a, target);
        if (std.c.rename(src.ptr, tz.ptr) != 0) return error.Install;
    }
    _ = std.c.rmdir(staging_z.ptr);
    return man;
}

fn unlinkZ(path: []const u8, a: std.mem.Allocator) void {
    const z = cz(a, path) catch return;
    _ = std.c.unlink(z.ptr);
}

test "a manifest lists the lsn and the files" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const m = try Manifest.parse("id abc\nlsn 77\nepoch 0\nhistory \n0\t4096\t@main\n1\t12\t@main.wal\n", arena.allocator());
    try std.testing.expectEqualStrings("abc", m.id);
    try std.testing.expectEqual(@as(u64, 77), m.lsn);
    try std.testing.expectEqual(@as(usize, 2), m.entries.items.len);
    try std.testing.expectEqualStrings("@main.wal", m.entries.items[1].rel);
}

test "a relative path cannot climb out of the data directory" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    try std.testing.expectError(error.BadPath, targetPath(arena.allocator(), "/d/x.duckdb", "../etc"));
    try std.testing.expectEqualStrings("/d/x.duckdb", try targetPath(arena.allocator(), "/d/x.duckdb", "@main"));
}
