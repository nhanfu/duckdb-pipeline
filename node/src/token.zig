//! The read token file must be a regular file that only its owner can read or write. The node
//! refuses to start otherwise, so a token readable by other users is never used.
const std = @import("std");

pub const Error = error{ TokenFileMissing, TokenFileNotRegular, TokenFileOpenToOthers, TokenFileStat };

pub fn check(io: std.Io, path: []const u8) Error!void {
    const st = std.Io.Dir.cwd().statFile(io, path, .{}) catch |e| switch (e) {
        error.FileNotFound => return error.TokenFileMissing,
        else => return error.TokenFileStat,
    };
    if (st.kind != .file) return error.TokenFileNotRegular;
    const mode = st.permissions.toMode();
    if (mode & 0o077 != 0) return error.TokenFileOpenToOthers;
}

test "a token file readable by others is refused, an owner-only one is accepted" {
    const io = std.testing.io;
    const dir = "token-test";
    std.Io.Dir.cwd().createDir(io, dir, .default_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    const path = dir ++ "/tok";
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = "secret\n" });

    const zp = try std.testing.allocator.allocSentinel(u8, path.len, 0);
    defer std.testing.allocator.free(zp);
    @memcpy(zp[0..path.len], path);
    _ = std.c.chmod(zp.ptr, 0o644);
    try std.testing.expectError(error.TokenFileOpenToOthers, check(io, path));
    _ = std.c.chmod(zp.ptr, 0o600);
    try check(io, path);
    try std.testing.expectError(error.TokenFileMissing, check(io, dir ++ "/none"));
    try std.testing.expectError(error.TokenFileNotRegular, check(io, dir));
}
