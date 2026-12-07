const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const duckdb_dir = b.option([]const u8, "duckdb_dir", "Thư mục chứa duckdb.h và libduckdb.so") orelse "/opt/duckdb";
    const pq_include = b.option([]const u8, "pq_include", "Thư mục chứa libpq-fe.h") orelse "/usr/include/postgresql";

    const tc = b.addTranslateC(.{
        .root_source_file = b.path("src/c.h"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    tc.addIncludePath(.{ .cwd_relative = duckdb_dir });
    tc.addIncludePath(.{ .cwd_relative = pq_include });
    const c_mod = tc.createModule();

    const mod = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    mod.addImport("c", c_mod);
    mod.addLibraryPath(.{ .cwd_relative = duckdb_dir });
    mod.addRPath(.{ .cwd_relative = duckdb_dir });
    mod.linkSystemLibrary("duckdb", .{});
    mod.linkSystemLibrary("pq", .{});

    const exe = b.addExecutable(.{ .name = "duckd", .root_module = mod });
    b.installArtifact(exe);
}
