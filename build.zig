const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const duckdb_dir = b.option([]const u8, "duckdb_dir", "Thư mục chứa duckdb.h và libduckdb.so") orelse "/opt/duckdb";
    const pq_include = b.option([]const u8, "pq_include", "Thư mục chứa libpq-fe.h") orelse "/usr/include/postgresql";
    const pg_include = b.option([]const u8, "pg_include", "Thư mục include server của Postgres (để build ext)");
    const test_hooks = b.option(bool, "test_hooks", "Bật hook dùng cho test e2e (không dùng cho bản chạy thật)") orelse false;
    const opts = b.addOptions();
    opts.addOption(bool, "test_hooks", test_hooks);

    const tc = b.addTranslateC(.{
        .root_source_file = b.path("src/common/c.h"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    tc.addIncludePath(.{ .cwd_relative = duckdb_dir });
    tc.addIncludePath(.{ .cwd_relative = pq_include });
    const c_mod = tc.createModule();

    if (pg_include) |inc| {
        const ext_mod = b.createModule(.{
            .root_source_file = b.path("src/ffi.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        });
        ext_mod.addImport("c", c_mod);
        ext_mod.addOptions("build_options", opts);
        ext_mod.addLibraryPath(.{ .cwd_relative = duckdb_dir });
        ext_mod.addRPath(.{ .cwd_relative = duckdb_dir });
        ext_mod.linkSystemLibrary("duckdb", .{});
        ext_mod.linkSystemLibrary("pq", .{});
        ext_mod.addIncludePath(.{ .cwd_relative = inc });
        ext_mod.addIncludePath(.{ .cwd_relative = pq_include });
        const c_flags: []const []const u8 = &.{ "-fPIC", "-fno-strict-aliasing", "-fwrapv" };
        ext_mod.addCSourceFile(.{ .file = b.path("ext/duck.c"), .flags = c_flags });
        ext_mod.addCSourceFile(.{ .file = b.path("ext/route.c"), .flags = c_flags });
        const lib = b.addLibrary(.{ .name = "duck", .linkage = .dynamic, .root_module = ext_mod });
        const ext_step = b.step("ext", "Build libduck.so cho Postgres");
        ext_step.dependOn(&b.addInstallArtifact(lib, .{}).step);
    }
}
