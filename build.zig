const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const duckdb_dir = b.option([]const u8, "duckdb_dir", "Thư mục chứa duckdb.h và libduckdb.so") orelse "/opt/duckdb";
    const pq_include = b.option([]const u8, "pq_include", "Thư mục chứa libpq-fe.h") orelse "/usr/include/postgresql";
    const pg_include = b.option([]const u8, "pg_include", "Thư mục include server của Postgres (để build ext)");

    const tc = b.addTranslateC(.{
        .root_source_file = b.path("src/c.h"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    tc.addIncludePath(.{ .cwd_relative = duckdb_dir });
    tc.addIncludePath(.{ .cwd_relative = pq_include });
    const c_mod = tc.createModule();

    const core = b.addModule("core", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    core.addImport("c", c_mod);
    core.addLibraryPath(.{ .cwd_relative = duckdb_dir });
    core.addRPath(.{ .cwd_relative = duckdb_dir });
    core.linkSystemLibrary("duckdb", .{});
    core.linkSystemLibrary("pq", .{});
    core.linkSystemLibrary("yaml", .{});

    // duckctl: công cụ dòng lệnh điều khiển extension
    const cli_mod = b.createModule(.{
        .root_source_file = b.path("src/cli.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    cli_mod.addImport("core", core);
    cli_mod.addImport("c", c_mod);
    const cli = b.addExecutable(.{ .name = "duckctl", .root_module = cli_mod });
    b.installArtifact(cli);

    const node_mod = b.createModule(.{
        .root_source_file = b.path("src/node_main.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    node_mod.addImport("core", core);
    node_mod.addImport("c", c_mod);
    const node_exe = b.addExecutable(.{ .name = "duck-node", .root_module = node_mod });
    b.installArtifact(node_exe);

    const bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/bootstrap_bench.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    bench_mod.addImport("core", core);
    bench_mod.addImport("c", c_mod);
    const bench_exe = b.addExecutable(.{ .name = "bootstrap-bench", .root_module = bench_mod });
    b.installArtifact(bench_exe);

    const tests = b.addTest(.{ .root_module = core });
    const run_tests = b.addRunArtifact(tests);
    const test_step = b.step("test", "Chạy unit test");
    test_step.dependOn(&run_tests.step);

    // Extension Postgres: zig build ext -Dpg_include=$(pg_config --includedir-server)
    if (pg_include) |inc| {
        const ext_mod = b.createModule(.{
            .root_source_file = b.path("src/ext.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        });
        ext_mod.addImport("c", c_mod);
        ext_mod.addLibraryPath(.{ .cwd_relative = duckdb_dir });
        ext_mod.addRPath(.{ .cwd_relative = duckdb_dir });
        ext_mod.linkSystemLibrary("duckdb", .{});
        ext_mod.linkSystemLibrary("pq", .{});
        ext_mod.linkSystemLibrary("yaml", .{});
        ext_mod.addIncludePath(.{ .cwd_relative = inc });
        ext_mod.addCSourceFile(.{ .file = b.path("ext/duck.c"), .flags = &.{ "-fPIC", "-fno-strict-aliasing", "-fwrapv" } });
        const lib = b.addLibrary(.{ .name = "duck", .linkage = .dynamic, .root_module = ext_mod });
        const ext_step = b.step("ext", "Build duck.so cho Postgres");
        ext_step.dependOn(&b.addInstallArtifact(lib, .{}).step);
    }
}
