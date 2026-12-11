const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const duckdb_dir = b.option([]const u8, "duckdb_dir", "Directory containing duckdb.h and libduckdb.so") orelse "/opt/duckdb";
    const pq_include = b.option([]const u8, "pq_include", "Directory containing libpq-fe.h") orelse "/usr/include/postgresql";
    const pg_include = b.option([]const u8, "pg_include", "Postgres server include directory (to build ext)");
    const test_hooks = b.option(bool, "test_hooks", "Enable hooks used by the e2e tests (not for production builds)") orelse false;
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

    var ext_install: ?*std.Build.Step = null;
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
        ext_install = ext_step;
    }

    const e2e_mod = b.createModule(.{
        .root_source_file = b.path("test/e2e.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    const test_filter = b.option([]const u8, "test_filter", "Run only the e2e tests whose name contains this text");
    const e2e = b.addTest(.{ .root_module = e2e_mod, .filters = if (test_filter) |f| &.{f} else &.{} });
    const run_e2e = b.addRunArtifact(e2e);
    run_e2e.setCwd(b.path("."));
    if (ext_install) |step| run_e2e.step.dependOn(step);
    const e2e_step = b.step("e2e", "Run the e2e tests (needs -Dpg_include=... so libduck.so is built)");
    e2e_step.dependOn(&run_e2e.step);

    const perf_mod = b.createModule(.{
        .root_source_file = b.path("test/perf.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    const perf = b.addTest(.{ .root_module = perf_mod });
    const run_perf = b.addRunArtifact(perf);
    run_perf.setCwd(b.path("."));
    if (ext_install) |step| run_perf.step.dependOn(step);
    const perf_step = b.step("perf", "Run the perf benchmarks (env vars set the sizes; needs -Dpg_include=...)");
    perf_step.dependOn(&run_perf.step);
}
