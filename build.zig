const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const duckdb_dir = b.option([]const u8, "duckdb_dir", "Directory containing duckdb.h and libduckdb.so") orelse "/opt/duckdb";
    const pq_include = b.option([]const u8, "pq_include", "Directory containing libpq-fe.h") orelse "/usr/include/postgresql";
    const pg_include = b.option([]const u8, "pg_include", "Postgres server include directory (to build ext)");
    const pg_lib = b.option([]const u8, "pg_lib", "Directory containing libpostgres.a and libpq.dll.a of a MinGW-built PostgreSQL, or postgres.lib and libpq.lib of an MSVC-built PostgreSQL (Windows targets only)");
    const pthread_include = b.option([]const u8, "pthread_include", "MSVC targets: directory with pthread.h and sched.h from pthread-win32");
    const pthread_lib = b.option([]const u8, "pthread_lib", "MSVC targets: directory containing pthreadVC3.lib from pthread-win32");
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
        ext_mod.linkSystemLibrary("duckdb", .{});
        ext_mod.addIncludePath(.{ .cwd_relative = inc });
        ext_mod.addIncludePath(.{ .cwd_relative = pq_include });
        const windows = target.result.os.tag == .windows;
        const msvc = windows and target.result.abi == .msvc;
        if (msvc) {
            const lib_dir = pg_lib orelse @panic("-Dpg_lib=<dir with postgres.lib and libpq.lib> is required for MSVC targets");
            const pth_inc = pthread_include orelse @panic("-Dpthread_include=<pthread-win32 include dir> is required for MSVC targets");
            const pth_lib = pthread_lib orelse @panic("-Dpthread_lib=<pthread-win32 lib dir> is required for MSVC targets");
            ext_mod.addIncludePath(.{ .cwd_relative = pth_inc });
            ext_mod.addIncludePath(.{ .cwd_relative = b.pathJoin(&.{ inc, "port", "win32_msvc" }) });
            ext_mod.addObjectFile(.{ .cwd_relative = b.pathJoin(&.{ lib_dir, "libpq.lib" }) });
            ext_mod.addObjectFile(.{ .cwd_relative = b.pathJoin(&.{ lib_dir, "postgres.lib" }) });
            ext_mod.addObjectFile(.{ .cwd_relative = b.pathJoin(&.{ pth_lib, "pthreadVC3.lib" }) });
            ext_mod.linkSystemLibrary("ws2_32", .{ .use_pkg_config = .no });
            ext_mod.linkSystemLibrary("advapi32", .{ .use_pkg_config = .no });
        } else if (windows) {
            const lib_dir = pg_lib orelse @panic("-Dpg_lib=<dir with libpostgres.a and libpq.dll.a> is required for Windows targets");
            ext_mod.addIncludePath(.{ .cwd_relative = b.pathJoin(&.{ inc, "port", "win32" }) });
            ext_mod.addObjectFile(.{ .cwd_relative = b.pathJoin(&.{ lib_dir, "libpq.dll.a" }) });
            ext_mod.addObjectFile(.{ .cwd_relative = b.pathJoin(&.{ lib_dir, "libpostgres.a" }) });
            ext_mod.linkSystemLibrary("ws2_32", .{ .use_pkg_config = .no });
            ext_mod.linkSystemLibrary("advapi32", .{ .use_pkg_config = .no });
        } else {
            ext_mod.addRPath(.{ .cwd_relative = duckdb_dir });
            ext_mod.linkSystemLibrary("pq", .{});
        }
        const c_flags: []const []const u8 = if (windows)
            &.{ "-fno-strict-aliasing", "-fwrapv" }
        else
            &.{ "-fPIC", "-fno-strict-aliasing", "-fwrapv" };
        ext_mod.addCSourceFile(.{ .file = b.path("ext/duck.c"), .flags = c_flags });
        ext_mod.addCSourceFile(.{ .file = b.path("ext/route.c"), .flags = c_flags });
        const lib = b.addLibrary(.{ .name = "duck", .linkage = .dynamic, .root_module = ext_mod });
        if (target.result.os.tag == .macos) lib.linker_allow_shlib_undefined = true;
        const ext_step = b.step("ext", "Build the duck library for Postgres (libduck.so, or duck.dll on Windows)");
        ext_step.dependOn(&b.addInstallArtifact(lib, .{}).step);
        ext_install = ext_step;
    }

    var compat_install: ?*std.Build.Step = null;
    if (pg_include) |inc| {
        // duck_compat: the Postgres replacement of compat/ (docs in compat/pg/compat.c). It builds
        // on the modules of src/ through src/lib.zig and does not use ext/.
        const duck_mod = b.createModule(.{
            .root_source_file = b.path("src/lib.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        });
        duck_mod.addImport("c", c_mod);
        duck_mod.addOptions("build_options", opts);
        const compat_mod = b.createModule(.{
            .root_source_file = b.path("compat/zig/worker.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        });
        compat_mod.addImport("c", c_mod);
        compat_mod.addImport("duck", duck_mod);
        compat_mod.addLibraryPath(.{ .cwd_relative = duckdb_dir });
        compat_mod.linkSystemLibrary("duckdb", .{});
        compat_mod.addRPath(.{ .cwd_relative = duckdb_dir });
        compat_mod.linkSystemLibrary("pq", .{});
        compat_mod.addIncludePath(.{ .cwd_relative = inc });
        compat_mod.addCSourceFiles(.{ .files = &.{ "compat/pg/compat.c", "compat/pg/endpoint.c", "compat/pg/schema.c", "compat/pg/deparse.c", "compat/pg/query.c", "compat/pg/modify.c", "compat/pg/lock.c", "compat/pg/constraint.c", "compat/pg/repl.c" }, .flags = &.{ "-fPIC", "-fno-strict-aliasing", "-fwrapv" } });
        const compat_lib = b.addLibrary(.{ .name = "duck_compat", .linkage = .dynamic, .root_module = compat_mod });
        if (target.result.os.tag == .macos) compat_lib.linker_allow_shlib_undefined = true;
        const compat_step = b.step("compat", "Build duck_compat for Postgres (libduck_compat.so): rows of managed databases live in DuckDB");
        compat_step.dependOn(&b.addInstallArtifact(compat_lib, .{}).step);
        compat_install = compat_step;
    }

    // Unit tests of the DuckDB functions duck_compat registers (compat/zig/pgfuncs.zig).
    const compat_unit_mod = b.createModule(.{
        .root_source_file = b.path("compat/zig/pgfuncs.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    compat_unit_mod.addImport("c", c_mod);
    compat_unit_mod.addLibraryPath(.{ .cwd_relative = duckdb_dir });
    compat_unit_mod.linkSystemLibrary("duckdb", .{});
    compat_unit_mod.addRPath(.{ .cwd_relative = duckdb_dir });
    const compat_unit = b.addTest(.{ .root_module = compat_unit_mod });
    const compat_unit_step = b.step("compat-unit", "Run the unit tests of compat/zig");
    compat_unit_step.dependOn(&b.addRunArtifact(compat_unit).step);

    const win_target = b.resolveTargetQuery(.{ .cpu_arch = .x86_64, .os_tag = .windows, .abi = .gnu });
    const win_tc = b.addTranslateC(.{
        .root_source_file = b.path("src/common/c.h"),
        .target = win_target,
        .optimize = optimize,
        .link_libc = true,
    });
    win_tc.addIncludePath(.{ .cwd_relative = duckdb_dir });
    win_tc.addIncludePath(.{ .cwd_relative = pq_include });
    const win_mod = b.createModule(.{
        .root_source_file = b.path("src/ffi.zig"),
        .target = win_target,
        .optimize = optimize,
        .link_libc = true,
    });
    win_mod.addImport("c", win_tc.createModule());
    win_mod.addOptions("build_options", opts);
    const win_obj = b.addObject(.{ .name = "duck_windows_check", .root_module = win_mod });
    const win_step = b.step("check-windows", "Cross-compile the Zig library for x86_64-windows-gnu (no Postgres or DuckDB libraries needed)");
    win_step.dependOn(&win_obj.step);

    const e2e_mod = b.createModule(.{
        .root_source_file = b.path("test/e2e.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    const test_filter = b.option([]const u8, "test_filter", "Run only the e2e or perf tests whose name contains this text");
    const e2e = b.addTest(.{
        .root_module = e2e_mod,
        .filters = if (test_filter) |f| &.{f} else &.{},
        .test_runner = .{ .path = b.path("test/e2e_runner.zig"), .mode = .simple },
    });
    const e2e_shards = b.option(usize, "e2e_shards", "Run the e2e tests in this many parallel processes, each on its own ports (default 6)") orelse 6;
    const e2e_step = b.step("e2e", "Run the e2e tests (needs -Dpg_include=... so libduck.so is built)");
    const run_e2e = b.addRunArtifact(e2e);
    run_e2e.setCwd(b.path("."));
    run_e2e.setEnvironmentVariable("E2E_SHARDS", b.fmt("{d}", .{e2e_shards}));
    if (test_filter) |f| run_e2e.setEnvironmentVariable("E2E_FILTER", f);
    if (ext_install) |step| run_e2e.step.dependOn(step);
    e2e_step.dependOn(&run_e2e.step);

    const compat_test_mod = b.createModule(.{
        .root_source_file = b.path("test/compat.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    const compat_test = b.addTest(.{ .root_module = compat_test_mod, .filters = if (test_filter) |f| &.{f} else &.{} });
    const run_compat_test = b.addRunArtifact(compat_test);
    run_compat_test.setCwd(b.path("."));
    if (ext_install) |step| run_compat_test.step.dependOn(step);
    if (compat_install) |step| run_compat_test.step.dependOn(step);
    const compat_test_step = b.step("compat-test", "Run the duck_compat e2e tests in test/compat (needs -Dpg_include=...)");
    compat_test_step.dependOn(&run_compat_test.step);

    const perf_mod = b.createModule(.{
        .root_source_file = b.path("test/perf.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    const perf = b.addTest(.{ .root_module = perf_mod, .filters = if (test_filter) |f| &.{f} else &.{} });
    const run_perf = b.addRunArtifact(perf);
    run_perf.setCwd(b.path("."));
    if (ext_install) |step| run_perf.step.dependOn(step);
    const perf_step = b.step("perf", "Run the perf benchmarks (env vars set the sizes; needs -Dpg_include=...)");
    perf_step.dependOn(&run_perf.step);
}
