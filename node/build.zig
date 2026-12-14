const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const duckdb_dir = b.option([]const u8, "duckdb_dir", "Directory containing duckdb.h and libduckdb.so") orelse "/opt/duckdb";

    const tc = b.addTranslateC(.{
        .root_source_file = b.path("src/duck_c.h"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    tc.addIncludePath(.{ .cwd_relative = duckdb_dir });
    const duck_c = tc.createModule();

    const pq_include = b.option([]const u8, "pq_include", "Directory containing libpq-fe.h") orelse "/usr/include/postgresql";
    const pqtc = b.addTranslateC(.{
        .root_source_file = b.path("src/pq_c.h"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    pqtc.addIncludePath(.{ .cwd_relative = pq_include });
    const pq_c = pqtc.createModule();

    const sslc_tc = b.addTranslateC(.{
        .root_source_file = b.path("src/tls_c.h"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    const ssl_c = sslc_tc.createModule();

    const exe = b.addExecutable(.{
        .name = "duck-node",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    exe.root_module.addImport("duckc", duck_c);
    exe.root_module.addImport("pqc", pq_c);
    exe.root_module.addImport("sslc", ssl_c);
    exe.root_module.linkSystemLibrary("ssl", .{});
    exe.root_module.linkSystemLibrary("crypto", .{});
    exe.root_module.linkSystemLibrary("pq", .{});
    exe.root_module.addLibraryPath(.{ .cwd_relative = duckdb_dir });
    exe.root_module.linkSystemLibrary("duckdb", .{});
    exe.root_module.addRPath(.{ .cwd_relative = duckdb_dir });
    b.installArtifact(exe);

    const run = b.addRunArtifact(exe);
    b.step("run", "Run duck-node with a config file (pass it after --)").dependOn(&run.step);

    const tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    tests.root_module.addImport("duckc", duck_c);
    tests.root_module.addImport("pqc", pq_c);
    tests.root_module.addImport("sslc", ssl_c);
    tests.root_module.linkSystemLibrary("ssl", .{});
    tests.root_module.linkSystemLibrary("crypto", .{});
    tests.root_module.linkSystemLibrary("pq", .{});
    tests.root_module.addLibraryPath(.{ .cwd_relative = duckdb_dir });
    tests.root_module.linkSystemLibrary("duckdb", .{});
    tests.root_module.addRPath(.{ .cwd_relative = duckdb_dir });
    const test_step = b.step("test", "Run duck-node unit tests");
    test_step.dependOn(&b.addRunArtifact(tests).step);
}
