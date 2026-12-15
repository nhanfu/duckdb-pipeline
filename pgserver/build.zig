const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const duckdb_dir = b.option([]const u8, "duckdb_dir", "Directory containing duckdb.h and libduckdb.so") orelse "/opt/duckdb";

    const duck_tc = b.addTranslateC(.{
        .root_source_file = b.path("../node/src/duck_c.h"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    duck_tc.addIncludePath(.{ .cwd_relative = duckdb_dir });
    const duck_c = duck_tc.createModule();

    const ssl_tc = b.addTranslateC(.{
        .root_source_file = b.path("../node/src/tls_c.h"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    const ssl_c = ssl_tc.createModule();

    const wire = b.createModule(.{
        .root_source_file = b.path("../node/src/wire.zig"),
        .target = target,
        .optimize = optimize,
    });
    const tls = b.createModule(.{
        .root_source_file = b.path("../node/src/tls.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    tls.addImport("sslc", ssl_c);
    const token = b.createModule(.{
        .root_source_file = b.path("../node/src/token.zig"),
        .target = target,
        .optimize = optimize,
    });

    const server_mod = b.createModule(.{
        .root_source_file = b.path("src/server.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    server_mod.addImport("duckc", duck_c);
    server_mod.addImport("wire", wire);
    server_mod.addImport("tls", tls);
    server_mod.addImport("token", token);
    linkLibs(server_mod, duckdb_dir);

    const exe = b.addExecutable(.{
        .name = "duck-pgserver",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "server", .module = server_mod },
                .{ .name = "token", .module = token },
            },
        }),
    });
    linkLibs(exe.root_module, duckdb_dir);
    b.installArtifact(exe);

    const tests = b.addTest(.{ .root_module = server_mod });
    const run_tests = b.addRunArtifact(tests);
    b.step("test", "Run the protocol server tests").dependOn(&run_tests.step);
}

fn linkLibs(m: *std.Build.Module, duckdb_dir: []const u8) void {
    m.linkSystemLibrary("ssl", .{});
    m.linkSystemLibrary("crypto", .{});
    m.addLibraryPath(.{ .cwd_relative = duckdb_dir });
    m.linkSystemLibrary("duckdb", .{});
    m.addRPath(.{ .cwd_relative = duckdb_dir });
}
