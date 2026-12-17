const std = @import("std");

// Rul vs DuckDB harness (stage 0/1 of the Rul plan).
//   zig build -Doptimize=ReleaseFast -Dduckdb_dir=<dir with duckdb.h + libduckdb.so 2.0.1> -Drul=<rul 1.3.1 binary>
//   ./zig-out/bin/rulbench [rows] [reps]
pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const duckdb_dir = b.option([]const u8, "duckdb_dir", "Directory containing duckdb.h and libduckdb.so (DuckDB 2.0.1)") orelse "/opt/duckdb2";
    const rul_bin = b.option([]const u8, "rul", "Path to the rul toolchain binary (v1.3.1)") orelse "rul";

    // Compile the Rul kernels into a C-ABI shared library plus its generated header.
    const rk = b.addSystemCommand(&.{ rul_bin, "build", "--shared", "--header" });
    const hdr = rk.addOutputFileArg("rulk.h");
    rk.addArg("-o");
    const so = rk.addOutputFileArg("librulk.so");
    rk.addFileArg(b.path("kernels/kernels.rul"));

    const tc = b.addTranslateC(.{
        .root_source_file = b.path("src/c.h"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    tc.addIncludePath(.{ .cwd_relative = duckdb_dir });
    tc.addIncludePath(hdr.dirname());

    const mod = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    mod.addImport("c", tc.createModule());
    mod.addLibraryPath(.{ .cwd_relative = duckdb_dir });
    mod.linkSystemLibrary("duckdb", .{});
    mod.addRPath(.{ .cwd_relative = duckdb_dir });
    mod.addObjectFile(so);
    mod.addRPath(so.dirname());

    const exe = b.addExecutable(.{ .name = "rulbench", .root_module = mod });
    b.installArtifact(exe);

    const run = b.addRunArtifact(exe);
    b.step("run", "Run the Rul vs DuckDB harness").dependOn(&run.step);
}
