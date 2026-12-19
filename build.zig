// build - builds the ochi main server executable
// - release - flags the executable as the stable release
// - pprof - enable allocator pprof api, exposes allocations pprof endpoint
// zig build run - same as zig build, but runs the resulted executable
//
// zig build btest - builds the main app test binary into zig-out/bin/test
// - test-filter - string filter to run specific tests
// - allocation-failures - enable exhaustive allocation failures
// zig build test - runs the combined test binary
//
// build test-main - runs only main app tests, supports all the test flags
// build test-{encoding,cli,sack,logging,etc.} - runs only designated package tests
//
// build sack - runs soak testing from apps/sack
//
// build bench - runs the benchmarks, args after -- filter them by name
// build bbench - builds the benchmarks into zig-out/bin/bench
//
// build kcov - runs unit tests and reports its coverage
//
// build check - editor command, used internally in zls
// TODO: btest and test commands are inconsistent,
// test runs all the tests,
// btest builds only main tests,
// historically btest was introduced only for editor needs in order to debug app tests,
// but ideally we have either 2 btest (btest and btest-{main,etc.})
// or we make btest building all the binary, which is not easy to solve and performance wise not the best,
// therefore it hurts a human driving an IDE feedback loop

const std = @import("std");

const TestRunner = std.Build.Step.Compile.TestRunner;

const coverage = @import("src/build/coverage.zig");
const executable = @import("src/build/executable.zig");
const install = @import("src/build/install.zig");
const run = @import("src/build/run.zig");
const testing = @import("src/build/testing.zig");

pub fn build(b: *std.Build) void {
    // ------- options -------

    // TODO: find what is baseline and how to setup a proper target including v3/v4,
    // depends on the deployment target
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    // explicit release flag since we use ReleaseSafe for profiling
    const release = b.option(bool, "release", "Release") orelse false;

    const versionArgs = &[_][]const u8{ "sh", "-c", "git describe --exact-match --tags HEAD 2>/dev/null || echo \"$(git rev-parse --abbrev-ref HEAD)-$(git rev-parse --short HEAD)\"" };
    const version = b.run(versionArgs);

    const pprofEnabled = b.option(
        bool,
        "pprof",
        "Enable pprof profile",
    ) orelse false;

    const rootOptions: executable.RootOptions = .{
        .version = version,
        .release = release,
        .pprof = pprofEnabled,
    };

    // Allow the user to enable or disable Tracy support with a build flag
    const tracyEnabled = b.option(
        bool,
        "tracy",
        "Build with Tracy support.",
    ) orelse false;

    // test filter to run a specific set of tests
    const test_filter = b.option([]const []const u8, "test-filter", "Test filter");
    // enables checkAllAllocationFailures do real work,
    // otherwise it's noop since it makes the tests a way longer
    const allocationFailures = b.option(bool, "allocation-failures", "Enable exhaustive, slow allocation-failure sweeps") orelse false;

    // ------- dependencies -------

    // 3d party dependencies
    const zeit = b.dependency("zeit", .{
        .target = target,
        .optimize = optimize,
    });
    const httpz = b.dependency("httpz", .{
        .target = target,
        .optimize = optimize,
    });
    const snappy = b.dependency("snappy", .{
        .target = target,
        .optimize = optimize,
    });
    const zint = b.dependency("zint", .{
        .target = target,
        .optimize = optimize,
    });
    const metrics = b.dependency("metrics", .{
        .target = target,
        .optimize = optimize,
    });
    const logz = b.dependency("logz", .{
        .target = target,
        .optimize = optimize,
    });
    const tracy = b.dependency("tracy", .{
        .target = target,
        .optimize = optimize,
    });
    const xev = b.dependency("xev", .{
        .target = target,
        .optimize = optimize,
    });

    // C dependencies
    const zstd_dependency = b.dependency("zstd", .{
        .target = target,
        .optimize = optimize,
    });

    // ------- modules -------

    // Create C bindings module
    const cModule = b.createModule(.{
        .root_source_file = b.path("src/lib/c/c.zig"),
        .target = target,
        .optimize = optimize,
    });
    cModule.linkLibrary(zstd_dependency.artifact("zstd"));

    // inner modules
    const cliModule = b.addModule("cli", .{
        .root_source_file = b.path("src/lib/cli/cli.zig"),
        .target = target,
        .optimize = optimize,
    });
    const loggerModule = b.createModule(.{
        .root_source_file = b.path("src/lib/logging/logging.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "logz", .module = logz.module("logz") },
        },
    });
    const encodeModule = b.createModule(.{
        .root_source_file = b.path("src/lib/encoding/root.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "c", .module = cModule },
            .{ .name = "logging", .module = loggerModule },
        },
    });

    // ------- test runner -------
    const testRunner: TestRunner = .{ .path = b.path("src/build/test_runner.zig"), .mode = .server };

    // ------- shared imports -------

    // all the projects imports, main bin and tests
    const tracyImpl = if (tracyEnabled) "tracy_impl_enabled" else "tracy_impl_disabled";
    const imports = [_]std.Build.Module.Import{
        .{ .name = "cli", .module = cliModule },
        .{ .name = "zeit", .module = zeit.module("zeit") },
        .{ .name = "httpz", .module = httpz.module("httpz") },
        .{ .name = "snappy", .module = snappy.module("snappy") },
        .{ .name = "zint", .module = zint.module("zint") },
        .{ .name = "metrics", .module = metrics.module("metrics") },
        .{ .name = "logz", .module = logz.module("logz") },
        .{ .name = "logging", .module = loggerModule },
        .{ .name = "tracy", .module = tracy.module("tracy") },
        .{ .name = "tracy_impl", .module = tracy.module(tracyImpl) },
        .{ .name = "c", .module = cModule },
        .{ .name = "encoding", .module = encodeModule },
        .{ .name = "xev", .module = xev.module("xev") },
    };

    // ------- benchmarks harness -------
    //
    // CodSpeed instrument-hooks is a git submodule,
    // init it with: git submodule update --init bench/instrument-hooks

    const codspeedModule = b.createModule(.{
        .root_source_file = b.path("bench/codspeed.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    codspeedModule.addCSourceFile(.{
        .file = b.path("bench/instrument-hooks/dist/core.c"),
        // the generated C code has harmless warnings
        .flags = &.{ "-std=c11", "-Wno-format", "-Wno-unused-variable", "-Wno-unused-parameter", "-Wno-unused-but-set-variable" },
    });
    codspeedModule.addIncludePath(b.path("bench/instrument-hooks/includes"));
    const benchImports = imports ++ [_]std.Build.Module.Import{
        .{ .name = "codspeed", .module = codspeedModule },
    };

    // ------- executables -------

    const executables = executable.addExecutables(b, target, optimize, &.{
        .{
            .id = .ochi,
            .root = b.path("src/main.zig"),
            .imports = &imports,
            .options = rootOptions,
        },
        .{
            .id = .scooby,
            .root = b.path("src/scooby.zig"),
            .imports = &imports,
            .options = rootOptions,
        },
        .{
            .id = .sack,
            .root = b.path("src/apps/sack/main.zig"),
            .imports = &.{
                .{ .name = "zeit", .module = zeit.module("zeit") },
                .{ .name = "cli", .module = cliModule },
            },
        },
        .{
            .id = .bench,
            .root = b.path("src/bench.zig"),
            .imports = &benchImports,
        },
    });
    const exe = executables.get(.ochi);
    const scooby_exe = executables.get(.scooby);
    const sack_exe = executables.get(.sack);
    const bench_exe = executables.get(.bench);

    // ------- run steps -------

    run.addRuns(b, &.{
        .{
            .artifact = exe,
            .step = "run",
            .description = "Run the application",
            .forwardArgs = true,
        },
        .{
            .artifact = scooby_exe,
            .step = "scooby",
            .description = "Run the Scooby data debug tool",
            .forwardArgs = true,
        },
        .{
            .artifact = sack_exe,
            .step = "sack",
            .description = "Run the external-server single-record smoke check",
            .forwardArgs = true,
        },
        .{
            .artifact = bench_exe,
            .step = "bench",
            .description = "Run the benchmarks, args filter them by name",
            .forwardArgs = true,
        },
    });

    // ------- test suites -------
    //
    // defiens test compile targets,
    // it couples to root = all_tests.zig that doesn't exist yet,
    // discovery step generates them

    const testSuites = testing.addTestSuites(b, target, optimize, testRunner, test_filter orelse &.{}, allocationFailures, &.{
        .{
            .id = .main,
            .root = b.path("src/main.zig"),
            // Preserve module imports even when combined discovery also imports their sources.
            .imports = &imports,
            .options = rootOptions,
        },
        .{
            .id = .encoding,
            .root = b.path("src/lib/encoding/all_tests.zig"),
            .imports = &.{
                .{ .name = "c", .module = cModule },
                .{ .name = "logging", .module = loggerModule },
            },
        },
        .{
            .id = .cli,
            .root = b.path("src/lib/cli/all_tests.zig"),
        },
        .{
            .id = .sack,
            .root = b.path("src/apps/sack/all_tests.zig"),
            .imports = &.{
                .{ .name = "zeit", .module = zeit.module("zeit") },
                .{ .name = "cli", .module = cliModule },
            },
        },
        .{
            .id = .logging,
            .root = b.path("src/lib/logging/all_tests.zig"),
            .imports = &.{
                .{ .name = "logz", .module = logz.module("logz") },
            },
        },
    });
    const suites = testSuites.entries;
    const unit_tests = testSuites.get(.main);

    // ------- test discovery -------
    //
    // generates tests entry point files
    // required to run testSuites

    testing.addDiscoveries(b, testSuites, &.{
        .{
            .sourceDir = "src/",
            .output = "src/all_tests.zig",
            .excludeDirs = &.{ "src/lib/encoding/", "src/lib/cli/", "src/apps/sack/", "src/lib/logging/" },
            .consumers = &.{.main},
        },
        .{
            .sourceDir = "src/lib/encoding/",
            .output = "src/lib/encoding/all_tests.zig",
            .consumers = &.{.encoding},
        },
        .{
            .sourceDir = "src/lib/cli/",
            .output = "src/lib/cli/all_tests.zig",
            .consumers = &.{.cli},
        },
        .{
            .sourceDir = "src/apps/sack/",
            .output = "src/apps/sack/all_tests.zig",
            .consumers = &.{.sack},
        },
        .{
            .sourceDir = "src/lib/logging/",
            .output = "src/lib/logging/all_tests.zig",
            .consumers = &.{.logging},
        },
    });

    // ------- test steps and aliases -------
    //
    // defines test step to run the suites

    const test_step = b.step("test", "Run all standalone test suites");

    for (suites) |suite| {
        const runner = b.addRunArtifact(suite.tests);
        test_step.dependOn(&runner.step);
        const name = @tagName(suite.id);
        const stepName = b.fmt("test-{s}", .{name});
        const suite_step = b.step(stepName, b.fmt("Run only the {s} test suite", .{name}));
        suite_step.dependOn(&runner.step);
        if (suite.id == .main) {
            b.step("test-app", "Alias for test-main").dependOn(suite_step);
        }
    }

    // ------- installation -------

    install.addInstalls(b, &.{
        .{ .artifact = exe, .destination = .default },
        .{
            .artifact = unit_tests,
            .options = .{ .dest_sub_path = "test" },
            .destination = .{ .step = .{
                .name = "btest",
                .description = "Build and install bin/test for the main app without running tests",
            } },
        },
        .{
            .artifact = bench_exe,
            .destination = .{ .step = .{
                .name = "bbench",
                .description = "Build and install bin/bench without running the benchmarks",
            } },
        },
    });

    // ------- coverage -------

    coverage.addCoverage(b, .{
        .suites = suites,
        .includePath = b.pathFromRoot("src"),
        .outputPath = b.pathFromRoot("cov"),
        .step = "kcov",
        .description = "Run all test suites and merge their coverage report",
    });

    // ------- compile checks -------

    const check = b.step("check", "Check if compiles");
    check.dependOn(&exe.step);
    check.dependOn(&scooby_exe.step);
    check.dependOn(&sack_exe.step);
    for (suites) |suite| check.dependOn(&suite.tests.step);
}
