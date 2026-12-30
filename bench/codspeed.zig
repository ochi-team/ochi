//! Benchmark harness on top of the CodSpeed instrument-hooks C library.
//!
//! Under `codspeed run -m simulation`, each benchmark runs one warmup round
//! and one measured round.
//! Under `codspeed run -m walltime`, each benchmark runs warmup rounds and then timed rounds,
//! the stats are written to $CODSPEED_PROFILE_FOLDER/results/<pid>.json.
//! Without CodSpeed, the harness times the rounds and prints the median.
//!
//! A benchmark state is a struct with:
//! - `fn run(*State) !void`: the measured code,
//! - optional `fn setup(*State) !void` and `fn teardown(*State) void`,
//!   called before and after each round, not measured.
const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;

const InstrumentHooks = opaque {};
extern fn instrument_hooks_init() ?*InstrumentHooks;
extern fn instrument_hooks_deinit(hooks: *InstrumentHooks) void;
extern fn instrument_hooks_is_instrumented(hooks: *InstrumentHooks) bool;
extern fn instrument_hooks_start_benchmark(hooks: *InstrumentHooks) u8;
extern fn instrument_hooks_stop_benchmark(hooks: *InstrumentHooks) u8;
extern fn instrument_hooks_set_executed_benchmark(hooks: *InstrumentHooks, pid: i32, uri: [*:0]const u8) u8;
extern fn instrument_hooks_set_integration(hooks: *InstrumentHooks, name: [*:0]const u8, version: [*:0]const u8) u8;
extern fn instrument_hooks_add_marker(hooks: *InstrumentHooks, pid: i32, markerType: u8, timestamp: u64) u8;
extern fn instrument_hooks_current_timestamp() u64;

const markerBenchmarkStart: u8 = 2;
const markerBenchmarkEnd: u8 = 3;

const integrationName = "codspeed-zig";
const integrationVersion = "0.1.0";

pub const Error = error{InstrumentHooksFailed};

pub const Mode = enum {
    /// CPU simulation and memory: one measured round
    single,
    /// walltime: timed rounds with stats
    walltime,
    /// not run by CodSpeed: timed rounds printed to stdout
    local,
};

pub const Limits = struct {
    warmupNs: u64,
    maxTimeNs: u64,
    maxRounds: usize,
};

const walltimeLimits: Limits = .{
    .warmupNs = std.time.ns_per_s,
    .maxTimeNs = 3 * std.time.ns_per_s,
    .maxRounds = 10_000,
};

const localLimits: Limits = .{
    .warmupNs = 100 * std.time.ns_per_ms,
    .maxTimeNs = std.time.ns_per_s,
    .maxRounds = 1_000,
};

const RunFn = *const fn (ctx: *anyopaque) callconv(.c) void;

/// The flamegraph root: CodSpeed keeps only the frames under a function
/// whose symbol starts with __codspeed_root_frame__.
/// It is exported to keep its symbol name without the Zig namespace,
/// call it with @call(.never_inline) to keep its frame.
export fn __codspeed_root_frame__run(ctx: *anyopaque, f: RunFn) callconv(.c) void {
    f(ctx);
}

pub const Harness = @This();

io: Io,
alloc: Allocator,
hooks: *InstrumentHooks,
mode: Mode,
pid: i32,
profileFolder: ?[]const u8,
/// runs only benchmarks with a URI containing one of the filters, all when empty
filters: []const []const u8,
results: std.ArrayList(WalltimeBenchmark) = .empty,
roundTimes: std.ArrayList(u64) = .empty,

pub fn init(io: Io, alloc: Allocator, environ: std.process.Environ, filters: []const []const u8) !Harness {
    const hooks = instrument_hooks_init() orelse return Error.InstrumentHooksFailed;
    errdefer instrument_hooks_deinit(hooks);

    var mode: Mode = .local;
    if (instrument_hooks_is_instrumented(hooks)) {
        try check(instrument_hooks_set_integration(hooks, integrationName, integrationVersion));
        const runnerMode = environ.getPosix("CODSPEED_RUNNER_MODE") orelse "";
        mode = if (std.mem.eql(u8, runnerMode, "walltime")) .walltime else .single;
    }

    return .{
        .io = io,
        .alloc = alloc,
        .hooks = hooks,
        .mode = mode,
        .pid = @intCast(std.c.getpid()),
        .profileFolder = environ.getPosix("CODSPEED_PROFILE_FOLDER"),
        .filters = filters,
    };
}

pub fn deinit(self: *Harness) void {
    for (self.results.items) |r| {
        self.alloc.free(r.name);
        self.alloc.free(r.uri);
    }
    self.results.deinit(self.alloc);
    self.roundTimes.deinit(self.alloc);
    instrument_hooks_deinit(self.hooks);
}

/// Returns whether a benchmark must run, use it to skip an expensive shared setup.
pub fn enabled(self: *const Harness, comptime file: []const u8, name: []const u8) bool {
    if (self.filters.len == 0) return true;
    for (self.filters) |filter| {
        if (std.mem.indexOf(u8, file, filter) != null) return true;
        if (std.mem.indexOf(u8, name, filter) != null) return true;
    }
    return false;
}

/// Runs a benchmark, `file` is the benchmark source path relative to the repository root,
/// CodSpeed identifies the benchmark by `file::name`.
pub fn bench(self: *Harness, comptime file: []const u8, name: []const u8, state: anytype) !void {
    if (!self.enabled(file, name)) return;

    const uri = try std.fmt.allocPrintSentinel(self.alloc, "{s}::{s}", .{ file, name }, 0);
    defer self.alloc.free(uri);

    switch (self.mode) {
        .single => {
            _ = try self.round(state, false);
            _ = try self.round(state, true);
            try check(instrument_hooks_set_executed_benchmark(self.hooks, self.pid, uri));
        },
        .walltime => {
            try check(instrument_hooks_start_benchmark(self.hooks));
            try self.timedRounds(state, walltimeLimits);
            try check(instrument_hooks_stop_benchmark(self.hooks));
            try check(instrument_hooks_set_executed_benchmark(self.hooks, self.pid, uri));

            const result = try WalltimeBenchmark.init(self.alloc, name, uri, walltimeLimits, self.roundTimes.items);
            errdefer {
                self.alloc.free(result.name);
                self.alloc.free(result.uri);
            }
            try self.results.append(self.alloc, result);
        },
        .local => {
            try self.timedRounds(state, localLimits);
            const times = self.roundTimes.items;
            std.mem.sort(u64, times, {}, std.sort.asc(u64));
            std.debug.print("{s}: median {d}ns, min {d}ns, {d} rounds\n", .{
                uri,
                times[times.len / 2],
                times[0],
                times.len,
            });
        },
    }
}

/// Writes walltime results for the CodSpeed runner, call it after all the benchmarks.
pub fn finish(self: *Harness) !void {
    if (self.mode != .walltime) return;

    const results: WalltimeResults = .{
        .creator = .{ .name = integrationName, .version = integrationVersion, .pid = self.pid },
        .instrument = .{ .type = "walltime" },
        .benchmarks = self.results.items,
    };
    const json = try std.json.Stringify.valueAlloc(self.alloc, results, .{});
    defer self.alloc.free(json);

    const folder = self.profileFolder orelse ".codspeed";
    const dirPath = try std.fs.path.join(self.alloc, &.{ folder, "results" });
    defer self.alloc.free(dirPath);
    try Io.Dir.cwd().createDirPath(self.io, dirPath);

    const fileName = try std.fmt.allocPrint(self.alloc, "{d}.json", .{self.pid});
    defer self.alloc.free(fileName);
    const filePath = try std.fs.path.join(self.alloc, &.{ dirPath, fileName });
    defer self.alloc.free(filePath);
    try Io.Dir.cwd().writeFile(self.io, .{ .sub_path = filePath, .data = json });
}

/// Runs warmup rounds, then timed rounds until a limit is reached,
/// keeps the timed rounds durations in roundTimes.
fn timedRounds(self: *Harness, state: anytype, limits: Limits) !void {
    self.roundTimes.clearRetainingCapacity();

    // warmup gives the time of a round to plan the amount of timed rounds,
    // at least one warmup round always runs
    var warmupNs: u64 = 0;
    var warmupRounds: u64 = 0;
    while (warmupRounds == 0 or warmupNs < limits.warmupNs) {
        warmupNs += try self.round(state, false);
        warmupRounds += 1;
    }
    const roundNs = @max(1, warmupNs / warmupRounds);
    const rounds = std.math.clamp(limits.maxTimeNs / roundNs, 1, limits.maxRounds);

    try self.roundTimes.ensureTotalCapacity(self.alloc, rounds);
    for (0..rounds) |_| {
        self.roundTimes.appendAssumeCapacity(try self.round(state, true));
    }
}

/// Runs setup, the measured code and teardown, returns the duration of the measured code.
fn round(self: *Harness, state: anytype, measured: bool) !u64 {
    const State = @typeInfo(@TypeOf(state)).pointer.child;
    if (@hasDecl(State, "setup")) try state.setup();
    defer if (@hasDecl(State, "teardown")) state.teardown();

    var call: Call(State) = .{ .state = state };
    const simulated = measured and self.mode == .single;

    if (simulated) try check(instrument_hooks_start_benchmark(self.hooks));
    const start = instrument_hooks_current_timestamp();
    @call(.never_inline, __codspeed_root_frame__run, .{ &call, Call(State).invoke });
    const end = instrument_hooks_current_timestamp();
    if (simulated) try check(instrument_hooks_stop_benchmark(self.hooks));
    try call.result;

    if (measured and self.mode == .walltime) {
        try check(instrument_hooks_add_marker(self.hooks, self.pid, markerBenchmarkStart, start));
        try check(instrument_hooks_add_marker(self.hooks, self.pid, markerBenchmarkEnd, end));
    }
    return end - start;
}

/// Adapts `State.run` to the C calling convention of the root frame.
fn Call(comptime State: type) type {
    return struct {
        state: *State,
        result: anyerror!void = {},

        fn invoke(ctx: *anyopaque) callconv(.c) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.result = self.state.run();
        }
    };
}

fn check(code: u8) Error!void {
    if (code != 0) return Error.InstrumentHooksFailed;
}

// Walltime results format of the CodSpeed runner,
// field names follow the runner JSON schema.

const WalltimeResults = struct {
    creator: struct {
        name: []const u8,
        version: []const u8,
        pid: i32,
    },
    instrument: struct {
        type: []const u8,
    },
    benchmarks: []const WalltimeBenchmark,
};

const WalltimeBenchmark = struct {
    name: []const u8,
    uri: []const u8,
    config: struct {
        warmup_time_ns: ?f64 = null,
        min_round_time_ns: ?f64 = null,
        max_time_ns: ?f64 = null,
        max_rounds: ?u64 = null,
    },
    stats: Stats,

    const Stats = struct {
        min_ns: f64,
        max_ns: f64,
        mean_ns: f64,
        stdev_ns: f64,
        q1_ns: f64,
        median_ns: f64,
        q3_ns: f64,
        rounds: u64,
        /// seconds
        total_time: f64,
        iqr_outlier_rounds: u64,
        stdev_outlier_rounds: u64,
        iter_per_round: u64,
        warmup_iters: u64,
    };

    /// Computes the stats the same way as the CodSpeed runner does for `codspeed exec`.
    fn init(alloc: Allocator, name: []const u8, uri: []const u8, limits: Limits, times: []u64) !WalltimeBenchmark {
        std.debug.assert(times.len > 0);
        std.mem.sort(u64, times, {}, std.sort.asc(u64));

        var total: f64 = 0;
        for (times) |t| total += @floatFromInt(t);
        const n: f64 = @floatFromInt(times.len);
        const mean = total / n;

        var variance: f64 = 0;
        if (times.len > 1) {
            for (times) |t| {
                const d = @as(f64, @floatFromInt(t)) - mean;
                variance += d * d;
            }
            variance /= n - 1;
        }
        const stdev = @sqrt(variance);

        const median = if (times.len % 2 == 0)
            (@as(f64, @floatFromInt(times[times.len / 2 - 1])) + @as(f64, @floatFromInt(times[times.len / 2]))) / 2
        else
            @as(f64, @floatFromInt(times[times.len / 2]));
        const q1 = quantile(times, 0.25);
        const q3 = quantile(times, 0.75);

        const iqr = q3 - q1;
        var iqrOutliers: u64 = 0;
        var stdevOutliers: u64 = 0;
        for (times) |t| {
            const v: f64 = @floatFromInt(t);
            if (v < q1 - 1.5 * iqr or v > q3 + 1.5 * iqr) iqrOutliers += 1;
            if (@abs(v - mean) > 2 * stdev) stdevOutliers += 1;
        }

        const ownedName = try alloc.dupe(u8, name);
        errdefer alloc.free(ownedName);
        const ownedUri = try alloc.dupe(u8, uri);

        return .{
            .name = ownedName,
            .uri = ownedUri,
            .config = .{
                .warmup_time_ns = @floatFromInt(limits.warmupNs),
                .max_time_ns = @floatFromInt(limits.maxTimeNs),
                .max_rounds = limits.maxRounds,
            },
            .stats = .{
                .min_ns = @floatFromInt(times[0]),
                .max_ns = @floatFromInt(times[times.len - 1]),
                .mean_ns = mean,
                .stdev_ns = stdev,
                .q1_ns = q1,
                .median_ns = median,
                .q3_ns = q3,
                .rounds = times.len,
                .total_time = total / std.time.ns_per_s,
                .iqr_outlier_rounds = iqrOutliers,
                .stdev_outlier_rounds = stdevOutliers,
                .iter_per_round = 1,
                .warmup_iters = 0,
            },
        };
    }

    /// Exclusive method quantile, same as Python statistics.quantiles.
    fn quantile(sorted: []const u64, p: f64) f64 {
        const n = sorted.len;
        if (n == 1) return @floatFromInt(sorted[0]);
        if (n == 2) return @as(f64, @floatFromInt(sorted[0])) * (1 - p) + @as(f64, @floatFromInt(sorted[1])) * p;

        const pos = @max(0, p * @as(f64, @floatFromInt(n + 1)) - 1);
        const idx: usize = @intFromFloat(@floor(pos));
        const frac = pos - @floor(pos);
        if (idx + 1 < n) {
            return @as(f64, @floatFromInt(sorted[idx])) * (1 - frac) + @as(f64, @floatFromInt(sorted[idx + 1])) * frac;
        }
        return @floatFromInt(sorted[@min(idx, n - 1)]);
    }
};
