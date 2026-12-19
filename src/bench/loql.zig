//! Query language: scan, parse and translate a query string to a Query.
const std = @import("std");
const Allocator = std.mem.Allocator;

const Harness = @import("codspeed");

const Loql = @import("../query/Loql.zig");
const ErrorReporter = @import("../query/ErrorReporter.zig");

const file = "src/bench/loql.zig";

/// a fixed time keeps relative time ranges the same across runs
const nowNs: u64 = 1_750_000_000 * std.time.ns_per_s;

pub fn run(h: *Harness, alloc: Allocator) !void {
    const cases = [_]struct { name: []const u8, query: []const u8 }{
        .{ .name = "Loql.translateQuery[stream]", .query = "[-5m,now] {env=prod}" },
        .{
            .name = "Loql.translateQuery[nested]",
            .query = "[-30s,now] {env=prod and (service=api or host=edge)} (status=500 or message~panic and endpoint!~health)",
        },
        .{
            .name = "Loql.translateQuery[absolute_quoted]",
            .query = "[2026-06-26T06:41:09.924Z,2026-06-26T09:41:09.924Z] {job=local} " ++
                "(_msg=\"@ts=1782478454763 @l=INFO msg=\\\"Ochi in mono mode starting\\\" port=9014 version=\\\"main-027a8736\")",
        },
    };

    for (cases) |c| {
        var state: TranslateQuery = .{ .arena = .init(alloc), .query = c.query };
        defer state.arena.deinit();
        try h.bench(file, c.name, &state);
    }
}

const TranslateQuery = struct {
    arena: std.heap.ArenaAllocator,
    query: []const u8,

    /// one call takes a few microseconds, a batch makes the round long enough to time
    const batch = 100;

    pub fn run(self: *TranslateQuery) !void {
        for (0..batch) |_| {
            _ = self.arena.reset(.retain_capacity);
            const a = self.arena.allocator();
            var loql: Loql = .{};
            var reporter: ErrorReporter = .{};
            const q = try loql.translateQuery(a, &reporter, self.query, nowNs);
            std.mem.doNotOptimizeAway(&q);
        }
    }
};
