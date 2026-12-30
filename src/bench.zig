//! Benchmarks entry point, see `zig build bench`.
//! Arguments filter the benchmarks by a substring of their URI, e.g. `zig build bench -- BlockQuery`.
const std = @import("std");

const Harness = @import("codspeed");
const Logger = @import("logging");

const ingest = @import("bench/ingest.zig");
const query = @import("bench/query.zig");
const loql = @import("bench/loql.zig");
const pprof = @import("bench/pprof.zig");
const merge = @import("bench/merge.zig");

pub fn main(init: std.process.Init) !void {
    // the release server allocator
    const alloc = std.heap.c_allocator;
    const io = init.io;

    try Logger.setup(io, alloc, .{ .level = .Warn });
    defer Logger.deinit();

    const args = try init.minimal.args.toSlice(init.arena.allocator());

    var h = try Harness.init(io, alloc, init.minimal.environ, args[1..]);
    defer h.deinit();

    try ingest.run(&h, io, alloc);
    try query.run(&h, io, alloc);
    try loql.run(&h, alloc);
    try pprof.run(&h, io, alloc);
    try merge.run(&h, io, alloc);

    try h.finish();
}
