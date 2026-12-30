//! Heap profiler: the allocator that records the stack of each allocation,
//! and the pprof profile written from these records (GET /debug/pprof/allocs).
const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;

const Harness = @import("codspeed");

const PprofAllocator = @import("../pprof/PprofAllocator.zig");
const backend = @import("../pprof/backend.zig");

const file = "src/bench/pprof.zig";

/// Each call site and each call depth gives a different allocation stack.
const sites = 8;
const maxDepth = 16;

pub fn run(h: *Harness, io: Io, alloc: Allocator) !void {
    // the server records every allocation, sampling is off
    const allocCases = [_]struct { name: []const u8, depths: usize }{
        .{ .name = "PprofAllocator.allocFree[stacks=8]", .depths = 1 },
        .{ .name = "PprofAllocator.allocFree[stacks=128]", .depths = maxDepth },
    };
    for (allocCases) |c| {
        var state: AllocFree = .{ .io = io, .alloc = alloc, .depths = c.depths };
        try h.bench(file, c.name, &state);
    }

    const profileCases = [_]struct { name: []const u8, sites: usize, depths: usize }{
        .{ .name = "writeHeapProfile[stacks=8]", .sites = sites, .depths = 1 },
        .{ .name = "writeHeapProfile[stacks=128]", .sites = sites, .depths = maxDepth },
    };
    for (profileCases) |c| {
        var state: WriteHeapProfile = .{
            .io = io,
            .alloc = alloc,
            .arena = .init(alloc),
            .sites = c.sites,
            .depths = c.depths,
        };
        defer state.arena.deinit();
        defer state.bufs.deinit(alloc);
        try h.bench(file, c.name, &state);
    }
}

/// Allocates and frees buffers of different sizes from `sites * depths` stacks.
const AllocFree = struct {
    io: Io,
    alloc: Allocator,
    depths: usize,

    pprof: PprofAllocator = undefined,
    bufs: [][]u8 = &.{},

    const allocations = 4096;

    pub fn setup(self: *AllocFree) !void {
        self.pprof = .{ .child = self.alloc, .io = self.io };
        self.bufs = try self.alloc.alloc([]u8, allocations);
    }

    pub fn run(self: *AllocFree) !void {
        const a = self.pprof.allocator();
        for (self.bufs, 0..) |*buf, i| {
            buf.* = try allocFrom(a, i % sites, (i / sites) % self.depths, 16 + (i % 64) * 16);
        }
        for (self.bufs) |buf| a.free(buf);
    }

    pub fn teardown(self: *AllocFree) void {
        self.alloc.free(self.bufs);
        self.pprof.deinit();
    }
};

/// Writes a gzip pprof profile of live allocations made from `sites * depths` stacks.
const WriteHeapProfile = struct {
    io: Io,
    alloc: Allocator,
    // writeHeapProfile does not free all its messages, the arena keeps rounds from growing the heap
    arena: std.heap.ArenaAllocator,
    sites: usize,
    depths: usize,

    pprof: PprofAllocator = undefined,
    bufs: std.ArrayList([]u8) = .empty,
    out: Io.Writer.Allocating = undefined,

    /// several allocations per stack, so the buckets have real counters
    const allocationsPerStack = 4;

    pub fn setup(self: *WriteHeapProfile) !void {
        _ = self.arena.reset(.retain_capacity);
        self.pprof = .{ .child = self.alloc, .io = self.io };
        const a = self.pprof.allocator();
        for (0..self.sites) |site| {
            for (0..self.depths) |depth| {
                for (0..allocationsPerStack) |i| {
                    const buf = try allocFrom(a, site, depth, 32 + i * 64);
                    try self.bufs.append(self.alloc, buf);
                }
            }
        }
        std.debug.assert(self.pprof.stacks.count() == self.sites * self.depths);
        self.out = try .initCapacity(self.alloc, 64 * 1024);
    }

    pub fn run(self: *WriteHeapProfile) !void {
        try backend.writeHeapProfile(self.io, self.arena.allocator(), &self.pprof, &self.out.writer);
        std.debug.assert(self.out.written().len > 0);
    }

    pub fn teardown(self: *WriteHeapProfile) void {
        self.out.deinit();
        const a = self.pprof.allocator();
        for (self.bufs.items) |buf| a.free(buf);
        self.bufs.clearRetainingCapacity();
        self.pprof.deinit();
    }
};

fn allocFrom(a: Allocator, site: usize, depth: usize, len: usize) ![]u8 {
    inline for (0..sites) |s| {
        if (site == s) return @call(.never_inline, allocAt, .{ @as(u8, s), a, depth, len });
    }
    unreachable;
}

/// Each `site` is a separate function, and each recursion level adds a frame,
/// so the PprofAllocator sees a different stack for each (site, depth).
fn allocAt(comptime site: u8, a: Allocator, depth: usize, len: usize) ![]u8 {
    std.debug.assert(len > 1);
    const buf = if (depth == 0)
        try a.alloc(u8, len)
    else
        try @call(.never_inline, allocAt, .{ site, a, depth - 1, len });
    // the write after the call keeps the frame, a tail call would drop it from the stack,
    // the site constant keeps the compiler from merging the functions of different sites
    buf[0] = site;
    buf[1] = @truncate(depth);
    return buf;
}
