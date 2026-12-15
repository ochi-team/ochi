//! Write path: a flush of accumulated lines into an in-memory table.
//! It sorts the lines, splits them into blocks, encodes the columns and timestamps,
//! builds bloom filters and compresses the result.
const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;

const Harness = @import("codspeed");

const MemTable = @import("../store/data/MemTable.zig");
const TimestampsEncoder = @import("../store/data/TimestampsEncoder.zig");
const CompressionPool = @import("../store/compression/CompressionPool.zig");
const data = @import("data.zig");

const file = "src/bench/ingest.zig";

pub fn run(h: *Harness, io: Io, alloc: Allocator) !void {
    const cases = [_]struct { name: []const u8, streams: usize, linesPerStream: usize }{
        .{ .name = "MemTable.addLines[streams=1,lines=10000]", .streams = 1, .linesPerStream = 10_000 },
        .{ .name = "MemTable.addLines[streams=200,lines=50]", .streams = 200, .linesPerStream = 50 },
    };

    const timestampsEncoders = try TimestampsEncoder.TimestampsEncoderPool.init(alloc, 1);
    defer timestampsEncoders.deinit(alloc);
    const compressionPool = try CompressionPool.init(alloc, 1);
    defer compressionPool.deinit(alloc);

    for (cases) |c| {
        var state: AddLines = .{
            .io = io,
            .alloc = alloc,
            .arena = .init(alloc),
            .timestampsEncoders = timestampsEncoders,
            .compressionPool = compressionPool,
            .streams = c.streams,
            .linesPerStream = c.linesPerStream,
        };
        defer state.arena.deinit();
        try h.bench(file, c.name, &state);
    }
}

const AddLines = struct {
    io: Io,
    alloc: Allocator,
    arena: std.heap.ArenaAllocator,
    timestampsEncoders: *TimestampsEncoder.TimestampsEncoderPool,
    compressionPool: *CompressionPool,
    streams: usize,
    linesPerStream: usize,

    lines: data.Lines = undefined,
    memTable: *MemTable = undefined,

    // addLines sorts the lines and fields in place,
    // so every round gets new unsorted lines
    pub fn setup(self: *AddLines) !void {
        _ = self.arena.reset(.retain_capacity);
        self.lines = try data.generate(self.arena.allocator(), self.streams, self.linesPerStream);
        self.memTable = try MemTable.init(self.alloc);
    }

    pub fn run(self: *AddLines) !void {
        try self.memTable.addLines(
            self.io,
            self.alloc,
            self.timestampsEncoders,
            self.compressionPool,
            self.lines.sids,
            self.lines.linesBySid,
        );
    }

    pub fn teardown(self: *AddLines) void {
        self.memTable.deinit(self.alloc);
    }
};
