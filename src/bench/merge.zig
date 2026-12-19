//! Merge of data tables, as DataRecorder.mergeTables does it:
//! open a block reader for each source table and merge the blocks into a new table.
//! The sources are mem tables, disk tables or both.
//! Only mem sources merge into a mem table, the other sources merge into a disk table.
//!
//! Every source table holds the same streams, the tables follow each other in time.
//! The blocks of a stream from different tables are decoded and merged into one block,
//! a block of the max block size is copied without a decode.
//! In the names, `lines` is the amount of lines in all the source tables.
//! With 160000 lines, every source block has the max block size, so the merge copies all of them.
const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;

const Harness = @import("codspeed");

const fs = @import("../fs.zig");
const MemTable = @import("../store/data/MemTable.zig");
const Table = @import("../store/data/Table.zig");
const TableHeader = @import("../store/data/TableHeader.zig");
const TableWriter = @import("../store/data/TableWriter.zig");
const BlockReader = @import("../store/data/BlockReader.zig");
const TimestampsEncoder = @import("../store/data/TimestampsEncoder.zig");
const CompressionPool = @import("../store/compression/CompressionPool.zig");
const DecompressionPool = @import("../store/compression/DecompressionPool.zig");
const mergeBlocks = @import("../store/data/merge.zig").mergeBlocks;
const data = @import("data.zig");

const file = "src/bench/merge.zig";

const tablesCount = 4;

const Sources = enum {
    mem,
    /// the first half of the tables is on disk, the second half is in memory
    mixed,
    disk,
};

pub fn run(h: *Harness, io: Io, alloc: Allocator) !void {
    const Case = struct { name: []const u8, sources: Sources, streams: usize, linesPerStream: usize };
    const cases = [_]Case{
        .{ .name = "mergeBlocks[mem,streams=4,lines=16000]", .sources = .mem, .streams = 4, .linesPerStream = 1_000 },
        .{ .name = "mergeBlocks[mem,streams=400,lines=16000]", .sources = .mem, .streams = 400, .linesPerStream = 10 },
        .{ .name = "mergeBlocks[mem,streams=4,lines=80000]", .sources = .mem, .streams = 4, .linesPerStream = 5_000 },
        .{ .name = "mergeBlocks[mem,streams=4,lines=160000]", .sources = .mem, .streams = 4, .linesPerStream = 10_000 },
        .{ .name = "mergeBlocks[mixed,streams=4,lines=16000]", .sources = .mixed, .streams = 4, .linesPerStream = 1_000 },
        .{ .name = "mergeBlocks[mixed,streams=400,lines=16000]", .sources = .mixed, .streams = 400, .linesPerStream = 10 },
        .{ .name = "mergeBlocks[mixed,streams=4,lines=80000]", .sources = .mixed, .streams = 4, .linesPerStream = 5_000 },
        .{ .name = "mergeBlocks[mixed,streams=4,lines=160000]", .sources = .mixed, .streams = 4, .linesPerStream = 10_000 },
        .{ .name = "mergeBlocks[disk,streams=4,lines=16000]", .sources = .disk, .streams = 4, .linesPerStream = 1_000 },
        .{ .name = "mergeBlocks[disk,streams=400,lines=16000]", .sources = .disk, .streams = 400, .linesPerStream = 10 },
        .{ .name = "mergeBlocks[disk,streams=4,lines=80000]", .sources = .disk, .streams = 4, .linesPerStream = 5_000 },
        .{ .name = "mergeBlocks[disk,streams=4,lines=160000]", .sources = .disk, .streams = 4, .linesPerStream = 10_000 },
    };

    var anyEnabled = false;
    for (cases) |c| anyEnabled = anyEnabled or h.enabled(file, c.name);
    if (!anyEnabled) return;

    const timestampsEncoders = try TimestampsEncoder.TimestampsEncoderPool.init(alloc, 1);
    defer timestampsEncoders.deinit(alloc);
    const compressionPool = try CompressionPool.init(alloc, 1);
    defer compressionPool.deinit(alloc);
    const decompressionPool = try DecompressionPool.init(alloc, 1);
    defer decompressionPool.deinit(alloc);

    const rootPath = try std.fmt.allocPrint(alloc, "/tmp/ochi-bench-merge-{d}", .{std.c.getpid()});
    defer alloc.free(rootPath);
    try Io.Dir.cwd().createDirPath(io, rootPath);
    defer fs.deleteTreeAbsolute(io, rootPath) catch |err| {
        std.debug.panic("failed to delete '{s}': {s}", .{ rootPath, @errorName(err) });
    };

    for (cases, 0..) |c, caseI| {
        if (!h.enabled(file, c.name)) continue;

        var state: MergeTables = .{
            .io = io,
            .alloc = alloc,
            .timestampsEncoders = timestampsEncoders,
            .compressionPool = compressionPool,
            .decompressionPool = decompressionPool,
            .rootPath = rootPath,
            .caseI = caseI,
            .expectedLen = c.streams * c.linesPerStream * tablesCount,
        };
        defer state.deinit();
        try state.openSources(c.sources, c.streams, c.linesPerStream);
        try h.bench(file, c.name, &state);
    }
}

const MergeTables = struct {
    io: Io,
    alloc: Allocator,
    timestampsEncoders: *TimestampsEncoder.TimestampsEncoderPool,
    compressionPool: *CompressionPool,
    decompressionPool: *DecompressionPool,
    rootPath: []const u8,
    caseI: usize,
    expectedLen: usize,

    sources: std.ArrayList(*Table) = .empty,
    toDisk: bool = false,
    round: usize = 0,

    // destination of a round
    dstPath: []const u8 = "",
    dstMemTable: ?*MemTable = null,
    tableHeader: TableHeader = .{},

    fn openSources(self: *MergeTables, sources: Sources, streams: usize, linesPerStream: usize) !void {
        self.toDisk = sources != .mem;
        try self.sources.ensureTotalCapacity(self.alloc, tablesCount);

        for (0..tablesCount) |tableI| {
            var arena: std.heap.ArenaAllocator = .init(self.alloc);
            defer arena.deinit();
            const lines = try data.generateFrom(arena.allocator(), streams, linesPerStream, tableI * linesPerStream);

            const memTable = try MemTable.init(self.alloc);
            var memTableOwned = true;
            defer if (memTableOwned) memTable.deinit(self.alloc);
            try memTable.addLines(self.io, self.alloc, self.timestampsEncoders, self.compressionPool, lines.sids, lines.linesBySid);

            const onDisk = switch (sources) {
                .mem => false,
                .mixed => tableI < tablesCount / 2,
                .disk => true,
            };
            if (onDisk) {
                // Table owns the path
                const path = try std.fmt.allocPrint(self.alloc, "{s}/src-{d}-{d}", .{ self.rootPath, self.caseI, tableI });
                errdefer self.alloc.free(path);
                try memTable.storeToDisk(self.io, path);
                self.sources.appendAssumeCapacity(try Table.open(self.io, self.alloc, path, self.decompressionPool));
            } else {
                self.sources.appendAssumeCapacity(try Table.fromMem(self.io, self.alloc, memTable, self.decompressionPool));
                memTableOwned = false;
            }
        }
    }

    fn deinit(self: *MergeTables) void {
        for (self.sources.items) |table| table.close(self.io);
        self.sources.deinit(self.alloc);
    }

    pub fn setup(self: *MergeTables) !void {
        if (self.toDisk) {
            self.dstPath = try std.fmt.allocPrint(self.alloc, "{s}/dst-{d}-{d}", .{ self.rootPath, self.caseI, self.round });
        }
        self.round += 1;
    }

    pub fn run(self: *MergeTables) !void {
        var readersBuf: [tablesCount]*BlockReader = undefined;
        var readers = std.ArrayList(*BlockReader).initBuffer(&readersBuf);
        defer for (readers.items) |reader| reader.deinit(self.alloc);

        for (self.sources.items) |table| {
            const reader = switch (table.inner) {
                .mem => try BlockReader.initFromMemTable(self.io, self.alloc, table, self.decompressionPool),
                .disk => try BlockReader.initFromDiskTable(self.io, self.alloc, table, self.decompressionPool),
            };
            readers.appendAssumeCapacity(reader);
        }

        const writer = if (self.toDisk)
            try TableWriter.initDisk(self.io, self.alloc, self.dstPath, false, self.timestampsEncoders, self.compressionPool)
        else blk: {
            self.dstMemTable = try MemTable.init(self.alloc);
            break :blk try TableWriter.initMem(self.alloc, self.dstMemTable.?, self.timestampsEncoders, self.compressionPool);
        };
        defer writer.deinit(self.alloc);

        self.tableHeader = try mergeBlocks(
            self.io,
            self.alloc,
            self.timestampsEncoders,
            self.decompressionPool,
            writer,
            &readers,
            null,
        );
    }

    pub fn teardown(self: *MergeTables) void {
        std.debug.assert(self.tableHeader.len == self.expectedLen);
        self.tableHeader = .{};

        if (self.dstMemTable) |memTable| {
            memTable.deinit(self.alloc);
            self.dstMemTable = null;
        }
        if (self.dstPath.len > 0) {
            fs.deleteTreeAbsolute(self.io, self.dstPath) catch |err| {
                std.debug.panic("failed to delete '{s}': {s}", .{ self.dstPath, @errorName(err) });
            };
            self.alloc.free(self.dstPath);
            self.dstPath = "";
        }
    }
};
