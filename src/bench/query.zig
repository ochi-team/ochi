//! Read path: a query over the blocks of a table.
//! For every block it filters the rows by time and fields,
//! decodes the matched rows and copies them to the sink.
const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;

const Harness = @import("codspeed");

const MemTable = @import("../store/data/MemTable.zig");
const Table = @import("../store/data/Table.zig");
const BlockHeader = @import("../store/data/BlockHeader.zig");
const TimestampsEncoder = @import("../store/data/TimestampsEncoder.zig");
const CompressionPool = @import("../store/compression/CompressionPool.zig");
const DecompressionPool = @import("../store/compression/DecompressionPool.zig");
const BlockQuery = @import("../store/query/BlockQuery.zig");
const Sink = @import("../store/query/Sink.zig");
const Query = @import("../query/Query.zig");
const FilterExpression = Query.FilterExpression;
const data = @import("data.zig");

const file = "src/bench/query.zig";

const streams = 4;
const linesPerStream = 5_000;

pub fn run(h: *Harness, io: Io, alloc: Allocator) !void {
    const levelError: FilterExpression = .{ .predicate = .{ .key = "level", .value = "error", .op = .equal } };
    const status500: FilterExpression = .{ .predicate = .{ .key = "status", .value = "500", .op = .equal } };
    const levelWarn: FilterExpression = .{ .predicate = .{ .key = "level", .value = "warn", .op = .equal } };
    const status500OrWarn: FilterExpression = .{ .orOp = .{ &status500, &levelWarn } };
    const pathNotHealth: FilterExpression = .{ .predicate = .{ .key = "path", .value = "/healthz", .op = .notEqual } };
    const errorNotHealth: FilterExpression = .{ .andOp = .{ &levelError, &pathNotHealth } };
    const message: FilterExpression = .{ .predicate = .{
        .key = "",
        .value = "cache miss for key session:4242, loading from database",
        .op = .equal,
    } };

    const lastNs = data.startNs + linesPerStream * data.stepNs;
    const cases = [_]struct { name: []const u8, query: Query }{
        .{ .name = "BlockQuery.query[all]", .query = .{ .start = 0, .end = std.math.maxInt(u64) } },
        .{ .name = "BlockQuery.query[last_10pct]", .query = .{ .start = lastNs - linesPerStream / 10 * data.stepNs, .end = lastNs } },
        .{ .name = "BlockQuery.query[level=error]", .query = .{ .start = 0, .end = std.math.maxInt(u64), .fieldsExpr = &levelError } },
        .{ .name = "BlockQuery.query[status=500_or_level=warn]", .query = .{ .start = 0, .end = std.math.maxInt(u64), .fieldsExpr = &status500OrWarn } },
        .{ .name = "BlockQuery.query[level=error_and_path!=healthz]", .query = .{ .start = 0, .end = std.math.maxInt(u64), .fieldsExpr = &errorNotHealth } },
        .{ .name = "BlockQuery.query[message=exact]", .query = .{ .start = 0, .end = std.math.maxInt(u64), .fieldsExpr = &message } },
    };

    var anyEnabled = false;
    for (cases) |c| anyEnabled = anyEnabled or h.enabled(file, c.name);
    if (!anyEnabled) return;

    var fx = try Fixture.init(io, alloc);
    defer fx.deinit(io, alloc);

    for (cases) |c| {
        var state: QueryBlocks = .{ .io = io, .alloc = alloc, .fx = &fx, .query = c.query };
        try h.bench(file, c.name, &state);
    }
}

/// A table built from generated lines and its decoded block headers.
const Fixture = struct {
    timestampsEncoders: *TimestampsEncoder.TimestampsEncoderPool,
    decompressionPool: *DecompressionPool,
    table: *Table,
    blockHeaders: std.ArrayList(BlockHeader),

    fn init(io: Io, alloc: Allocator) !Fixture {
        var arena: std.heap.ArenaAllocator = .init(alloc);
        defer arena.deinit();
        const lines = try data.generate(arena.allocator(), streams, linesPerStream);

        const timestampsEncoders = try TimestampsEncoder.TimestampsEncoderPool.init(alloc, 1);
        errdefer timestampsEncoders.deinit(alloc);
        const compressionPool = try CompressionPool.init(alloc, 1);
        defer compressionPool.deinit(alloc);
        const decompressionPool = try DecompressionPool.init(alloc, 1);
        errdefer decompressionPool.deinit(alloc);

        const memTable = try MemTable.init(alloc);
        try memTable.addLines(io, alloc, timestampsEncoders, compressionPool, lines.sids, lines.linesBySid);
        const table = try Table.fromMem(io, alloc, memTable, decompressionPool);
        errdefer table.release(io);

        var blockHeaders: std.ArrayList(BlockHeader) = .empty;
        errdefer blockHeaders.deinit(alloc);
        for (table.indexBlockHeaders) |ibh| {
            const indexBuf = try arena.allocator().alloc(u8, ibh.size);
            const n = try table.readIndex(io, indexBuf, ibh.offset);
            std.debug.assert(n == indexBuf.len);
            try BlockHeader.decodeIndexWindow(io, alloc, decompressionPool, &blockHeaders, indexBuf, ibh);
        }

        return .{
            .timestampsEncoders = timestampsEncoders,
            .decompressionPool = decompressionPool,
            .table = table,
            .blockHeaders = blockHeaders,
        };
    }

    fn deinit(self: *Fixture, io: Io, alloc: Allocator) void {
        self.blockHeaders.deinit(alloc);
        self.table.release(io);
        self.decompressionPool.deinit(alloc);
        self.timestampsEncoders.deinit(alloc);
    }
};

const QueryBlocks = struct {
    io: Io,
    alloc: Allocator,
    fx: *const Fixture,
    query: Query,
    sink: Sink = .{},

    pub fn run(self: *QueryBlocks) !void {
        for (self.fx.blockHeaders.items) |bh| {
            try BlockQuery.queryBlock(
                self.fx.table,
                self.io,
                self.alloc,
                self.fx.timestampsEncoders,
                self.fx.decompressionPool,
                &self.sink,
                bh,
                self.query,
            );
        }
    }

    pub fn teardown(self: *QueryBlocks) void {
        self.sink.deinit(self.alloc);
        self.sink = .{};
    }
};
