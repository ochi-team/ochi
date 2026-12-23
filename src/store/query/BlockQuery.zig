const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const assert = std.debug.assert;

const Table = @import("../data/Table.zig");
const BlockHeader = @import("../data/BlockHeader.zig");
const Query = @import("../../query/Query.zig");
const FilterExpression = Query.FilterExpression;

const Tokenizer = @import("../bloom/Tokenizer.zig");
const tokenHashes = @import("../bloom/bloom.zig").tokenHashes;
const Unpacker = @import("../data/Unpacker.zig").Unpacker(false);
const DecompressionPool = @import("../compression/DecompressionPool.zig");
const TimestampsEncoderPool = @import("../data/TimestampsEncoder.zig").TimestampsEncoderPool;

const encoding = @import("encoding");
const Decoder = encoding.Decoder;

const QueryResult = @import("QueryResult.zig");
const Sink = @import("Sink.zig");
const Line = @import("../lines.zig").Line;
const Field = @import("../lines.zig").Field;
const copyFields = @import("../lines.zig").copyFields;
const Logger = @import("logging");
const msgKey = @import("../lines.zig").msgKey;
const ValuesDecoder = @import("../data/ValuesDecoder.zig");
const clause = @import("clause.zig");

const ColumnsHeaderIndex = @import("../../store/data/ColumnsHeaderIndex.zig");
const Column = @import("../../store/data/Column.zig");
const ColumnHeader = @import("../../store/data/ColumnHeader.zig");
const bloom = @import("../bloom/bloom.zig");
const BloomFilter = @import("../bloom/BloomFilter.zig");
const matchPredicateByAll = @import("match.zig").matchPredicateByAll;

const Block = @import("../data/Block.zig");
const BlockData = @import("../../store/data/BlockData.zig");
const maxBloomTokensBlockSize = BlockData.maxBloomTokensBlockSize;
const maxValuesBlockSize = BlockData.maxValuesBlockSize;
const maxColumnsHeaderIndexSize = BlockData.maxColumnsHeaderIndexSize;
const maxColumnsHeaderSize = BlockData.maxColumnsHeaderSize;
const UnpackError = @import("../data/Unpacker.zig").UnpackError;
const ColumnDict = @import("../data/ColumnDict.zig");
const ValuesEncoder = @import("../data/ValuesEncoder.zig");
const parseTimestampISO8601 = @import("../../stds/time.zig").parseTimestampISO8601;

const DecodeError = ValuesDecoder.DecodeError;

pub const Error = Allocator.Error || Io.File.ReadPositionalError || UnpackError || encoding.Error || DecodeError || error{
    InvalidInput,
    PartialExpressionUnwrap,
    UnexpectedExpression,
    UnsupportedMatchOperation,
    UnsupportedValueType,
    TokensBufTooSmall,
    ColumnShardNotFound,
};

// TODO: support caching of the query
// it requires implementing an arena that tracks usage of the memory in order to support LFU eviction,
// and validate the the computed buffers are not computed twice to query the same block

const BlockQuery = @This();

io: Io,
alloc: Allocator,
table: *const Table,
blockHeader: *const BlockHeader,

unpacker: Unpacker,
decoder: ValuesDecoder = .{},
timestampsEncoders: *TimestampsEncoderPool,
timestampsCache: ?[]u64 = null,

// caches, initialized empty
exactHashesCache: std.StringHashMapUnmanaged([]u64) = .empty,
invariantColumnCache: std.ArrayList(Column) = .empty,
columnHeaderCache: std.ArrayList(ColumnHeader) = .empty,
// encoded column values, owned by unpacker
// TODO: it's not ok, better not to make unpacker owning this data,
// makes it hard to manipulate for reseting and future processing
columnValuesCache: std.ArrayList(Column) = .empty,
cshIndex: ?ColumnsHeaderIndex = null,
cshIndexIDs: *[Block.maxColumns]u16,
cshIndexOffsets: *[Block.maxColumns]u32,
cshBlock: ?[]u8 = null,

pub fn init(
    io: Io,
    alloc: Allocator,
    table: *const Table,
    blockHeader: *const BlockHeader,
    decompressionPool: *DecompressionPool,
    timestampsEncoders: *TimestampsEncoderPool,
) !BlockQuery {
    const cshIndexIDs = try alloc.create([Block.maxColumns]u16);
    errdefer alloc.destroy(cshIndexIDs);
    const cshIndexOffsets = try alloc.create([Block.maxColumns]u32);
    errdefer alloc.destroy(cshIndexOffsets);

    return .{
        .io = io,
        .alloc = alloc,
        .table = table,
        .blockHeader = blockHeader,
        .unpacker = .init(decompressionPool),
        .timestampsEncoders = timestampsEncoders,

        .cshIndexIDs = cshIndexIDs,
        .cshIndexOffsets = cshIndexOffsets,
    };
}

pub fn deinit(self: *BlockQuery) void {
    var hashesIt = self.exactHashesCache.iterator();
    while (hashesIt.next()) |entry| {
        self.alloc.free(entry.key_ptr.*);
        self.alloc.free(entry.value_ptr.*);
    }
    self.exactHashesCache.deinit(self.alloc);

    if (self.timestampsCache) |timestamps| self.alloc.free(timestamps);
    for (self.invariantColumnCache.items) |c| self.alloc.free(c.values);
    self.invariantColumnCache.deinit(self.alloc);

    for (self.columnValuesCache.items) |c| self.alloc.free(c.values);
    self.columnValuesCache.deinit(self.alloc);

    for (self.columnHeaderCache.items) |*ch| ch.dict.deinit(self.alloc);
    self.columnHeaderCache.deinit(self.alloc);

    self.unpacker.deinit(self.alloc);
    self.decoder.deinit(self.alloc);
    self.alloc.destroy(self.cshIndexIDs);
    self.alloc.destroy(self.cshIndexOffsets);
    if (self.cshBlock) |b| self.alloc.free(b);
    self.* = undefined;
}

pub fn queryBlock(
    table: *const Table,
    io: Io,
    alloc: Allocator,
    timestampsEncoders: *TimestampsEncoderPool,
    decompressionPool: *DecompressionPool,
    sink: *Sink,
    blockHeader: BlockHeader,
    q: Query,
) !void {
    errdefer |err| {
        Logger.log(.err, "failed to query a block", .{
            .err = err,
            .table = table.path,
            .columnsHeaderOffset = blockHeader.columnsHeaderOffset,
            .columnsHeaderSize = blockHeader.columnsHeaderSize,
            .columnsHeaderIndexOffset = blockHeader.columnsHeaderIndexOffset,
            .columnsHeaderIndexSize = blockHeader.columnsHeaderIndexSize,
            .timestampsOffset = blockHeader.timestampsHeader.offset,
            .timestampsSize = blockHeader.timestampsHeader.size,
        });
    }

    // back scratch with the table allocator, not the request arena
    // otherwise retains all the intermediate buffers,
    // because deinit on arena is usually noop
    var scratchArena = std.heap.ArenaAllocator.init(table.alloc);
    defer scratchArena.deinit();

    const scratch = scratchArena.allocator();
    var bq = try init(io, scratch, table, &blockHeader, decompressionPool, timestampsEncoders);
    defer bq.deinit();
    var result = try bq.query(&q);
    defer result.deinit(scratch);
    try sink.write(alloc, &result);
}

pub fn firstLine(
    table: *const Table,
    io: Io,
    alloc: Allocator,
    timestampsEncoders: *TimestampsEncoderPool,
    decompressionPool: *DecompressionPool,
    blockHeader: BlockHeader,
) !?Line {
    if (blockHeader.len == 0) return null;

    var bq = try init(io, alloc, table, &blockHeader, decompressionPool, timestampsEncoders);
    defer bq.deinit();

    var result: QueryResult = .{
        .hits = try .initEmpty(alloc, blockHeader.len),
        .len = 1,
    };
    defer result.deinit(alloc);
    result.hits.set(0);

    try bq.writeResult(&result);
    var fields: std.ArrayList(Field) = .empty;
    defer fields.deinit(alloc);
    try result.rowFields(alloc, 0, &fields);
    return .{ .timestampNs = result.timestamps.items[0], .fields = try copyFields(alloc, fields.items) };
}

pub fn query(
    self: *BlockQuery,
    q: *const Query,
) Error!QueryResult {
    var bitset: std.bit_set.DynamicBitSetUnmanaged = try .initFull(self.alloc, self.blockHeader.len);
    errdefer bitset.deinit(self.alloc);

    try self.filterTimeRange(q.start, q.end, &bitset);
    if (bitsetIsEmpty(&bitset)) {
        return .{ .hits = bitset, .len = 0 };
    }

    if (q.fieldsExpr) |fieldsExpr| {
        try self.filterByExpr(fieldsExpr, &bitset);
    }

    var res: QueryResult = .{ .hits = bitset, .len = bitset.count() };
    try self.writeResult(&res);
    return res;
}

/// Populates hits buffers with decoded matching rows
pub fn writeResult(self: *BlockQuery, dst: *QueryResult) Error!void {
    assert(dst.hits.bit_length == self.blockHeader.len);
    assert(dst.len == dst.hits.count());
    if (bitsetIsEmpty(&dst.hits)) return;

    try dst.timestamps.ensureUnusedCapacity(self.alloc, dst.len);
    const index = try self.columnsHeaderIndex();
    try dst.columns.ensureUnusedCapacity(self.alloc, index.columnsIDs.items.len);
    try dst.invariants.ensureUnusedCapacity(self.alloc, index.invariantColumnsIDs.items.len);

    const timestamps = try self.getTimestamps();
    var it = dst.hits.iterator(.{
        .direction = .forward,
        .kind = .set,
    });
    while (it.next()) |idx| dst.timestamps.appendAssumeCapacity(timestamps[idx]);

    const keys = self.table.columnIDGen.keyIDs.keys();
    _ = keys[keys.len - 1];
    for (index.columnsIDs.items) |id| {
        assert(id < keys.len);
        const key = keys[id];
        const ch = (try self.getColumnHeader(key)) orelse return error.InvalidInput;
        const encoded = try self.getColumnValues(&ch);
        const selected = try self.alloc.alloc([]const u8, dst.len);
        errdefer self.alloc.free(selected);
        it = dst.hits.iterator(.{
            .direction = .forward,
            .kind = .set,
        });
        var row: usize = 0;
        while (it.next()) |idx| {
            selected[row] = encoded[idx];
            row += 1;
        }
        // Decode only the gathered descriptors: filtering must keep its encoded cache.
        try self.decoder.decode(self.io, self.alloc, selected, ch.type, ch.dict.values.items);
        dst.columns.appendAssumeCapacity(.{ .key = key, .values = selected });
    }
    for (index.invariantColumnsIDs.items) |id| {
        assert(id < keys.len);
        const key = keys[id];
        const value = try self.getInvariantColumnValue(key);
        const values = try self.alloc.alloc([]const u8, 1);
        values[0] = value;
        dst.invariants.appendAssumeCapacity(.{ .key = key, .values = values });
    }
}

fn getTimestamps(self: *BlockQuery) Error![]u64 {
    if (self.timestampsCache) |timestamps| return timestamps;

    const th = self.blockHeader.timestampsHeader;
    const buf = try self.alloc.alloc(u8, th.size);
    defer self.alloc.free(buf);
    const n = try self.table.readTimestamps(self.io, buf, th.offset);
    assert(n == buf.len);

    const timestamps = try self.alloc.alloc(u64, self.blockHeader.len);
    errdefer self.alloc.free(timestamps);
    try self.timestampsEncoders.decode(self.io, timestamps, buf);
    self.timestampsCache = timestamps;
    return timestamps;
}

fn filterTimeRange(self: *BlockQuery, start: u64, end: u64, bitset: *std.bit_set.DynamicBitSetUnmanaged) Error!void {
    if (bitsetIsEmpty(bitset)) return;

    const th = self.blockHeader.timestampsHeader;
    if (start > end or start > th.max or end < th.min) {
        bitset.unsetAll();
        return;
    }

    // fast path, the entire block matches the query
    if (start <= th.min and end >= th.max) return;

    // validalte every line timestamp value
    const timestamps = try self.getTimestamps();
    var it = bitset.iterator(.{});
    while (it.next()) |idx| {
        if (timestamps[idx] < start or timestamps[idx] > end) bitset.unset(idx);
    }
}

fn filterByExpr(self: *BlockQuery, fieldsExpr: *const FilterExpression, bitset: *std.bit_set.DynamicBitSetUnmanaged) Error!void {
    switch (fieldsExpr.*) {
        .orOp => |orExpr| try self.filterOr(orExpr, bitset),
        .andOp => |andExpr| try self.filterAnd(andExpr, bitset),
        .predicate => |predicate| try self.filterPredicate(predicate, bitset),
    }
}

fn filterPredicate(self: *BlockQuery, predicate: Query.FilterPredicate, bitset: *std.bit_set.DynamicBitSetUnmanaged) Error!void {
    switch (predicate.op) {
        .equal => try self.filterEqual(predicate.key, predicate.value, bitset),
        // applies the exact filter to a copy and excludes the matched rows
        .notEqual => {
            var matched = try bitset.clone(self.alloc);
            defer matched.deinit(self.alloc);
            try self.filterEqual(predicate.key, predicate.value, &matched);
            bitsetAndNot(bitset, &matched);
        },
        else => return error.UnsupportedMatchOperation,
    }
}

fn filterEqual(self: *BlockQuery, key: []const u8, value: []const u8, bitset: *std.bit_set.DynamicBitSetUnmanaged) Error!void {
    const v = try self.getInvariantColumnValue(key);
    if (v.len != 0) {
        if (!std.mem.eql(u8, value, v)) bitset.unsetAll();
        return;
    }

    const ch = (try self.getColumnHeader(key)) orelse {
        // missing column matches only empty value
        if (value.len != 0) bitset.unsetAll();
        return;
    };

    const hashes = try self.equalTokensHashes(value);

    // TODO: all the equation matching is build around decoding the column values,
    // it's very heavy compute wise,
    // what if we could encode a query once and compare it?
    // could work for equation/not, but wouldn't for regex/partial matching
    switch (ch.type) {
        .string => try self.matchStringEqual(&ch, bitset, value, hashes),
        .dict => try self.matchDictEqual(&ch, bitset, value),
        .uint8, .uint16, .uint32, .uint64 => try self.matchUintEqual(&ch, bitset, value, hashes),
        .int64 => try self.matchIntEqual(&ch, bitset, value, hashes),
        .float64 => try self.matchFloatEqual(&ch, bitset, value, hashes),
        .ipv4 => try self.matchIpv4Equal(&ch, bitset, value, hashes),
        .timestampIso8601 => try self.matchTimestampEqual(&ch, bitset, value, hashes),
        else => return error.UnsupportedValueType,
    }
}

fn matchStringEqual(
    self: *BlockQuery,
    ch: *const ColumnHeader,
    bitset: *std.bit_set.DynamicBitSetUnmanaged,
    value: []const u8,
    hashes: []u64,
) Error!void {
    if (!try self.matchBloomFilter(ch, hashes)) {
        bitset.unsetAll();
        return;
    }
    try self.setMatchedBits(ch, bitset, value);
}

fn matchUintEqual(
    self: *BlockQuery,
    ch: *const ColumnHeader,
    bitset: *std.bit_set.DynamicBitSetUnmanaged,
    value: []const u8,
    hashes: []u64,
) Error!void {
    const num = ValuesEncoder.parseUint64(value) orelse {
        bitset.unsetAll();
        return;
    };
    if (num < ch.min or num > ch.max) {
        bitset.unsetAll();
        return;
    }

    var binBuf: [8]u8 = undefined;
    const n = ValuesEncoder.encodeUint(ch.type, num, &binBuf);
    const binValue = binBuf[0..n];

    if (!try self.matchBloomFilter(ch, hashes)) {
        bitset.unsetAll();
        return;
    }
    try self.setMatchedBits(ch, bitset, binValue);
}

fn matchIntEqual(
    self: *BlockQuery,
    ch: *const ColumnHeader,
    bitset: *std.bit_set.DynamicBitSetUnmanaged,
    value: []const u8,
    hashes: []u64,
) Error!void {
    const num = ValuesEncoder.parseInt64(value) orelse {
        bitset.unsetAll();
        return;
    };
    const min: i64 = @bitCast(ch.min);
    const max: i64 = @bitCast(ch.max);
    if (num < min or num > max) {
        bitset.unsetAll();
        return;
    }

    if (!try self.matchBloomFilter(ch, hashes)) {
        bitset.unsetAll();
        return;
    }
    try self.setMatchedBits(ch, bitset, &encoding.Encoder.toBytes(i64, num));
}

fn matchFloatEqual(
    self: *BlockQuery,
    ch: *const ColumnHeader,
    bitset: *std.bit_set.DynamicBitSetUnmanaged,
    value: []const u8,
    hashes: []u64,
) Error!void {
    const num = ValuesEncoder.parseFloat64(value) orelse {
        bitset.unsetAll();
        return;
    };
    const min: f64 = @bitCast(ch.min);
    const max: f64 = @bitCast(ch.max);
    if (num < min or num > max) {
        bitset.unsetAll();
        return;
    }

    if (!try self.matchBloomFilter(ch, hashes)) {
        bitset.unsetAll();
        return;
    }
    try self.setMatchedBits(ch, bitset, &encoding.Encoder.toBytes(u64, @bitCast(num)));
}

fn matchIpv4Equal(
    self: *BlockQuery,
    ch: *const ColumnHeader,
    bitset: *std.bit_set.DynamicBitSetUnmanaged,
    value: []const u8,
    hashes: []u64,
) Error!void {
    const ip = ValuesEncoder.parseIPv4(value) catch {
        bitset.unsetAll();
        return;
    };
    if (ip < ch.min or ip > ch.max) {
        bitset.unsetAll();
        return;
    }

    if (!try self.matchBloomFilter(ch, hashes)) {
        bitset.unsetAll();
        return;
    }
    try self.setMatchedBits(ch, bitset, &encoding.Encoder.toBytes(u32, ip));
}

fn matchTimestampEqual(
    self: *BlockQuery,
    ch: *const ColumnHeader,
    bitset: *std.bit_set.DynamicBitSetUnmanaged,
    value: []const u8,
    hashes: []u64,
) Error!void {
    const ts = parseTimestampISO8601(value) orelse {
        bitset.unsetAll();
        return;
    };
    const min: i64 = @bitCast(ch.min);
    const max: i64 = @bitCast(ch.max);
    if (ts < min or ts > max) {
        bitset.unsetAll();
        return;
    }

    if (!try self.matchBloomFilter(ch, hashes)) {
        bitset.unsetAll();
        return;
    }
    try self.setMatchedBits(ch, bitset, &encoding.Encoder.toBytes(i64, ts));
}

fn matchDictEqual(
    self: *BlockQuery,
    ch: *const ColumnHeader,
    bitset: *std.bit_set.DynamicBitSetUnmanaged,
    value: []const u8,
) Error!void {
    if (bitsetIsEmpty(bitset)) return;

    var matchBuf: [ColumnDict.maxDictColumnValuesLen]u8 = undefined;
    const dictVals = ch.dict.values.items;
    assert(dictVals.len <= matchBuf.len);

    var anyMatch = false;
    for (dictVals, 0..) |dv, i| {
        matchBuf[i] = if (std.mem.eql(u8, dv, value)) 1 else 0;
        if (matchBuf[i] == 1) anyMatch = true;
    }
    if (!anyMatch) {
        bitset.unsetAll();
        return;
    }

    const values = try self.getColumnValues(ch);
    // TODO: a few repeatable patterns in match strings and dict
    // give a hint to add a bitset iterator ir something
    for (0..bitset.bit_length) |idx| {
        if (!bitset.isSet(idx)) continue;
        const encoded = values[idx];
        assert(encoded.len == ColumnDict.encodedValueSize);
        const dictIdx = encoded[0];
        if (matchBuf[dictIdx] != 1) bitset.unset(idx);
    }
}

fn setMatchedBits(
    self: *BlockQuery,
    ch: *const ColumnHeader,
    bitset: *std.bit_set.DynamicBitSetUnmanaged,
    value: []const u8,
) Error!void {
    if (bitsetIsEmpty(bitset)) return;

    const values = try self.getColumnValues(ch);
    for (0..bitset.bit_length) |idx| {
        if (!bitset.isSet(idx)) continue;
        if (!std.mem.eql(u8, values[idx], value)) bitset.unset(idx);
    }
}

pub fn equalTokensHashes(self: *BlockQuery, value: []const u8) Error![]u64 {
    if (self.exactHashesCache.get(value)) |hashes| return hashes;

    var tokensBuf: [32][]const u8 = undefined;
    var tokensArray = std.ArrayList([]const u8).initBuffer(&tokensBuf);
    try self.getTokens(&tokensArray, value);
    const hashes = try tokensToHashes(self.alloc, tokensArray.items);
    errdefer self.alloc.free(hashes);

    const ownedValue = try self.alloc.dupe(u8, value);
    errdefer self.alloc.free(ownedValue);
    try self.exactHashesCache.put(self.alloc, ownedValue, hashes);
    return hashes;
}

pub fn tokensToHashes(alloc: Allocator, tokens: []const []const u8) Error![]u64 {
    var hashes: std.ArrayList(u64) = try .initCapacity(alloc, tokens.len * bloom.hashRounds);
    errdefer hashes.deinit(alloc);
    for (tokens) |token| {
        const h = try tokenHashes(alloc, token);
        defer alloc.free(h);
        hashes.appendSliceAssumeCapacity(h);
    }
    return hashes.toOwnedSlice(alloc);
}

fn getColumnValues(self: *BlockQuery, ch: *const ColumnHeader) Error![][]const u8 {
    for (self.columnValuesCache.items) |c| {
        if (std.mem.eql(u8, c.key, ch.key)) return c.values;
    }

    assert(ch.size <= maxValuesBlockSize);
    const buf = try self.alloc.alloc(u8, ch.size);
    defer self.alloc.free(buf);

    const n = try self.table.readBloomValues(self.io, buf, ch.key, ch.offset);
    assert(n == buf.len);

    const values = try self.unpacker.unpackValues(self.io, self.alloc, buf, self.blockHeader.len);
    errdefer self.alloc.free(values);
    try self.columnValuesCache.append(self.alloc, .{ .key = ch.key, .values = values });
    return values;
}

fn filterOr(self: *BlockQuery, expr: [2]*const FilterExpression, bitset: *std.bit_set.DynamicBitSetUnmanaged) Error!void {
    var orsBuffer: [32]*const FilterExpression = undefined;
    var orsArray = std.ArrayList(*const FilterExpression).initBuffer(&orsBuffer);

    if (!clause.unwrapOrs(&orsArray, expr)) {
        return error.PartialExpressionUnwrap;
    }

    if (!try self.matchBloomFilterOr(orsArray)) {
        bitset.unsetAll();
        return;
    }

    var res = try bitset.clone(self.alloc);
    defer res.deinit(self.alloc);

    for (orsArray.items) |filter| {
        var bitsetTmp = try res.clone(self.alloc);
        defer bitsetTmp.deinit(self.alloc);

        try self.filterByExpr(filter, &bitsetTmp);
        bitsetAndNot(&res, &bitsetTmp);
        if (bitsetIsEmpty(&res)) {
            return;
        }
    }

    bitsetAndNot(bitset, &res);
}

fn matchBloomFilterOr(
    self: *BlockQuery,
    ors: std.ArrayList(*const FilterExpression),
) Error!bool {
    const keysTokens = try self.fieldsOrTokens(ors);
    defer self.freeKeysTokens(keysTokens);
    if (keysTokens.len == 0) return true;

    for (keysTokens) |keyTokens| {
        const v = try self.getInvariantColumnValue(keyTokens.key);
        if (v.len != 0) {
            if (matchPredicateByAll(v, keyTokens.tokens)) {
                return true;
            }

            continue;
        }

        const columnHeader = (try self.getColumnHeader(keyTokens.key)) orelse continue;
        switch (columnHeader.type) {
            .dict => {
                if (try matchDict(self.alloc, columnHeader.dict.values.items, keyTokens.tokens)) return true;
            },
            else => {
                if (try self.matchBloomFilter(&columnHeader, keyTokens.hashes)) return true;
            },
        }
    }

    return false;
}

fn filterAnd(self: *BlockQuery, expr: [2]*const FilterExpression, bitset: *std.bit_set.DynamicBitSetUnmanaged) Error!void {
    var andsBuffer: [32]*const FilterExpression = undefined;
    var andsArray = std.ArrayList(*const FilterExpression).initBuffer(&andsBuffer);

    if (!clause.unwrapAnds(&andsArray, expr)) {
        return error.PartialExpressionUnwrap;
    }

    if (!try self.matchBloomFilterAnd(andsArray)) {
        bitset.unsetAll();
        return;
    }

    for (andsArray.items) |filter| {
        try self.filterByExpr(filter, bitset);

        if (bitsetIsEmpty(bitset)) return;
    }
}

fn matchBloomFilterAnd(
    self: *BlockQuery,
    ands: std.ArrayList(*const FilterExpression),
) Error!bool {
    const keysTokens = try self.fieldsAndTokens(ands);
    defer self.freeKeysTokens(keysTokens);

    if (keysTokens.len == 0) return true;

    for (keysTokens) |keyTokens| {
        const v = try self.getInvariantColumnValue(keyTokens.key);
        if (v.len != 0) {
            if (matchPredicateByAll(v, keyTokens.tokens)) continue;
            return false;
        }

        const columnHeader = (try self.getColumnHeader(keyTokens.key)) orelse return false;
        switch (columnHeader.type) {
            .dict => {
                if (try matchDict(self.alloc, columnHeader.dict.values.items, keyTokens.tokens)) continue;
                return false;
            },
            else => {
                if (!try self.matchBloomFilter(&columnHeader, keyTokens.hashes)) return false;
            },
        }
    }

    return true;
}

fn getInvariantColumnValue(self: *BlockQuery, requestedKey: []const u8) Error![]const u8 {
    const key = self.columnKey(requestedKey);
    const id = self.table.columnIDGen.keyIDs.get(key) orelse return "";
    for (self.invariantColumnCache.items) |c| {
        if (std.mem.eql(u8, c.key, key)) return c.values[0];
    }

    const headerIndex = try self.columnsHeaderIndex();
    for (headerIndex.invariantColumnsIDs.items, 0..) |colID, i| {
        if (colID != id) continue;

        const block = try self.columnsHeaderBlock();
        const offset = headerIndex.invariantColumnOffset(i);
        assert(offset <= block.len);

        var dec = Decoder.init(block[offset..]);
        var col = try Column.decodeAsInvariant(self.alloc, &dec, false);
        errdefer self.alloc.free(col.values);
        col.key = key;
        try self.invariantColumnCache.append(self.alloc, col);
        return col.values[0];
    }

    return "";
}

/// message fields are stored under an empty key but exposed as _msg by the API
fn columnKey(self: *const BlockQuery, key: []const u8) []const u8 {
    if (std.mem.eql(u8, key, msgKey) and !self.table.columnIDGen.keyIDs.contains(key)) return "";
    return key;
}

fn getColumnHeader(self: *BlockQuery, requestedKey: []const u8) Error!?ColumnHeader {
    const key = self.columnKey(requestedKey);
    const id = self.table.columnIDGen.keyIDs.get(key) orelse return null;

    for (self.columnHeaderCache.items) |ch| {
        if (std.mem.eql(u8, ch.key, key)) return ch;
    }

    const headerIndex = try self.columnsHeaderIndex();
    for (headerIndex.columnsIDs.items, 0..) |colID, i| {
        if (colID != id) continue;

        const block = try self.columnsHeaderBlock();
        const offset = headerIndex.columnOffset(i);
        assert(offset <= block.len);

        var dec = Decoder.init(block[offset..]);
        var ch = try ColumnHeader.decode(&dec, key, self.alloc);
        errdefer ch.dict.deinit(self.alloc);
        try self.columnHeaderCache.append(self.alloc, ch);
        return ch;
    }

    return null;
}

fn matchDict(tmpAlloc: Allocator, values: []const []const u8, tokens: []const []const u8) !bool {
    const valuesJoined = try std.mem.join(tmpAlloc, ",", values);
    defer tmpAlloc.free(valuesJoined);
    return matchPredicateByAll(valuesJoined, tokens);
}

fn matchBloomFilter(self: *const BlockQuery, header: *const ColumnHeader, hashes: []const u64) Error!bool {
    assert(header.bloomFilterSize <= maxBloomTokensBlockSize);
    if (hashes.len == 0) return true;

    const buf = try self.alloc.alloc(u8, header.bloomFilterSize);
    defer self.alloc.free(buf);

    const n = try self.table.readBloomTokens(self.io, buf, header.key, header.bloomFilterOffset);
    assert(n == buf.len);

    return BloomFilter.containsAll(buf, hashes);
}

fn columnsHeaderIndex(self: *BlockQuery) Error!*const ColumnsHeaderIndex {
    if (self.cshIndex) |*idx| return idx;

    const bh = self.blockHeader;
    assert(bh.columnsHeaderIndexSize <= maxColumnsHeaderIndexSize);

    // the buffer is only needed for decoding, ids and offsets are copied out
    const buf = try self.alloc.alloc(u8, bh.columnsHeaderIndexSize);
    defer self.alloc.free(buf);
    const n = try self.table.readColumnsHeaderIndex(self.io, buf, bh.columnsHeaderIndexOffset);
    assert(n == buf.len);

    self.cshIndex = ColumnsHeaderIndex.initBufferUnknown(self.cshIndexIDs, self.cshIndexOffsets);
    self.cshIndex.?.decode(buf);
    return &self.cshIndex.?;
}

fn columnsHeaderBlock(self: *BlockQuery) Error![]const u8 {
    if (self.cshBlock) |b| return b;

    const bh = self.blockHeader;
    assert(bh.columnsHeaderSize <= maxColumnsHeaderSize);

    const buf = try self.alloc.alloc(u8, bh.columnsHeaderSize);
    errdefer self.alloc.free(buf);
    const n = try self.table.readColumnsHeader(self.io, buf, bh.columnsHeaderOffset);
    assert(n == buf.len);

    self.cshBlock = buf;
    return buf;
}

pub const KeyTokens = struct {
    key: []const u8,
    tokens: []const []const u8,
    hashes: []u64,
};

pub fn freeKeysTokens(self: *const BlockQuery, keysTokens: []KeyTokens) void {
    for (keysTokens) |kt| {
        self.alloc.free(kt.tokens);
        self.alloc.free(kt.hashes);
    }
    self.alloc.free(keysTokens);
}

// merged tokens per field key, tokens point to the query predicates values
const TokensMap = std.StringHashMap(std.ArrayList([]const u8));

fn deinitTokensMap(alloc: Allocator, m: *TokensMap) void {
    var it = m.valueIterator();
    while (it.next()) |v| v.deinit(alloc);
    m.deinit();
}

pub fn fieldsOrTokens(self: *const BlockQuery, ors: std.ArrayList(*const FilterExpression)) Error![]KeyTokens {
    var m = TokensMap.init(self.alloc);
    defer deinitTokensMap(self.alloc, &m);
    var fieldKeys = std.ArrayList([]const u8).empty;
    defer fieldKeys.deinit(self.alloc);

    for (ors.items, 0..) |ex, i| {
        var andsBuffer: [32]*const FilterExpression = undefined;
        var andsArray = std.ArrayList(*const FilterExpression).initBuffer(&andsBuffer);
        switch (ex.*) {
            .andOp => |e| if (!clause.unwrapAnds(&andsArray, e)) return error.PartialExpressionUnwrap,
            // or is not allowed, we must have unfolded it above in order to reuse filters later
            .orOp => return error.UnexpectedExpression,
            .predicate => andsArray.appendAssumeCapacity(ex),
        }

        const branch = try self.fieldsAndTokens(andsArray);
        defer self.freeKeysTokens(branch);

        if (i == 0) {
            for (branch) |kt| {
                try mergeTokens(self.alloc, &m, &fieldKeys, kt.key, kt.tokens);
            }
            continue;
        }

        // intersect in place, empty tokens are dropped in collectMergedKeyTokens
        for (fieldKeys.items) |key| {
            const tokens = m.getPtr(key).?;
            const other = for (branch) |kt| {
                if (std.mem.eql(u8, kt.key, key)) break kt.tokens;
            } else &.{};

            var n: usize = 0;
            for (tokens.items) |t| {
                for (other) |o| {
                    if (std.mem.eql(u8, o, t)) break;
                } else continue;
                tokens.items[n] = t;
                n += 1;
            }
            tokens.shrinkRetainingCapacity(n);
        }
    }

    return self.collectMergedKeyTokens(&m, &fieldKeys);
}

fn getTokens(self: *const BlockQuery, dst: *std.ArrayList([]const u8), predicate: []const u8) !void {
    const ok = try Tokenizer.tokenize(self.alloc, dst, predicate);
    if (!ok) {
        return error.TokensBufTooSmall;
    }
}

fn fieldsAndTokens(
    self: *const BlockQuery,
    ands: std.ArrayList(*const FilterExpression),
) Error![]KeyTokens {
    var m = TokensMap.init(self.alloc);
    defer deinitTokensMap(self.alloc, &m);
    var fieldKeys = std.ArrayList([]const u8).empty;
    defer fieldKeys.deinit(self.alloc);

    var tokensBuf: [32][]const u8 = undefined;
    var tokensArray = std.ArrayList([]const u8).initBuffer(&tokensBuf);

    for (ands.items) |ex| {
        switch (ex.*) {
            // and is not allowed, we must have unfolded it above in order to reuse filters later
            .andOp => return error.UnexpectedExpression,
            .orOp => |e| {
                var orsBuffer: [32]*const FilterExpression = undefined;
                var orsArray = std.ArrayList(*const FilterExpression).initBuffer(&orsBuffer);
                if (!clause.unwrapOrs(&orsArray, e)) return error.PartialExpressionUnwrap;

                const kTokens = try self.fieldsOrTokens(orsArray);
                defer self.freeKeysTokens(kTokens);
                for (kTokens) |kt| {
                    try mergeTokens(self.alloc, &m, &fieldKeys, kt.key, kt.tokens);
                }
            },
            .predicate => |p| {
                if (p.op != .equal) {
                    continue;
                }
                tokensArray.clearRetainingCapacity();
                try self.getTokens(&tokensArray, p.value);
                try mergeTokens(self.alloc, &m, &fieldKeys, p.key, tokensArray.items);
            },
        }
    }

    return self.collectMergedKeyTokens(&m, &fieldKeys);
}

fn collectMergedKeyTokens(
    self: *const BlockQuery,
    m: *const TokensMap,
    fieldKeys: *const std.ArrayList([]const u8),
) Error![]KeyTokens {
    var keyTokens: std.ArrayList(KeyTokens) = try .initCapacity(self.alloc, fieldKeys.items.len);
    errdefer {
        for (keyTokens.items) |kt| {
            self.alloc.free(kt.tokens);
            self.alloc.free(kt.hashes);
        }
        keyTokens.deinit(self.alloc);
    }
    var processedSet: std.StringHashMap(void) = .init(self.alloc);
    defer processedSet.deinit();

    for (fieldKeys.items) |fieldKey| {
        defer processedSet.clearRetainingCapacity();

        const mergedTokens = m.get(fieldKey) orelse continue;
        if (mergedTokens.items.len == 0) continue;

        var tokens: std.ArrayList([]const u8) = try .initCapacity(self.alloc, mergedTokens.items.len);
        errdefer tokens.deinit(self.alloc);

        for (mergedTokens.items) |token| {
            const gop = try processedSet.getOrPut(token);
            if (gop.found_existing) continue;
            tokens.appendAssumeCapacity(token);
        }

        const tokensSlice = try tokens.toOwnedSlice(self.alloc);
        errdefer self.alloc.free(tokensSlice);
        const hashesSlice = try tokensToHashes(self.alloc, tokensSlice);
        keyTokens.appendAssumeCapacity(.{
            .key = fieldKey,
            .tokens = tokensSlice,
            .hashes = hashesSlice,
        });
    }

    return keyTokens.toOwnedSlice(self.alloc);
}

fn mergeTokens(
    alloc: Allocator,
    m: *TokensMap,
    keys: *std.ArrayList([]const u8),
    key: []const u8,
    tokens: []const []const u8,
) Allocator.Error!void {
    if (tokens.len == 0) {
        return;
    }

    const g = try m.getOrPut(key);
    if (!g.found_existing) {
        g.value_ptr.* = .empty;
        try keys.append(alloc, key);
    }
    // tokens may belong to a stack buffer, so we copy
    try g.value_ptr.appendSlice(alloc, tokens);
}

pub fn bitsetIsEmpty(bitset: *const std.bit_set.DynamicBitSetUnmanaged) bool {
    const tail: usize = if (bitset.bit_length % @bitSizeOf(std.bit_set.DynamicBitSetUnmanaged.MaskInt) > 0) 1 else 0;
    const wordsCount: usize = bitset.bit_length / @bitSizeOf(std.bit_set.DynamicBitSetUnmanaged.MaskInt) + tail;
    // TODO: make it unrolled via &= if we assume it's more often empty
    for (0..wordsCount) |i| {
        if (bitset.masks[i] > 0) return false;
    }

    return true;
}

/// clears in bitset every bit that is set in input, both must have the same len
pub fn bitsetAndNot(bm: *std.bit_set.DynamicBitSetUnmanaged, x: *const std.bit_set.DynamicBitSetUnmanaged) void {
    assert(bm.bit_length == x.bit_length);
    if (bitsetIsEmpty(x)) return;

    const wordBits = @bitSizeOf(std.bit_set.DynamicBitSetUnmanaged.MaskInt);
    const wordsCount = (bm.bit_length + wordBits - 1) / wordBits;
    // padding bits of the last word stay zero: 0 & ~b == 0
    for (bm.masks[0..wordsCount], x.masks[0..wordsCount]) |*a, b| a.* &= ~b;
}
