const std = @import("std");
const checkAllAllocationFailures = @import("stds/testing.zig").checkAllAllocationFailures;
const Allocator = std.mem.Allocator;
const Io = std.Io;
const Dir = Io.Dir;

const zeit = @import("zeit");

const Layout = @import("Layout.zig");

const Line = @import("store/lines.zig").Line;
const Field = @import("store/lines.zig").Field;
const freeFields = @import("store/lines.zig").freeFields;
const deinitLinesFull = @import("store/lines.zig").deinitLinesFull;
const copyFields = @import("store/lines.zig").copyFields;
const encodeTags = @import("store/lines.zig").encodeTags;
const makeStreamID = @import("store/lines.zig").makeStreamID;
const Sink = @import("store/query/Sink.zig");

const Partition = @import("Partition.zig");
const TimerLoop = @import("stds/xev/TimerLoop.zig");
const filenames = @import("filenames.zig");
const Conf = @import("Conf.zig");
const Runtime = @import("Runtime.zig");

pub const Store = @import("Store.zig");

const testing = std.testing;

test "example reads an indexed line and isolates tenants" {
    try withIngestionStore(testing.allocator, struct {
        fn check(alloc: Allocator, store: *Store, day: u64) !void {
            const io = testing.io;
            var arena: std.heap.ArenaAllocator = .init(alloc);
            defer arena.deinit();
            const request = arena.allocator();

            try testing.expectEqual(null, try store.example(io, request, alloc, 1));

            var fields = [_]Field{.{ .key = "level", .value = "error" }};
            var tags = [_]Field{.{ .key = "service", .value = "api" }};
            const encoded = try encodeTags(alloc, &tags);
            defer alloc.free(encoded);
            const timestamp = day * std.time.ns_per_day + 1;
            var lines = [_]Line{
                .{ .timestampNs = timestamp, .fields = .view(&fields) },
                .{ .timestampNs = timestamp + 1, .fields = .view(&fields) },
            };
            try store.addLines(io, alloc, &lines, &tags, encoded, makeStreamID(1, encoded));

            // insert older data to validate it takes the latest partition
            var oldLines = [_]Line{
                .{ .timestampNs = timestamp - std.time.ns_per_day - 1, .fields = .view(&fields) },
            };
            try store.addLines(io, alloc, &oldLines, &tags, encoded, makeStreamID(1, encoded));

            try store.flush(io, alloc);
            const sample = (try store.example(io, request, alloc, 1)).?;
            try testing.expectEqual(lines[0].timestampNs, sample.line.timestampNs);
            try testing.expectEqualDeep(lines[0].fields.items, sample.line.fields.items);
            try testing.expectEqualDeep(sample.tag, tags[0]);

            try testing.expectEqual(null, try store.example(io, request, alloc, 2));
        }
    }.check, false);
}

test "opening a partition starts its tasks and release detaches them" {
    const alloc = testing.allocator;
    const io = testing.io;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(path);
    const conf = Conf.getConf();
    const runtime = try Runtime.init(io, alloc, path, conf.app.maxCachePortion);
    defer runtime.deinit(alloc);
    runtime.cpus = 1;
    var pathBuf: [std.fs.max_path_bytes]u8 = undefined;
    const layout = try Layout.make(io, path, &pathBuf);
    defer layout.partitionsDir.close(io);
    var store = try Store.init(io, alloc, &conf, runtime, layout);
    defer store.deinit(io, alloc);
    const countTasks = struct {
        fn count(loop: *TimerLoop) [2]usize {
            TimerLoop.spinLock(&loop.pendingMx);
            defer loop.pendingMx.unlock();
            return .{ loop.entries.items.len + loop.pendingEntries.items.len, loop.wakeHandlers.items.len };
        }
    }.count;
    var key: [8]u8 = undefined;
    _ = try Store.partitionKeyBuf(io, &key, 0);
    const partitionPath = try std.fs.path.join(alloc, &.{ layout.partitionsPath, &key });
    defer alloc.free(partitionPath);
    const indexPath = try std.fs.path.join(alloc, &.{ partitionPath, filenames.indexTables });
    defer alloc.free(indexPath);
    const dataPath = try std.fs.path.join(alloc, &.{ partitionPath, filenames.dataTables });
    defer alloc.free(dataPath);
    try Partition.createDir(io, partitionPath, indexPath, dataPath);
    const before = countTasks(store.timerLoop);
    {
        const partition = try Partition.open(io, alloc, partitionPath, indexPath, dataPath, 0, store.streamCache, runtime, store.timestampsEncoders, store.compressionPool, store.decompressionPool, store.threadPool, store.timerLoop);
        defer partition.release(io);
        const running = countTasks(store.timerLoop);
        try testing.expectEqualDeep(.{ before[0] + 2, before[1] + 2 }, running);
    }
    try testing.expectEqualDeep(before, countTasks(store.timerLoop));
}

test "partition retention removes expired directories on startup" {
    const f = struct {
        fn check(retention: u16) !void {
            const alloc = testing.allocator;
            const io = testing.io;
            var tmp = testing.tmpDir(.{});
            defer tmp.cleanup();
            const path = try tmp.dir.realPathFileAlloc(io, ".", alloc);
            defer alloc.free(path);
            var conf = Conf.getConf();
            conf.app.storeRetentionDays = retention;
            const runtime = try Runtime.init(io, alloc, path, conf.app.maxCachePortion);
            defer runtime.deinit(alloc);
            runtime.cpus = 1;
            var pathBuf: [std.fs.max_path_bytes]u8 = undefined;
            const layout = try Layout.make(io, path, &pathBuf);
            defer layout.partitionsDir.close(io);
            const now: u64 = @intCast(Io.Timestamp.now(io, .real).nanoseconds);
            const minDay: u32 = @intCast((now - conf.app.storeRetentionNs()) / std.time.ns_per_day);
            var expiredKey: [8]u8 = undefined;
            _ = try Store.partitionKeyBuf(io, &expiredKey, minDay - 1);
            // An expired directory must not need valid recorder files.
            try layout.partitionsDir.createDir(io, &expiredKey, .default_dir);
            {
                var store = try Store.init(io, alloc, &conf, runtime, layout);
                defer store.deinit(io, alloc);
                try store.ensurePartition(io, alloc, minDay);
                try store.ensurePartition(io, alloc, minDay + 1);
            }
            var store = try Store.init(io, alloc, &conf, runtime, layout);
            defer store.deinit(io, alloc);
            try testing.expectEqual(2, store.partitions.items.len);
            try testing.expectEqualDeep([_]u32{ minDay, minDay + 1 }, [_]u32{
                store.partitions.items[0].day, store.partitions.items[1].day,
            });
            try testing.expectError(error.FileNotFound, layout.partitionsDir.access(io, &expiredKey, .{}));
        }
    }.check;
    try f(0);
    try f(2);
}

test "partition retention eviction waits for readers and clears the LRU" {
    try withIngestionStore(testing.allocator, struct {
        fn check(alloc: Allocator, store: *Store, _: u64) !void {
            const io = testing.io;
            const now: u64 = @intCast(Io.Timestamp.now(io, .real).nanoseconds);
            const minDay: u32 = @intCast((now - store.conf.app.storeRetentionNs()) / std.time.ns_per_day);
            const originalConf = store.conf;
            var conf = originalConf.*;
            store.conf = &conf;
            defer store.conf = originalConf;
            conf.app.storeRetentionDays += 2;
            try store.ensurePartition(io, alloc, minDay);
            try store.ensurePartition(io, alloc, minDay - 2);
            try store.ensurePartition(io, alloc, minDay - 1);
            conf.app.storeRetentionDays = originalConf.app.storeRetentionDays;
            const expired = store.lruPartition.?;
            expired.retain();
            var reader: ?*Partition = expired;
            defer if (reader) |partition| partition.release(io);
            store.evictPartitions(io);
            try testing.expectEqual(1, store.partitions.items.len);
            try testing.expectEqual(minDay, store.partitions.items[0].day);
            try testing.expectEqual(null, store.lruPartition);
            try testing.expectEqual(2, expired.refCounter.load(.acquire));
            try Dir.accessAbsolute(io, expired.path, .{});
            const expiredPath = try alloc.dupe(u8, expired.path);
            defer alloc.free(expiredPath);
            reader = null;
            expired.release(io);
            store.collectRetiredPartitions(io);
            try testing.expectError(error.FileNotFound, Dir.accessAbsolute(io, expiredPath, .{}));
        }
    }.check, false);
}

test "partition retention does not reopen an evicted day during ingestion" {
    const f = struct {
        var evictStore: ?*Store = null;

        fn now(_: ?*anyopaque, clock: Io.Clock) Io.Timestamp {
            const timestamp = Io.Timestamp.now(testing.io, clock);
            if (clock == .real) {
                if (evictStore) |store| {
                    evictStore = null;
                    // The request keeps the old cutoff after eviction advances it by one day.
                    store.evictPartitions(testing.io);
                    return .fromNanoseconds(timestamp.nanoseconds - std.time.ns_per_day);
                }
            }
            return timestamp;
        }

        fn check(alloc: Allocator, store: *Store, _: u64) !void {
            try run(alloc, store, false);
            try run(alloc, store, true);
        }

        fn run(alloc: Allocator, store: *Store, mixedDays: bool) !void {
            const io = testing.io;
            const originalConf = store.conf;
            var conf = originalConf.*;
            store.conf = &conf;
            defer store.conf = originalConf;
            const timestamp: u64 = @intCast(Io.Timestamp.now(io, .real).nanoseconds);
            const minDay: u32 = @intCast((timestamp - conf.app.storeRetentionNs()) / std.time.ns_per_day);
            try store.ensurePartition(io, alloc, minDay);
            const retained = store.lruPartition.?;
            conf.app.storeRetentionDays += 1;
            try store.ensurePartition(io, alloc, minDay - 1);
            conf.app.storeRetentionDays = originalConf.app.storeRetentionDays;
            const expired = store.lruPartition.?;
            expired.retain();
            var reader: ?*Partition = expired;
            defer if (reader) |partition| partition.release(io);
            const expiredPath = try alloc.dupe(u8, expired.path);
            defer alloc.free(expiredPath);

            var vtable = io.vtable.*;
            vtable.now = now;
            const racingIo: Io = .{ .userdata = io.userdata, .vtable = &vtable };
            evictStore = store;
            defer evictStore = null;
            var fields = [_]Field{.{ .key = "message", .value = "retention race" }};
            var lines = [_]Line{
                .{ .timestampNs = @as(u64, minDay - 1) * std.time.ns_per_day, .fields = .view(&fields) },
                .{ .timestampNs = @as(u64, minDay) * std.time.ns_per_day, .fields = .view(&fields) },
            };
            var tags = [_]Field{.{ .key = "service", .value = "retention" }};
            const encoded = try encodeTags(alloc, &tags);
            defer alloc.free(encoded);
            try store.addLines(racingIo, alloc, lines[0..if (mixedDays) 2 else 1], &tags, encoded, makeStreamID(1, encoded));
            try testing.expectEqual(1, store.partitions.items.len);
            try testing.expectEqual(retained, store.partitions.items[0]);
            try testing.expectEqual(2, expired.refCounter.load(.acquire));
            try Dir.accessAbsolute(io, expiredPath, .{});
            try testing.expectError(error.ExpiredPartition, store.ensurePartition(io, alloc, minDay - 1));
            reader = null;
            expired.release(io);
            store.collectRetiredPartitions(io);
            try testing.expectError(error.FileNotFound, Dir.accessAbsolute(io, expiredPath, .{}));
            try testing.expectError(error.ExpiredPartition, store.ensurePartition(io, alloc, minDay - 1));
            // Put the expired day in the grouped path after its directory has been deleted.
            if (mixedDays) std.mem.swap(Line, &lines[0], &lines[1]);
            evictStore = store;
            try store.addLines(racingIo, alloc, lines[0..if (mixedDays) 2 else 1], &tags, encoded, makeStreamID(1, encoded));
            try testing.expectEqual(1, store.partitions.items.len);
            try testing.expectError(error.FileNotFound, Dir.accessAbsolute(io, expiredPath, .{}));
            try store.flush(io, alloc);
            var arena: std.heap.ArenaAllocator = .init(alloc);
            defer arena.deinit();
            const sample = try store.example(io, arena.allocator(), alloc, 1);
            if (mixedDays) {
                try testing.expectEqualDeep(.{ @as(u64, minDay) * std.time.ns_per_day, fields[0..], tags[0] }, .{
                    sample.?.line.timestampNs, sample.?.line.fields.items, sample.?.tag,
                });
            } else {
                try testing.expectEqual(null, sample);
            }
        }
    };
    try withIngestionStore(testing.allocator, f.check, false);
}

test "partition retention timer schedules eviction and removes expired partitions" {
    const alloc = testing.allocator;
    const io = testing.io;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(path);
    var conf = Conf.getConf();
    const runtime = try Runtime.init(io, alloc, path, conf.app.maxCachePortion);
    defer runtime.deinit(alloc);
    runtime.cpus = 1;
    var pathBuf: [std.fs.max_path_bytes]u8 = undefined;
    const layout = try Layout.make(io, path, &pathBuf);
    defer layout.partitionsDir.close(io);
    var store = try Store.init(io, alloc, &conf, runtime, layout);
    defer store.deinit(io, alloc);
    const now: u64 = @intCast(Io.Timestamp.now(io, .real).nanoseconds);
    const expiredDay: u32 = @intCast((now - conf.app.storeRetentionNs()) / std.time.ns_per_day);
    try store.ensurePartition(io, alloc, expiredDay);
    const expiredPath = try alloc.dupe(u8, store.lruPartition.?.path);
    defer alloc.free(expiredPath);
    conf.app.storeRetentionDays -= 1;
    try store.start(io, alloc);
    {
        TimerLoop.spinLock(&store.timerLoop.pendingMx);
        defer store.timerLoop.pendingMx.unlock();
        var retentionTimers: usize = 0;
        const ctx: *anyopaque = &store.tickCtx;
        for (store.timerLoop.entries.items) |entry| {
            if (entry.ctx == ctx and entry.intervalMs == std.time.ms_per_min) retentionTimers += 1;
        }
        for (store.timerLoop.pendingEntries.items) |entry| {
            if (entry.ctx == ctx and entry.intervalMs == std.time.ms_per_min) retentionTimers += 1;
        }
        try testing.expectEqual(1, retentionTimers);
    }
    // Bound the wait so a broken task cannot hang the test.
    for (0..500) |_| {
        Dir.accessAbsolute(io, expiredPath, .{}) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        try Io.sleep(io, .fromMilliseconds(10), .awake);
    }
    return error.RetentionWorkerTimeout;
}

test "partitionKeyFormat" {
    const io = testing.io;
    const inst = try zeit.instant(io, .{ .source = .{ .time = .{
        .day = 1,
        .month = .jan,
        .year = 2026,
    } } });
    var key: [8]u8 = undefined;
    const now: u64 = @intCast(inst.timestamp);
    const day = now / std.time.ns_per_day;
    const keySlice = try Store.partitionKeyBuf(io, &key, @intCast(day));
    try testing.expectEqualStrings("01012026", key[0..]);
    try testing.expectEqualStrings("01012026", keySlice);
}

test "dayFromKey parses partition keys and roundtrips with partitionKeyBuf" {
    const io = testing.io;

    const Case = struct {
        key: []const u8,
        day: u5,
        month: zeit.Month,
        year: i32,
    };

    const cases = [_]Case{
        .{ .key = "01012026", .day = 1, .month = .jan, .year = 2026 },
        .{ .key = "29022024", .day = 29, .month = .feb, .year = 2024 },
        .{ .key = "31121999", .day = 31, .month = .dec, .year = 1999 },
    };

    for (cases) |case| {
        const parsedDay = try Store.dayFromKey(io, case.key);
        const inst = try zeit.instant(io, .{ .source = .{ .time = .{
            .day = case.day,
            .month = case.month,
            .year = case.year,
        } } });
        const expectedTs: u64 = @intCast(inst.timestamp);
        const expectedDay = expectedTs / std.time.ns_per_day;
        try testing.expectEqual(expectedDay, parsedDay);

        var keyBuf: [8]u8 = undefined;
        const keySlice = try Store.partitionKeyBuf(io, &keyBuf, parsedDay);
        try testing.expectEqualStrings(case.key, keySlice);
    }
}

test "init opens existing partitions, sorts them and sets lru, ignores files in partitions" {
    const alloc = testing.allocator;
    const io = testing.io;

    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();

    const rootPath = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(rootPath);

    var storePathBuf: [std.fs.max_path_bytes]u8 = undefined;
    var storePathWriter = std.Io.Writer.fixed(&storePathBuf);
    try std.fs.path.fmtJoin(&.{ rootPath, "store" }).format(&storePathWriter);
    const storePath = storePathWriter.buffered();
    try Dir.createDirAbsolute(io, storePath, .default_dir);

    var partitionsPathBuf: [std.fs.max_path_bytes]u8 = undefined;
    var partitionsPathWriter = std.Io.Writer.fixed(&partitionsPathBuf);
    try std.fs.path.fmtJoin(&.{ storePath, filenames.partitions }).format(&partitionsPathWriter);
    const partitionsPath = partitionsPathWriter.buffered();
    try Dir.createDirAbsolute(io, partitionsPath, .default_dir);

    const keys = [_][]const u8{ "31121999", "01012026", "29022024" };
    for (keys) |key| {
        var partitionPathBuf: [std.fs.max_path_bytes]u8 = undefined;
        var partitionPathWriter = std.Io.Writer.fixed(&partitionPathBuf);
        try std.fs.path.fmtJoin(&.{ partitionsPath, key }).format(&partitionPathWriter);
        const partitionPath = partitionPathWriter.buffered();

        var indexPathBuf: [std.fs.max_path_bytes]u8 = undefined;
        var indexPathWriter = std.Io.Writer.fixed(&indexPathBuf);
        try std.fs.path.fmtJoin(&.{ partitionPath, filenames.indexTables }).format(&indexPathWriter);
        const indexPath = indexPathWriter.buffered();

        var dataPathBuf: [std.fs.max_path_bytes]u8 = undefined;
        var dataPathWriter = std.Io.Writer.fixed(&dataPathBuf);
        try std.fs.path.fmtJoin(&.{ partitionPath, filenames.dataTables }).format(&dataPathWriter);
        const dataPath = dataPathWriter.buffered();

        try Dir.createDirAbsolute(io, partitionPath, .default_dir);
        try Dir.createDirAbsolute(io, indexPath, .default_dir);
        try Dir.createDirAbsolute(io, dataPath, .default_dir);
    }
    // files is ignored in a partitions folder
    var dummyFilePathBuf: [std.fs.max_path_bytes]u8 = undefined;
    var dummyFileWriter: std.Io.Writer = .fixed(&dummyFilePathBuf);
    try std.fs.path.fmtJoin(&.{ partitionsPath, ".DS_Store" }).format(&dummyFileWriter);
    const dummyFile = try Dir.createFileAbsolute(io, dummyFileWriter.buffered(), .{});
    defer dummyFile.close(io);

    var conf = Conf.getConf();
    conf.app.storeRetentionDays = std.math.maxInt(u16);
    const runtime = try Runtime.init(io, alloc, storePath, conf.app.maxCachePortion);
    defer runtime.deinit(alloc);

    const layout = try Layout.make(io, storePath, &partitionsPathBuf);
    var store = try Store.init(io, alloc, &conf, runtime, layout);
    defer store.deinit(io, alloc);

    try testing.expectEqual(keys.len, store.partitions.items.len);

    const day0 = try Store.dayFromKey(io, "31121999");
    const day1 = try Store.dayFromKey(io, "29022024");
    const day2 = try Store.dayFromKey(io, "01012026");

    try testing.expectEqualSlices(u32, &.{ day0, day1, day2 }, &.{
        store.partitions.items[0].day,
        store.partitions.items[1].day,
        store.partitions.items[2].day,
    });

    const lru = store.lruPartition orelse return error.TestExpectedPartition;
    try testing.expectEqual(day2, lru.day);
}

test "selectPartitionsSlice selects correct range and handles gaps" {
    const Case = struct {
        minDay: u32,
        maxDay: u32,
        expectedDays: []const u64,
    };

    const check = struct {
        fn run(partitions: []const *Partition, cases: []const Case) !void {
            for (cases) |case| {
                const bound = Store.selectPartitionsSliceInRange(partitions, case.minDay, case.maxDay);
                try testing.expectEqual(bound.start + case.expectedDays.len, bound.end);
                const slice = partitions[bound.start..bound.end];
                try testing.expectEqual(case.expectedDays.len, slice.len);
                for (case.expectedDays, 0..) |day, i| {
                    try testing.expectEqual(day, slice[i].day);
                }
            }
        }
    }.run;
    const newPartition = struct {
        fn new(day: u32) Partition {
            const p = Partition{
                .alloc = undefined,
                .day = day,
                .path = "",
                .key = "",
                .index = undefined,
                .data = undefined,
                .streamCache = undefined,
            };
            return p;
        }
    }.new;

    // Empty list: any range returns nothing
    {
        const partitions = [_]*Partition{};
        try check(&partitions, &[_]Case{
            .{ .minDay = 0, .maxDay = 0, .expectedDays = &.{} },
            .{ .minDay = 0, .maxDay = 100, .expectedDays = &.{} },
            .{ .minDay = 5, .maxDay = 5, .expectedDays = &.{} },
        });
    }

    // Single partition at day 7
    {
        var p7 = newPartition(7);
        const partitions = [_]*Partition{&p7};
        try check(&partitions, &[_]Case{
            // Exact hit
            .{ .minDay = 7, .maxDay = 7, .expectedDays = &.{7} },
            // Range enclosing the partition
            .{ .minDay = 6, .maxDay = 8, .expectedDays = &.{7} },
            // Range entirely before the partition
            .{ .minDay = 0, .maxDay = 6, .expectedDays = &.{} },
            // Range entirely after the partition
            .{ .minDay = 8, .maxDay = 100, .expectedDays = &.{} },
        });
    }

    // Three sparse partitions with gaps at days 1, 3, 5
    {
        var p1 = newPartition(1);
        var p3 = newPartition(3);
        var p5 = newPartition(5);
        const partitions = [_]*Partition{ &p1, &p3, &p5 };
        try check(&partitions, &[_]Case{
            // Middle range: only day 3 falls in [2, 4]
            .{ .minDay = 2, .maxDay = 4, .expectedDays = &.{3} },
            // Full range: all partitions returned
            .{ .minDay = 0, .maxDay = 100, .expectedDays = &.{ 1, 3, 5 } },
            // Starts before first partition
            .{ .minDay = 0, .maxDay = 3, .expectedDays = &.{ 1, 3 } },
            // Ends after last partition
            .{ .minDay = 3, .maxDay = 100, .expectedDays = &.{ 3, 5 } },
            // Exact boundary match on both ends
            .{ .minDay = 1, .maxDay = 5, .expectedDays = &.{ 1, 3, 5 } },
            // Single partition: first
            .{ .minDay = 1, .maxDay = 2, .expectedDays = &.{1} },
            // Single partition: middle (minDay == maxDay == partition day)
            .{ .minDay = 3, .maxDay = 3, .expectedDays = &.{3} },
            // Single partition: last
            .{ .minDay = 4, .maxDay = 5, .expectedDays = &.{5} },
            // minDay == maxDay at exact first/last partition day
            .{ .minDay = 1, .maxDay = 1, .expectedDays = &.{1} },
            .{ .minDay = 5, .maxDay = 5, .expectedDays = &.{5} },
            // No match: range beyond last partition
            .{ .minDay = 6, .maxDay = 100, .expectedDays = &.{} },
            // No match: range before first partition
            .{ .minDay = 0, .maxDay = 0, .expectedDays = &.{} },
            // No match: range falls entirely in gap between 1 and 3
            .{ .minDay = 2, .maxDay = 2, .expectedDays = &.{} },
            // No match: range falls entirely in gap between 3 and 5
            .{ .minDay = 4, .maxDay = 4, .expectedDays = &.{} },
        });
    }

    // Five consecutive partitions at days 10–14
    {
        var p10 = newPartition(10);
        var p11 = newPartition(11);
        var p12 = newPartition(12);
        var p13 = newPartition(13);
        var p14 = newPartition(14);
        const partitions = [_]*Partition{ &p10, &p11, &p12, &p13, &p14 };
        try check(&partitions, &[_]Case{
            // Full range
            .{ .minDay = 10, .maxDay = 14, .expectedDays = &.{ 10, 11, 12, 13, 14 } },
            // Range wider than the partition set
            .{ .minDay = 9, .maxDay = 15, .expectedDays = &.{ 10, 11, 12, 13, 14 } },
            // Interior sub-range (no boundary touch)
            .{ .minDay = 11, .maxDay = 13, .expectedDays = &.{ 11, 12, 13 } },
            // Single day in the middle
            .{ .minDay = 12, .maxDay = 12, .expectedDays = &.{12} },
            // Overlap only at the start
            .{ .minDay = 0, .maxDay = 11, .expectedDays = &.{ 10, 11 } },
            // Overlap only at the end
            .{ .minDay = 13, .maxDay = 100, .expectedDays = &.{ 13, 14 } },
            // Before all
            .{ .minDay = 0, .maxDay = 9, .expectedDays = &.{} },
            // After all
            .{ .minDay = 15, .maxDay = 100, .expectedDays = &.{} },
        });
    }
}

test "keepLatestLines sorts by timestamp and trims old rows" {
    const alloc = testing.allocator;

    const makeLine = struct {
        fn run(allocator: Allocator, timestampNs: u64, value: []const u8) !Line {
            const fields = try copyFields(allocator, &.{.{ .key = "id", .value = value }});
            return .{ .timestampNs = timestampNs, .fields = fields };
        }
    }.run;
    const appendLine = struct {
        fn run(allocator: Allocator, dst: *std.ArrayList(Line), timestampNs: u64, value: []const u8) !void {
            const line = try makeLine(allocator, timestampNs, value);
            errdefer freeFields(allocator, line.fields);
            try dst.append(allocator, line);
        }
    }.run;

    var lines = std.ArrayList(Line).empty;
    defer deinitLinesFull(alloc, &lines);

    try appendLine(alloc, &lines, 10, "oldest");
    try appendLine(alloc, &lines, 50, "newest");
    try appendLine(alloc, &lines, 20, "old");
    try appendLine(alloc, &lines, 40, "newer");
    try appendLine(alloc, &lines, 30, "middle");

    Store.keepLatestLines(alloc, &lines, 3);

    try testing.expectEqual(3, lines.items.len);
    try testing.expectEqual(50, lines.items[0].timestampNs);
    try testing.expectEqual(40, lines.items[1].timestampNs);
    try testing.expectEqual(30, lines.items[2].timestampNs);
    try testing.expectEqualStrings("newest", lines.items[0].fields.items[0].value);
    try testing.expectEqualStrings("newer", lines.items[1].fields.items[0].value);
    try testing.expectEqualStrings("middle", lines.items[2].fields.items[0].value);
}

// TODO: this test is complicated, instead of injecting the specific catalog error
// we can inject a generic allocation failure and validate it's recovery,
// including test "shutdown initialization rollback keeps shared dependencies alive for opened partitions"
test "shutdown timer-driven partition rollback does not wait for its own loop" {
    const Attempt = struct {
        store: *Store,
        io: Io,
        alloc: Allocator,
        day: u32,
        entered: Io.Event = .unset,
        done: Io.Event = .unset,
        result: ?anyerror = null,

        fn tick(ctx: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (self.done.isSet()) return;

            self.entered.set(self.io);
            self.store.ensurePartition(self.io, self.alloc, self.day) catch |err| {
                self.result = err;
                self.done.set(self.io);
                return;
            };

            self.done.set(self.io);
        }

        fn run(day: u32, lockedRollback: bool) !void {
            const alloc = testing.allocator;
            const io = testing.io;
            var tmp = testing.tmpDir(.{});
            defer tmp.cleanup();
            const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
            defer alloc.free(root);
            var conf = Conf.getConf();
            conf.app.storeRetentionDays = std.math.maxInt(u16);
            const runtime = try Runtime.init(io, alloc, root, conf.app.maxCachePortion);
            defer runtime.deinit(alloc);
            var pathBuf: [std.fs.max_path_bytes]u8 = undefined;
            const layout = try Layout.make(io, root, &pathBuf);
            defer layout.partitionsDir.close(io);
            var store = try Store.init(io, alloc, &conf, runtime, layout);
            defer store.deinit(io, alloc);

            var keyBuf: [8]u8 = undefined;
            const key = try Store.partitionKeyBuf(io, &keyBuf, day);
            const path = try std.fs.path.join(alloc, &.{ root, filenames.partitions, key });
            defer alloc.free(path);
            const indexPath = try std.fs.path.join(alloc, &.{ path, filenames.indexTables });
            defer alloc.free(indexPath);
            const dataPath = try std.fs.path.join(alloc, &.{ path, filenames.dataTables });
            defer alloc.free(dataPath);
            try Partition.createDir(io, path, indexPath, dataPath);
            const catalogPath = try std.fs.path.join(alloc, &.{ dataPath, filenames.tables });
            defer alloc.free(catalogPath);
            const catalog = try Dir.createFileAbsolute(io, catalogPath, .{});
            defer catalog.close(io);
            try catalog.writeStreamingAll(io, "{}");

            var attempt: @This() = .{ .store = &store, .io = io, .alloc = alloc, .day = day };
            // Failure occurs after opening the index; rollback runs inside the timer callback.
            try store.timerLoop.addTimer(std.time.ns_per_ms, &attempt, tick);

            // The callback cannot progress until this lock is released. Rollback
            // must not wait for its acknowledgement while holding the same lock.
            try testing.expectError(error.TablesFileExpectedArray, Partition.open(
                io,
                alloc,
                path,
                indexPath,
                dataPath,
                day,
                store.streamCache,
                runtime,
                store.timestampsEncoders,
                store.compressionPool,
                store.decompressionPool,
                store.threadPool,
                store.timerLoop,
            ));

            if (lockedRollback) {
                store.partitionsMx.lockUncancelable(io);
                defer store.partitionsMx.unlock(io);
                try store.timerLoop.start();
                attempt.entered.waitUncancelable(io);
            } else {
                try store.timerLoop.start();
            }
            attempt.done.waitUncancelable(io);
            store.suspendTimers();
            try testing.expectEqual(error.TablesFileExpectedArray, attempt.result.?);
            try testing.expectEqual(0, store.partitions.items.len);
        }
    };
    try Attempt.run(0, false);
    try Attempt.run(1, false);
    try Attempt.run(0, true);
    try Attempt.run(1, true);
}

test "shutdown initialization rollback keeps shared dependencies alive for opened partitions" {
    const f = struct {
        fn run(count: usize) !void {
            const alloc = testing.allocator;
            const io = testing.io;
            var tmp = testing.tmpDir(.{});
            defer tmp.cleanup();
            const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
            defer alloc.free(root);
            var conf = Conf.getConf();
            conf.app.storeRetentionDays = std.math.maxInt(u16);
            const runtime = try Runtime.init(io, alloc, root, conf.app.maxCachePortion);
            defer runtime.deinit(alloc);
            var pathBuf: [std.fs.max_path_bytes]u8 = undefined;
            const layout = try Layout.make(io, root, &pathBuf);
            defer layout.partitionsDir.close(io);

            {
                var store = try Store.init(io, alloc, &conf, runtime, layout);
                defer store.deinit(io, alloc);
                for (0..count) |day| {
                    try store.ensurePartition(io, alloc, @intCast(day));
                }
            }

            // corrupt the last iterated partition so rollback has live earlier owners
            var last: [8]u8 = undefined;
            var it = layout.partitionsDir.iterate();
            while (try it.next(io)) |entry| @memcpy(&last, entry.name);
            var badPath: [std.fs.max_path_bytes]u8 = undefined;
            const catalogPath = try std.fmt.bufPrint(&badPath, "{s}/{s}/{s}", .{ last, filenames.indexTables, filenames.tables });
            const catalog = try layout.partitionsDir.createFile(io, catalogPath, .{});
            defer catalog.close(io);
            try catalog.writeStreamingAll(io, "{}");
            try testing.expectError(error.TablesFileExpectedArray, Store.init(io, alloc, &conf, runtime, layout));
        }
    }.run;
    try f(1);
    try f(2);
    try f(3);
}

test "ensurePartition reuses partition, updates lru, and retains only Store ownership" {
    const alloc = testing.allocator;
    const io = testing.io;

    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const rootPath = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(rootPath);

    var partitionsRootBuf: [std.fs.max_path_bytes]u8 = undefined;
    var partitionsRootWriter = std.Io.Writer.fixed(&partitionsRootBuf);
    try std.fs.path.fmtJoin(&.{ rootPath, filenames.partitions }).format(&partitionsRootWriter);
    const partitionsRoot = partitionsRootWriter.buffered();
    try Dir.createDirAbsolute(io, partitionsRoot, .default_dir);

    const conf = Conf.getConf();
    const runtime = try Runtime.init(io, alloc, rootPath, conf.app.maxCachePortion);
    defer runtime.deinit(alloc);

    var partitionsPathBuf: [std.fs.max_path_bytes]u8 = undefined;
    const layout = try Layout.make(io, rootPath, &partitionsPathBuf);
    var store = try Store.init(io, alloc, &conf, runtime, layout);
    defer store.deinit(io, alloc);

    const now: u64 = @intCast(Io.Timestamp.now(io, .real).nanoseconds);
    const dayOne: u32 = @intCast(now / std.time.ns_per_day - 1);
    const dayTwo = dayOne + 1;

    try testing.expectEqual(0, store.partitions.items.len);

    try store.ensurePartition(io, alloc, dayOne);
    const first = store.lruPartition;
    try testing.expectEqual(1, store.partitions.items.len);
    try testing.expectEqual(first, store.partitions.items[0]);
    try testing.expectEqual(first, store.lruPartition.?);

    try store.ensurePartition(io, alloc, dayOne);
    try testing.expectEqual(1, store.partitions.items.len);
    try testing.expectEqual(first, store.lruPartition.?);

    try store.ensurePartition(io, alloc, dayTwo);
    const second = store.lruPartition;
    try testing.expectEqual(2, store.partitions.items.len);
    try testing.expectEqual(second, store.partitions.items[1]);
    try testing.expectEqual(second, store.lruPartition.?);
    try testing.expectEqualDeep([_]u32{ 1, 1 }, [_]u32{
        store.partitions.items[0].refCounter.load(.acquire),
        store.partitions.items[1].refCounter.load(.acquire),
    });
}

test "flush doesn't crash overflow when the store has more partitions than retention days" {
    const alloc = testing.allocator;
    const io = testing.io;

    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const rootPath = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(rootPath);

    const conf = Conf.getConf();
    const runtime = try Runtime.init(io, alloc, rootPath, conf.app.maxCachePortion);
    defer runtime.deinit(alloc);

    var partitionsPathBuf: [std.fs.max_path_bytes]u8 = undefined;
    const layout = try Layout.make(io, rootPath, &partitionsPathBuf);
    var store = try Store.init(io, alloc, &conf, runtime, layout);
    defer store.deinit(io, alloc);

    // flush requests every partition through a retentionDays-entry buffer,
    // creating max + 1 partitions makes getPartitions write parts[30],
    // validate it doesn't fail on out of bound
    const now: u64 = @intCast(Io.Timestamp.now(io, .real).nanoseconds);
    const minDay: u32 = @intCast((now - conf.app.storeRetentionNs()) / std.time.ns_per_day);
    for (0..Store.retentionDays + 1) |offset| {
        try store.ensurePartition(io, alloc, minDay + @as(u32, @intCast(offset)));
    }
    try testing.expectEqual(31, store.partitions.items.len);

    // test it doesn't crash
    try store.flush(io, alloc);
}

// Each invocation owns a fresh store. Keep borrowed configuration and path
// buffers alive through the callback and teardown; input/query fixtures stay
// inside the case that needs them.
fn withIngestionStore(alloc: Allocator, comptime check: fn (Allocator, *Store, u64) anyerror!void, comptime allocationFailures: bool) !void {
    const io = testing.io;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(path);
    const conf = Conf.getConf();
    const runtime = try Runtime.init(io, alloc, path, conf.app.maxCachePortion);
    defer runtime.deinit(alloc);
    runtime.cpus = 1;
    var pathBuf: [std.fs.max_path_bytes]u8 = undefined;
    const layout = try Layout.make(io, path, &pathBuf);
    defer layout.partitionsDir.close(io);
    var store = try Store.init(io, alloc, &conf, runtime, layout);
    defer {
        if (allocationFailures) {
            // checkAllAllocationFailures supplies this allocator. Shutdown flushes
            // allocate too, but only setup and ingestion are under fault injection.
            // TODO: it requires to split deinit and flush in order to test it fully
            const failing: *testing.FailingAllocator = @ptrCast(@alignCast(alloc.ptr));
            const allocIndex = failing.alloc_index;
            failing.fail_index = std.math.maxInt(usize);
            store.deinit(io, alloc);
            // Exclude shutdown allocations from the baseline failure-point count.
            failing.alloc_index = allocIndex;
        } else {
            store.deinit(io, alloc);
        }
    }

    store.suspendTimers();
    const nowNs: u64 = @intCast(Io.Timestamp.now(io, .real).nanoseconds);
    // three days stay inside retention
    const day = nowNs / std.time.ns_per_day - 3;
    try check(alloc, &store, day);
}

fn checkMixedDayAllocationFailures(a: Allocator, comptime hotPath: bool) !void {
    try withIngestionStore(a, struct {
        fn check(alloc: Allocator, store: *Store, day: u64) !void {
            var fields = [_]Field{.{ .key = "message", .value = "kept" }};
            var tags = [_]Field{.{ .key = "source", .value = "mixed-days" }};
            const encoded = try encodeTags(alloc, &tags);
            defer alloc.free(encoded);
            const sid = makeStreamID(1, encoded);
            var lines = [_]Line{
                // An expired first row groups both days; a valid first row exercises
                // the hot path before falling back to grouping the remaining day.
                .{ .timestampNs = if (hotPath) day * std.time.ns_per_day else 0, .fields = .view(&fields) },
                .{ .timestampNs = day * std.time.ns_per_day + 1, .fields = .view(&fields) },
                .{ .timestampNs = (day + 1) * std.time.ns_per_day + 2, .fields = .view(&fields) },
            };
            const result = store.addLines(testing.io, alloc, &lines, &tags, encoded, sid);
            for (store.partitions.items) |partition| {
                try testing.expectEqual(1, partition.refCounter.load(.acquire));
            }
            try result;
            try testing.expectEqual(2, store.partitions.items.len);
        }
    }.check, true);

    // Report the injected failure so the checker still verifies allocation balance,
    // timers handlers can silent OOM
    const failing: *testing.FailingAllocator = @ptrCast(@alignCast(a.ptr));
    if (failing.has_induced_failure) return error.OutOfMemory;
}

test "mixed day ingestion releases temporary allocations and partition references: all allocation failures" {
    inline for (.{ false, true }) |hotPath| {
        try checkAllAllocationFailures(testing.allocator, struct {
            fn check(alloc: Allocator) !void {
                try checkMixedDayAllocationFailures(alloc, hotPath);
            }
        }.check, .{});
    }
}

fn checkLruSwitch(a: Allocator, comptime existingTarget: bool) !void {
    try withIngestionStore(a, struct {
        fn check(alloc: Allocator, store: *Store, day: u64) !void {
            const io = testing.io;
            // Pre-open only the destination for the reuse case
            if (existingTarget) try store.ensurePartition(io, alloc, @intCast(day));
            try store.ensurePartition(io, alloc, @intCast(day + 2));

            var fields = [_]Field{.{ .key = "message", .value = "kept" }};
            var tags = [_]Field{.{ .key = "source", .value = "mixed-days" }};
            const encoded = try encodeTags(alloc, &tags);
            defer alloc.free(encoded);
            var lines = [_]Line{.{ .timestampNs = day * std.time.ns_per_day + 3, .fields = .view(&fields) }};
            try store.addLines(io, alloc, &lines, &tags, encoded, makeStreamID(1, encoded));

            // Switching the LRU must leave both partitions with only Store ownership.
            for (store.partitions.items) |partition| try testing.expectEqual(1, partition.refCounter.load(.acquire));
        }
    }.check, false);
}

test "mixed day ingestion releases temporary allocations and partition references: switching LRU to new partition" {
    try checkLruSwitch(testing.allocator, false);
}

test "mixed day ingestion releases temporary allocations and partition references: switching LRU to existing partition" {
    try checkLruSwitch(testing.allocator, true);
}

test "mixed day ingestion releases temporary allocations and partition references: mixed batch partition ownership" {
    try withIngestionStore(testing.allocator, struct {
        fn check(alloc: Allocator, store: *Store, day: u64) !void {
            var fields = [_]Field{.{ .key = "message", .value = "kept" }};
            var tags = [_]Field{.{ .key = "source", .value = "mixed-days" }};
            const encoded = try encodeTags(alloc, &tags);
            defer alloc.free(encoded);
            var lines = [_]Line{
                .{ .timestampNs = day * std.time.ns_per_day + 1, .fields = .view(&fields) },
                .{ .timestampNs = (day + 1) * std.time.ns_per_day + 2, .fields = .view(&fields) },
            };

            // The first row takes the hot path, the second uses the grouping map.
            // A fresh store separates ownership inside this call from earlier LRU switches.
            try store.addLines(testing.io, alloc, &lines, &tags, encoded, makeStreamID(1, encoded));
            const actual = store.partitions.items;
            try testing.expectEqual(2, actual.len);
            const Snapshot = struct { days: [2]u64, refs: [2]u32 };
            try testing.expectEqualDeep(Snapshot{
                .days = .{ day, day + 1 },
                .refs = .{ 1, 1 },
            }, Snapshot{
                .days = .{ actual[0].day, actual[1].day },
                .refs = .{ actual[0].refCounter.load(.acquire), actual[1].refCounter.load(.acquire) },
            });
            // Independently of reference counts, testing.allocator also reports that
            // addLines never deinitializes the successful grouping map or its day list.
        }
    }.check, false);
}

test "mixed day ingestion releases temporary allocations and partition references: flush and query roundtrip" {
    try withIngestionStore(testing.allocator, struct {
        fn check(alloc: Allocator, store: *Store, day: u64) !void {
            const io = testing.io;

            var fields = [_]Field{.{ .key = "message", .value = "kept" }};
            var tags = [_]Field{.{ .key = "source", .value = "mixed-days" }};
            const encoded = try encodeTags(alloc, &tags);
            defer alloc.free(encoded);
            const sid = makeStreamID(1, encoded);
            for ([_]u64{ 2, 0, 2, 1 }) |offset| {
                var lines = [_]Line{.{ .timestampNs = (day + offset) * std.time.ns_per_day + 3, .fields = .view(&fields) }};
                try store.addLines(io, alloc, &lines, &tags, encoded, sid);
            }
            var mixedLines = [_]Line{
                .{ .timestampNs = day * std.time.ns_per_day + 1, .fields = .view(&fields) },
                .{ .timestampNs = (day + 1) * std.time.ns_per_day + 2, .fields = .view(&fields) },
            };
            try store.addLines(io, alloc, &mixedLines, &tags, encoded, sid);

            // Do not gate the data check on refCounter assertions: ownership failures
            // above must not hide whether all four single rows and two mixed rows survive.
            try store.flush(io, alloc);
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            var sink: Sink = .{};
            // Query output belongs to the request arena, not its backing allocator.
            defer sink.deinit(arena.allocator());
            try store.queryLines(
                io,
                arena.allocator(),
                alloc,
                1,
                .{ .start = day * std.time.ns_per_day, .end = (day + 3) * std.time.ns_per_day },
                &sink,
            );
            try testing.expectEqual(6, sink.lines.items.len);
            for (sink.lines.items) |line| {
                try testing.expectEqualDeep(@as([]const Field, &fields), @as([]const Field, line.fields.items));
            }
        }
    }.check, false);
}
