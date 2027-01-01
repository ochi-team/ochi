const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const xev = @import("xev");
const tracy = @import("tracy");

const fs = @import("../../fs.zig");

const timedWait = @import("../../stds/sem.zig").timedWait;

const cap = @import("../table/cap.zig");

const Entries = @import("Entries.zig");
const MemBlock = @import("MemBlock.zig");
const Table = @import("Table.zig");
const MemTable = @import("MemTable.zig");
const BlockWriter = @import("BlockWriter.zig");
const BlockReader = @import("BlockReader.zig");
const CompressionPool = @import("../compression/CompressionPool.zig");
const DecompressionPool = @import("../compression/DecompressionPool.zig");
const TableHeader = @import("TableHeader.zig");

const deltaMs = @import("../../stds/time.zig").deltaMs;

const merge = @import("../table/merge.zig");
const TableKind = merge.TableKind;
const swap = @import("../table/swap.zig");

const Conf = @import("../../Conf.zig");
const Countdown = @import("../../stds/Countdown.zig");
const StorageFailure = @import("../../stds/StorageFailure.zig");
const TimerLoop = @import("../../stds/xev/TimerLoop.zig");
const Runtime = @import("../../Runtime.zig");
const Logger = @import("logging");

const Consts = @import("../../Consts.zig");

const amountOfTablesToMerge = @import("../../Consts.zig").amountOfTablesToMerge;

const cacheInvalidationIntervalNs = 5 * std.time.ns_per_s;
const memBlockFlushIntervalNs = std.time.ns_per_s;

const blocksInMemTable = 16;

const maxMemTables = 16;
comptime {
    // it claims we can use a buffer size of amountOfTablesToMerge to handle merging any kind of tables
    std.debug.assert(maxMemTables <= amountOfTablesToMerge);
}

const merger = merge.Merger(*Table, maxMemTables, amountOfTablesToMerge);
const swapper = swap.Swapper(IndexRecorder, Table);

const IndexRecorder = @This();

const TaskCtx = struct {
    recorder: *IndexRecorder,
    io: Io,
    alloc: Allocator,
};

const MergeTask = struct {
    task: xev.ThreadPool.Task,
    ctx: TaskCtx,
    run: *const fn (*IndexRecorder, Io, Allocator) void,

    fn callback(t: *xev.ThreadPool.Task) void {
        const self: *MergeTask = @fieldParentPtr("task", t);
        self.run(self.ctx.recorder, self.ctx.io, self.ctx.alloc);

        const recorder = self.ctx.recorder;
        const alloc = self.ctx.alloc;
        const io = self.ctx.io;
        alloc.destroy(self);
        recorder.jobs.done(io);
    }
};

// fixed pool of one-shot deadline timers for mem tables: memTablesSem bounds the
// number of live mem tables to maxMemTables, so a slot is always available.
// The slot's address is stable for the process lifetime.
pub const TableTimerSlot = struct {
    recorder: *IndexRecorder = undefined,
    xevTimer: xev.Timer,
    completion: xev.Completion = .{},
    cancelCompletion: xev.Completion = .{},
    table: ?*Table = null,
};

entries: *Entries,

// accumulated memblocks prepared to flush
blocksToFlush: std.ArrayList(*MemBlock),
// reused buffer for the periodic mem block flusher
flushBlocksDestination: std.ArrayList(*MemBlock),
// mxBlocks lock is used to provide access to blocksToFlush and flushBlocksDestination
mxBlocks: Io.Mutex = .init,
// TODO: make it as atomic instead of locking to access this value,
// we still need mutex to access blocksToFlush (mxBlocks)
flushEntriesAtUs: i64 = std.math.maxInt(i64),
blocksThresholdToFlush: u32,

// config fields
// TODO: make it as a config access instead of a field
maxMemBlockSize: u32,

mxTables: Io.Mutex = .init,
diskTables: std.ArrayList(*Table),
memTables: std.ArrayList(*Table),

concurrency: u16,
diskMergeSem: Io.Semaphore,
memMergeSem: Io.Semaphore,

timerLoop: *TimerLoop,
taskCtx: TaskCtx = undefined,
mergePool: *xev.ThreadPool,
jobs: Countdown = .{},
failure: StorageFailure = .{},

// per-object deadline scheduling: arm requests come from arbitrary threads
// (addToMemTables, merge workers) and must be applied to timerLoop.loop only from
// its own thread, so they're queued here and drained via timerLoop's own
// wake handler instead of standing up a second xev.Async.
pendingDeadlineMx: std.atomic.Mutex = .unlocked,
pendingTableArms: std.ArrayList(*Table) = .empty,
tableTimerSlots: [maxMemTables]TableTimerSlot = undefined,
// limits amount of mem tables in order to handle too high ingestion rate,
// when mem tables are not merged fast enough
// TODO: find an optimal way to handle ingestion rate higher than merge rate
// 1. throttle ingestion: sub optimal
// 2. extend limit of inmemory tables
// 3. find a way to make flushing / merging more optimal
// 4. more aggresive memory merging
memTablesSem: Io.Semaphore = .{
    .permits = maxMemTables,
},

needInvalidate: std.atomic.Value(bool) = .init(false),
indexCacheKeyVersion: std.atomic.Value(u32) = .init(0),

mergeIdx: std.atomic.Value(u64),
path: []const u8,
runtime: *Runtime,
compressionPool: *CompressionPool,
decompressionPool: *DecompressionPool,

pub fn init(
    io: Io,
    alloc: Allocator,
    path: []const u8,
    runtime: *Runtime,
    compressionPool: *CompressionPool,
    decompressionPool: *DecompressionPool,
    mergePool: *xev.ThreadPool,
    timerLoop: *TimerLoop,
) !*IndexRecorder {
    std.debug.assert(std.fs.path.isAbsolute(path));
    std.debug.assert(path[path.len - 1] != std.fs.path.sep);

    const concurrency = runtime.cpus;

    const entries = try Entries.init(alloc, concurrency);
    errdefer entries.deinit(alloc);

    const blocksThresholdToFlush: u32 = @intCast(entries.shards.len * Entries.maxBlocksPerShard);

    // TODO: try using list of lists instead in order not to copy data from blocks to blocksToFlush
    var blocksToFlush = try std.ArrayList(*MemBlock).initCapacity(alloc, blocksThresholdToFlush);
    errdefer blocksToFlush.deinit(alloc);

    var memTables = try std.ArrayList(*Table).initCapacity(alloc, maxMemTables);
    errdefer memTables.deinit(alloc);

    var tables = try Table.openAll(io, alloc, path, decompressionPool);
    errdefer {
        for (tables.items) |table| table.close(io);
        tables.deinit(alloc);
    }

    var flushBlocksDestination = try std.ArrayList(*MemBlock).initCapacity(alloc, blocksThresholdToFlush);
    errdefer flushBlocksDestination.deinit(alloc);

    var tableTimerSlots: [maxMemTables]TableTimerSlot = undefined;
    for (&tableTimerSlots) |*slot| slot.* = .{ .xevTimer = try xev.Timer.init() };

    const t = try alloc.create(IndexRecorder);
    errdefer alloc.destroy(t);
    t.* = .{
        .entries = entries,
        .blocksThresholdToFlush = blocksThresholdToFlush,
        .blocksToFlush = blocksToFlush,
        .flushBlocksDestination = flushBlocksDestination,
        .maxMemBlockSize = Conf.getConf().app.maxIndexMemBlockSize,
        .diskTables = tables,
        .memTables = memTables,
        .mergeIdx = .init(@intCast(Io.Timestamp.now(io, .real).nanoseconds)),
        .path = path,
        .runtime = runtime,
        .compressionPool = compressionPool,
        .decompressionPool = decompressionPool,
        .timerLoop = timerLoop,
        .mergePool = mergePool,
        .concurrency = concurrency,
        .diskMergeSem = .{
            .permits = @max(4, concurrency),
        },
        .memMergeSem = .{
            .permits = @max(4, concurrency),
        },
        .tableTimerSlots = tableTimerSlots,
    };
    t.taskCtx = .{ .recorder = t, .io = io, .alloc = alloc };
    for (&t.tableTimerSlots) |*slot| slot.recorder = t;

    return t;
}

pub fn createDir(io: Io, path: []const u8) !void {
    try fs.createDirAssert(io, path);
    try fs.syncPathAndParentDir(io, path);
}

pub fn startRecorder(self: *IndexRecorder, io: Io, alloc: Allocator) !void {
    for (0..self.concurrency) |_| try self.startDiskTablesMerge(io, alloc);
}

pub fn registrations(self: *IndexRecorder) [3]TimerLoop.Registration {
    return .{
        .{ .wake = .{ .ctx = self, .cb = deadlineWakeHandler } },
        .{ .timer = .{ .intervalNs = memBlockFlushIntervalNs, .ctx = &self.taskCtx, .tick = memBlockFlusherTick } },
        .{ .timer = .{ .intervalNs = cacheInvalidationIntervalNs, .ctx = &self.taskCtx, .tick = cacheInvalidationTick } },
    };
}

pub fn halt(self: *IndexRecorder, io: Io) void {
    self.jobs.close(io);
}

pub fn isIdle(self: *IndexRecorder, io: Io) bool {
    return self.jobs.isIdle(io);
}

fn haltAfterFailure(self: *IndexRecorder, io: Io, err: anyerror) void {
    self.failure.record(err);
    self.halt(io);
}

/// Stops scheduling,
/// NOTE: Call outside the timer-loop thread while registrations are active.
pub fn drain(self: *IndexRecorder, io: Io) void {
    self.halt(io);
    // join before detaching, otherwise an arm can appear after the barrier
    self.jobs.wait(io);
    self.timerLoop.detach(io, self, &self.taskCtx, cancelTimers);
    self.releaseTimerReferences(io);
}

pub fn pollDrain(self: *IndexRecorder, io: Io) bool {
    self.halt(io);
    if (!self.isIdle(io)) return false;
    if (!self.timerLoop.pollDetach(self, &self.taskCtx, cancelTimers)) return false;
    self.releaseTimerReferences(io);
    return true;
}

fn cancelTimers(ctx: *anyopaque, loop: *xev.Loop) bool {
    const self: *IndexRecorder = @ptrCast(@alignCast(ctx));
    var drained = true;
    for (&self.tableTimerSlots) |*slot| {
        if (!TimerLoop.cancelTimer(loop, slot.xevTimer, &slot.completion, &slot.cancelCompletion)) drained = false;
    }
    return drained;
}

// TODO: find an approach to make it never fail,
pub fn shutdown(self: *IndexRecorder, io: Io, alloc: Allocator) !void {
    self.drain(io);
    try self.flushForce(io, alloc);
    std.debug.assert(self.memTables.items.len == 0);
    std.debug.assert(self.blocksToFlush.items.len == 0);
    for (self.entries.shards) |shard| std.debug.assert(shard.blocks.items.len == 0);
}

pub fn flushForce(self: *IndexRecorder, io: Io, alloc: Allocator) !void {
    // pass empty destination because we don't plan to push more data in
    var blocksDestination = std.ArrayList(*MemBlock).empty;
    defer blocksDestination.deinit(alloc);

    try self.flushMemEntries(io, alloc, &blocksDestination, true);
    self.jobs.wait(io);
    try self.flushMemTables(io, alloc, true);
}

// TODO: this must assert there is no data inmemory or it flushes it immediately
// entires, blocks, memtables
pub fn deinit(self: *IndexRecorder, io: Io, alloc: Allocator) void {
    self.drain(io);

    for (self.blocksToFlush.items) |block| {
        block.deinit(alloc);
    }

    for (self.diskTables.items) |table| {
        table.release(io);
    }
    for (self.memTables.items) |table| {
        table.release(io);
    }

    self.pendingTableArms.deinit(alloc);
    self.entries.deinit(alloc);
    self.blocksToFlush.deinit(alloc);
    self.flushBlocksDestination.deinit(alloc);
    self.diskTables.deinit(alloc);
    self.memTables.deinit(alloc);
    self.* = undefined;
    alloc.destroy(self);
}

pub fn nextMergeIdx(self: *IndexRecorder) u64 {
    return self.mergeIdx.fetchAdd(1, .monotonic);
}

pub fn add(self: *IndexRecorder, io: Io, alloc: Allocator, entries: []const []const u8) !void {
    try self.failure.check();

    const z = tracy.Zone.begin(.{
        .src = @src(),
        .name = "IndexRecorder.add",
    });
    defer z.end();

    var entryIndex: usize = 0;

    while (entryIndex < entries.len) {
        const shard = self.entries.next();
        const blocksListResult = try shard.add(io, alloc, entries[entryIndex..], self.maxMemBlockSize);

        var blocksList = blocksListResult orelse return;
        defer blocksList.blocksToFlush.deinit(alloc);

        try self.flushBlocks(io, alloc, blocksList.blocksToFlush.items);
        entryIndex += blocksList.gatheredEntriesCount;
    }
}

pub fn collectTables(self: *IndexRecorder, io: Io, alloc: Allocator, dst: *std.ArrayList(*Table)) !void {
    self.mxTables.lockUncancelable(io);
    defer self.mxTables.unlock(io);

    const tablesLen = self.memTables.items.len + self.diskTables.items.len;
    try dst.ensureUnusedCapacity(alloc, tablesLen);

    for (self.memTables.items) |table| {
        table.retain();
        dst.appendAssumeCapacity(table);
    }
    for (self.diskTables.items) |table| {
        table.retain();
        dst.appendAssumeCapacity(table);
    }
}

fn flushBlocks(self: *IndexRecorder, io: Io, alloc: Allocator, blocks: []*MemBlock) !void {
    const z = tracy.Zone.begin(.{
        .src = @src(),
        .name = "IndexRecorder.flushBlocks",
    });
    defer z.end();

    if (blocks.len == 0) return;

    // TODO: make a more narrow locking, ideally before we make flushEntriesAt field as atomic
    self.mxBlocks.lockUncancelable(io);
    defer self.mxBlocks.unlock(io);

    if (self.blocksToFlush.items.len == 0) {
        self.flushEntriesAtUs = Io.Timestamp.now(io, .real).toMicroseconds() + std.time.us_per_s;
    }

    try self.blocksToFlush.appendSlice(alloc, blocks);
    if (self.blocksToFlush.items.len >= self.blocksThresholdToFlush) {
        // TODO: metric how much capacity is actual capacity of it comparing to expected
        // TODO: this slice could have come out of a mem pool
        // and pops on demand
        var blocksToFlush = try std.ArrayList(*MemBlock).initCapacity(alloc, self.blocksToFlush.items.len);
        std.mem.swap(std.ArrayList(*MemBlock), &blocksToFlush, &self.blocksToFlush);
        defer blocksToFlush.deinit(alloc);

        try self.flushBlocksToMemTables(io, alloc, blocksToFlush.items, false);
    }
}

fn flushBlocksToMemTables(self: *IndexRecorder, io: Io, alloc: Allocator, blocks: []*MemBlock, force: bool) !void {
    const z = tracy.Zone.begin(.{
        .src = @src(),
        .name = "IndexRecorder.flushBlocksToMemTables",
    });
    defer z.end();

    std.debug.assert(blocks.len > 0);
    var tail = blocks[0..];
    errdefer for (tail) |block| block.deinit(alloc);

    // enough for 256 tables, which a way beyond the expected amount
    var fba = std.heap.stackFallback(2048, alloc);
    const fbaAlloc = fba.get();

    const tablesSize = (blocks.len + blocksInMemTable - 1) / blocksInMemTable;
    var memTables = try std.ArrayList(*Table).initCapacity(fbaAlloc, tablesSize);
    defer memTables.deinit(fbaAlloc);
    errdefer {
        for (memTables.items) |memTable| memTable.close(io);
    }

    // TODO: benchmark parallel mem table creation
    while (tail.len > 0) {
        const offset = @min(blocksInMemTable, tail.len);
        const head = tail[0..offset];
        tail = tail[offset..];

        const memTable = try MemTable.init(io, alloc, head, self.compressionPool, self.decompressionPool);
        const t = try Table.fromMem(io, alloc, memTable, self.decompressionPool);
        memTables.appendAssumeCapacity(t);
    }

    const maxSize = merger.getMaxInmemoryTableSize(self.runtime.cacheSize);

    var left = try std.ArrayList(*Table).initCapacity(fbaAlloc, memTables.items.len);
    defer left.deinit(fbaAlloc);

    // TODO: consider skipping this step and directly append tables to its collection,
    // it requires another way to handle mem tables semaphore,
    // but might reduce the load on merging small tables
    while (memTables.items.len > 1) {
        try self.mergeMemTables(io, alloc, &memTables);

        for (memTables.items) |table| {
            if (table.size >= maxSize) {
                try self.addToMemTables(io, alloc, table, force);
            } else {
                left.appendAssumeCapacity(table);
            }
        }

        memTables.clearRetainingCapacity();
        std.mem.swap(std.ArrayList(*Table), &memTables, &left);
    }

    if (memTables.items.len == 1) {
        try self.addToMemTables(io, alloc, memTables.items[0], force);
    }
}

/// merges mem tables to a bigger size ones
/// requires same Allocator that's used to create them,
/// because it deinits the merged ones
fn mergeMemTables(self: *IndexRecorder, io: Io, alloc: Allocator, memTables: *std.ArrayList(*Table)) !void {
    const z = tracy.Zone.begin(.{
        .src = @src(),
        .name = "IndexRecorder.mergeMemTables",
    });
    defer z.end();

    // TODO: run merging job in parallel and benchmark whether it doesn't hurt general throughput

    var fba = std.heap.stackFallback(512, alloc);
    const fbaAlloc = fba.get();
    var mergedTables = try std.ArrayList(*Table).initCapacity(fbaAlloc, 8);
    defer mergedTables.deinit(fbaAlloc);

    var memToMerge = try std.ArrayList(*Table).initCapacity(fbaAlloc, 8);
    defer memToMerge.deinit(fbaAlloc);

    std.debug.assert(memTables.items.len != 0);
    if (memTables.items.len == 1) return;

    var left = memTables.items[0..];
    while (left.len > 0) {
        const n = merger.selectTablesToMerge(left);
        const toMerge = left[0..n];
        left = left[n..];

        try memToMerge.ensureUnusedCapacity(fbaAlloc, toMerge.len);
        for (toMerge) |table| {
            std.debug.assert(table.inner == .mem);
            memToMerge.appendAssumeCapacity(table);
        }

        // TODO: I don't need it, we already have merging from []*Table, replace it
        // or document the reasoning
        const res = try MemTable.mergeMemTables(io, alloc, memToMerge.items, self.compressionPool, self.decompressionPool);
        for (toMerge) |table| res.flushAtUs = @min(res.flushAtUs, table.inner.mem.flushAtUs);
        memToMerge.clearRetainingCapacity();

        for (toMerge) |t| t.close(io);
        const t = try Table.fromMem(io, alloc, res, self.decompressionPool);
        try mergedTables.append(fbaAlloc, t);
    }

    // TODO: make it in place overwriting instead of holding a copy on stack
    memTables.clearRetainingCapacity();
    memTables.appendSliceAssumeCapacity(mergedTables.items);
}

pub fn addToMemTables(self: *IndexRecorder, io: Io, alloc: Allocator, memTable: *Table, force: bool) !void {
    if (!force) self.failure.check() catch |err| {
        memTable.release(io);
        return err;
    };

    const z = tracy.Zone.begin(.{
        .src = @src(),
        .name = "IndexRecorder.addToMemTables",
    });
    defer z.end();

    timedWait(&self.memTablesSem, io, std.time.ns_per_s / 5) catch |err| {
        errdefer memTable.release(io);

        switch (err) {
            error.Timeout => {
                if (self.jobs.isClosed(io) and !force) {
                    try self.failure.check();
                    return error.Stopped;
                }

                try self.flushMemTables(io, alloc, true);

                // if the first sem wait couldn't free the space it times out
                // and must flush to disk as is,
                timedWait(&self.memTablesSem, io, std.time.ns_per_s * 3) catch |e| {
                    switch (e) {
                        error.Timeout => {
                            Logger.log(.warn, "index: mem tables buffer is full, flush mem table", .{});

                            const destinationTablePath = try self.diskTablePath(alloc, .disk);

                            // The incoming table owns no memory slot, so direct disk publication has no sources.
                            try self.flushMemTable(io, alloc, memTable.inner.mem, &[_]*Table{}, destinationTablePath, .disk);
                            memTable.release(io);
                        },
                        error.Canceled => return e,
                    }

                    return;
                };
            },
            error.Canceled => return err,
        }
    };

    {
        self.mxTables.lockUncancelable(io);
        defer self.mxTables.unlock(io);

        errdefer self.memTablesSem.post(io);
        errdefer memTable.release(io);

        try self.memTables.append(alloc, memTable);
    }

    self.requestTableTimer(memTable);
    try self.startMemTablesMerge(io, alloc);

    if (force) {
        self.invalidateStreamFilterCache();
    } else {
        _ = self.needInvalidate.cmpxchgStrong(false, true, .acq_rel, .acquire);
    }
}

// merge-flush
// the functions below describe merge/flush jobs
// the naming is grouped on the following levels
// 1. startX - starts an infinite (or limited) cycle of a task
// 2. runX - runs a given task that MUST be able to complete without stopped signal,
// it has a specific error handling and stopped signal

fn submitMergeTask(
    self: *IndexRecorder,
    io: Io,
    alloc: Allocator,
    run: *const fn (*IndexRecorder, Io, Allocator) void,
) !void {
    // MergeTask frees the job
    if (!self.jobs.add(io)) return;
    errdefer self.jobs.done(io);

    const t = try alloc.create(MergeTask);
    errdefer alloc.destroy(t);

    t.* = .{
        .task = .{ .callback = MergeTask.callback },
        .ctx = .{
            .recorder = self,
            .io = io,
            .alloc = alloc,
        },
        .run = run,
    };

    self.mergePool.schedule(.from(&t.task));
}

fn releaseTimerReferences(self: *IndexRecorder, io: Io) void {
    for (self.pendingTableArms.items) |table| table.release(io);
    self.pendingTableArms.clearRetainingCapacity();
    for (&self.tableTimerSlots) |*slot| {
        if (slot.table) |table| table.release(io);
        slot.table = null;
    }
}

// queues an arm request for the loop thread; safe to call from any thread.
fn requestTableTimer(self: *IndexRecorder, table: *Table) void {
    const io = self.taskCtx.io;
    if (!self.jobs.add(io)) return;
    defer self.jobs.done(io);

    if (self.timerLoop.stopping.load(.acquire)) return;
    table.retain();

    {
        TimerLoop.spinLock(&self.pendingDeadlineMx);
        defer self.pendingDeadlineMx.unlock();
        self.pendingTableArms.append(self.taskCtx.alloc, table) catch |err| {
            Logger.log(.err, "IndexRecorder: failed to queue table timer arm", .{ .err = err });
            table.release(io);
            return;
        };
    }

    self.timerLoop.notify();
}

pub fn deadlineWakeHandler(ctx: *anyopaque, loop: *xev.Loop) void {
    const self: *IndexRecorder = @ptrCast(@alignCast(ctx));
    if (self.jobs.isClosed(self.taskCtx.io)) return;

    var tableArms: std.ArrayList(*Table) = undefined;
    {
        TimerLoop.spinLock(&self.pendingDeadlineMx);
        defer self.pendingDeadlineMx.unlock();
        tableArms = self.pendingTableArms;
        self.pendingTableArms = .empty;
    }
    defer tableArms.deinit(self.taskCtx.alloc);

    for (tableArms.items) |table| self.armTableTimer(loop, table);
}

fn armTableTimer(self: *IndexRecorder, loop: *xev.Loop, table: *Table) void {
    const io = self.taskCtx.io;

    self.mxTables.lockUncancelable(io);
    const found = for (&self.tableTimerSlots) |*s| {
        if (s.table == null or s.table.?.inMerge) break s;
    } else null;
    self.mxTables.unlock(io);

    const slot = found orelse {
        Logger.log(.err, "IndexRecorder: no free table timer slot, dropping scheduled flush", .{});
        table.release(io);
        return;
    };

    if (slot.table) |stale| stale.release(io);
    slot.table = table;

    const nowUs = Io.Timestamp.now(self.taskCtx.io, .real).toMicroseconds();
    const delayMs = deltaMs(table.inner.mem.flushAtUs, nowUs);
    slot.xevTimer.reset(loop, &slot.completion, &slot.cancelCompletion, delayMs, TableTimerSlot, slot, tableTimerCallback);
}

pub fn tableTimerCallback(
    ud: ?*TableTimerSlot,
    loop: *xev.Loop,
    c: *xev.Completion,
    r: xev.Timer.RunError!void,
) xev.CallbackAction {
    const z = tracy.Zone.begin(.{
        .src = @src(),
        .name = "IndexRecorder.tableTimerCallback",
    });
    defer z.end();

    _ = r catch |err| {
        Logger.log(.err, "failed to run tableTimerCallback", .{ .err = err });
    };
    const slot = ud.?;
    const self = slot.recorder;
    const table = slot.table.?;
    const io = self.taskCtx.io;

    const nowUs = Io.Timestamp.now(io, .real).toMicroseconds();
    if (!self.jobs.isClosed(io) and table.inner.mem.flushAtUs > nowUs) {
        // Keep the timer's reference until the actual deadline, even after an early callback.
        slot.xevTimer.reset(loop, c, &slot.cancelCompletion, deltaMs(table.inner.mem.flushAtUs, nowUs), TableTimerSlot, slot, tableTimerCallback);
        return .disarm;
    }

    defer {
        table.release(io);
        slot.table = null;
    }

    if (self.jobs.isClosed(io)) return .disarm;

    self.mxTables.lockUncancelable(io);
    const shouldFlush = !table.inMerge and table.inner.mem.flushAtUs <= nowUs;
    if (shouldFlush) table.inMerge = true;
    self.mxTables.unlock(io);

    if (shouldFlush) {
        var tables = [_]*Table{table};
        self.mergeTables(io, self.taskCtx.alloc, tables[0..], true, null) catch |err| {
            self.haltAfterFailure(io, err);
            Logger.log(.err, "failed to run scheduled mem table flush", .{ .err = err });

            self.mxTables.lockUncancelable(io);
            table.inMerge = false;
            self.mxTables.unlock(io);
        };
    }

    return .disarm;
}

pub fn startDiskTablesMerge(self: *IndexRecorder, io: Io, alloc: Allocator) !void {
    try self.submitMergeTask(io, alloc, runDiskTablesMerger);
}

fn runDiskTablesMerger(self: *IndexRecorder, io: Io, alloc: Allocator) void {
    const z = tracy.Zone.begin(.{
        .src = @src(),
        .name = "IndexRecorder.runDiskTablesMerger",
    });
    defer z.end();

    self.tablesMerger(io, alloc, .disk) catch |err| {
        if (err == error.Stopped) return;

        self.haltAfterFailure(io, err);
        Logger.log(.err, "failed to run disk tables merger", .{ .err = err });
    };
}

pub fn memBlockFlusherTick(ctx: *anyopaque) void {
    const z = tracy.Zone.begin(.{
        .src = @src(),
        .name = "IndexRecorder.memBlockFlusherTick",
    });
    defer z.end();

    const tickCtx: *TaskCtx = @ptrCast(@alignCast(ctx));
    const self = tickCtx.recorder;

    if (self.jobs.isClosed(tickCtx.io)) return;

    self.flushMemEntries(tickCtx.io, tickCtx.alloc, &self.flushBlocksDestination, false) catch |err| {
        if (err == error.Stopped) return;

        self.haltAfterFailure(tickCtx.io, err);
        Logger.log(.err, "unexpected error on running mem blocks flusher", .{ .err = err });
        return;
    };
    self.flushBlocksDestination.clearRetainingCapacity();
}

pub fn cacheInvalidationTick(ctx: *anyopaque) void {
    const tickCtx: *TaskCtx = @ptrCast(@alignCast(ctx));
    const self = tickCtx.recorder;

    if (self.jobs.isClosed(tickCtx.io)) return;

    if (self.needInvalidate.cmpxchgStrong(true, false, .acq_rel, .monotonic)) |invalidate| {
        if (invalidate) self.invalidateStreamFilterCache();
    }
}

/// it's not supposed to run at the beginning in backrgound,
/// we run it only on demand
pub fn startMemTablesMerge(self: *IndexRecorder, io: Io, alloc: Allocator) !void {
    try self.submitMergeTask(io, alloc, runMemTablesMerge);
}

fn runMemTablesMerge(self: *IndexRecorder, io: Io, alloc: Allocator) void {
    const z = tracy.Zone.begin(.{
        .src = @src(),
        .name = "IndexRecorder.runMemTablesMerge",
    });
    defer z.end();

    self.tablesMerger(io, alloc, .mem) catch |err| {
        if (err == error.Stopped) return;

        self.haltAfterFailure(io, err);
        Logger.log(.err, "failed to merge mem tables", .{ .err = err });
    };
}

fn flushMemTables(self: *IndexRecorder, io: Io, alloc: Allocator, force: bool) !void {
    const nowUs = Io.Timestamp.now(io, .real).toMicroseconds();

    var toFlushBuffer: [maxMemTables]*Table = undefined;
    var toFlush = std.ArrayList(*Table).initBuffer(&toFlushBuffer);

    self.mxTables.lockUncancelable(io);
    for (self.memTables.items) |memTable| {
        if (!memTable.inMerge and (force or memTable.inner.mem.flushAtUs < nowUs)) {
            memTable.inMerge = true;
            toFlush.appendAssumeCapacity(memTable);
        }
    }
    self.mxTables.unlock(io);

    try self.flushMemTablesInChunks(io, alloc, toFlush);
}

pub fn flushMemEntries(
    self: *IndexRecorder,
    io: Io,
    alloc: Allocator,
    blocksDestination: *std.ArrayList(*MemBlock),
    force: bool,
) !void {
    const nowUs = Io.Timestamp.now(io, .real).toMicroseconds();

    self.mxBlocks.lockUncancelable(io);
    if (force or nowUs >= self.flushEntriesAtUs) {
        std.mem.swap(std.ArrayList(*MemBlock), blocksDestination, &self.blocksToFlush);
    }
    self.mxBlocks.unlock(io);

    for (self.entries.shards) |*shard| {
        try shard.collectBlocks(io, alloc, blocksDestination, nowUs, force);
    }

    if (blocksDestination.items.len > 0) try self.flushBlocksToMemTables(io, alloc, blocksDestination.items, force);
}

fn flushMemTablesInChunks(self: *IndexRecorder, io: Io, alloc: Allocator, toFlush: std.ArrayList(*Table)) !void {
    if (toFlush.items.len == 0) return;

    // TODO: consider running chunks merging in parallel
    var left = toFlush.items[0..];
    errdefer {
        self.mxTables.lockUncancelable(io);
        for (left) |table| table.inMerge = false;
        self.mxTables.unlock(io);
    }
    while (left.len > 0) {
        const n = merger.selectTablesToMerge(left);
        std.debug.assert(n > 0);

        const chunk = left[0..n];
        try self.mergeTables(io, alloc, chunk, true, null);
        left = left[n..];
    }
}

pub fn tablesMerger(
    self: *IndexRecorder,
    io: Io,
    alloc: Allocator,
    kind: TableKind,
) anyerror!void {
    const tables = switch (kind) {
        .mem => &self.memTables,
        .disk => &self.diskTables,
    };
    const sem = switch (kind) {
        .mem => &self.memMergeSem,
        .disk => &self.diskMergeSem,
    };
    var tablesToMergeBuf: [amountOfTablesToMerge]*Table = undefined;

    while (!self.jobs.isClosed(io)) {
        const maxDiskTableSize = cap.getMaxTableSize(self.runtime.getFreeDiskSpace(io));

        self.mxTables.lockUncancelable(io);
        const selectPolicy: merge.SelectionPolicy =
            if (kind == .mem and tables.items.len >= maxMemTables) .relieveMemoryPressure else .leveled;
        const window = merger.filterTablesToMerge(
            tables.items,
            &tablesToMergeBuf,
            maxDiskTableSize,
            selectPolicy,
        );
        self.mxTables.unlock(io);

        const filteredTablesToMerge = window orelse return;
        if (filteredTablesToMerge.len == 0) return;
        errdefer {
            self.mxTables.lockUncancelable(io);
            for (filteredTablesToMerge) |table| table.inMerge = false;
            self.mxTables.unlock(io);
        }

        // TODO: make sure error.Stopped is handled on the upper level
        // TODO: audit all waitUncancelable, on read path it must be only cancelable
        sem.waitUncancelable(io);
        defer sem.post(io);
        try self.mergeTables(io, alloc, filteredTablesToMerge, false, &self.jobs.closed);
    }
}

fn invalidateStreamFilterCache(self: *IndexRecorder) void {
    _ = self.indexCacheKeyVersion.fetchAdd(1, .monotonic);
}

pub fn mergeTables(
    self: *IndexRecorder,
    io: Io,
    alloc: Allocator,
    tables: []*Table,
    force: bool,
    stopped: ?*const Io.Event,
) !void {
    const z = tracy.Zone.begin(.{
        .src = @src(),
        .name = "IndexRecorder.mergeTables",
    });
    defer z.end();

    std.debug.assert(tables.len > 0);
    for (tables) |table| std.debug.assert(table.inMerge);

    const maxInmemoryTableSize = merger.getMaxInmemoryTableSize(self.runtime.cacheSize);
    const tableKind = merger.getDestinationTableKind(tables, force, maxInmemoryTableSize);

    const destinationTablePath = try self.diskTablePath(alloc, tableKind);

    if (force and tables.len == 1 and tables[0].inner == .mem) {
        const table = tables[0].inner.mem;
        try self.flushMemTable(io, alloc, table, tables, destinationTablePath, tableKind);
        return;
    }

    const openTable = tb: {
        errdefer alloc.free(destinationTablePath);

        var newMemTable: ?*MemTable = null;
        errdefer if (newMemTable) |memTable| memTable.deinit(alloc);
        const tableHeader = try self.mergeTableBlocks(io, alloc, &newMemTable, destinationTablePath, tables, tableKind, stopped);
        if (newMemTable) |memTable| {
            memTable.tableHeader = tableHeader;
        } else {
            std.debug.assert(destinationTablePath.len > 0);
            // TODO: pass table header to openining a table and use it instead of reading from a file,
            // write a test in advance to confirm it's exact same header
            defer tableHeader.deinit(alloc);
            try tableHeader.writeFile(io, destinationTablePath);

            try fs.syncPathAndParentDir(io, destinationTablePath);
        }

        break :tb try openCreatedTable(io, alloc, destinationTablePath, newMemTable, self.decompressionPool);
    };
    errdefer openTable.release(io);

    if (tableKind == .mem) {
        for (tables) |table| openTable.inner.mem.flushAtUs = @min(openTable.inner.mem.flushAtUs, table.inner.mem.flushAtUs);
    }
    try swapper.swapTables(self, io, alloc, tables, openTable, tableKind);

    if (tableKind == .mem) self.requestTableTimer(openTable);
}

fn mergeTableBlocks(
    self: *const IndexRecorder,
    io: Io,
    alloc: Allocator,
    newMemTable: *?*MemTable,
    destinationTablePath: []const u8,
    tables: []*Table,
    tableKind: TableKind,
    stopped: ?*const Io.Event,
) !TableHeader {
    var readersBuf: [amountOfTablesToMerge]*BlockReader = undefined;
    var readers = std.ArrayList(*BlockReader).initBuffer(&readersBuf);
    defer for (readers.items) |reader| reader.deinit(alloc);

    try openTableReaders(io, alloc, &readers, tables, self.decompressionPool);

    var sourceEntries: u64 = 0;
    var sourceBlocks: u64 = 0;
    for (tables) |table| {
        const header = table.tableHeader();
        sourceEntries += header.entriesCount;
        sourceBlocks += header.blocksCount;
    }

    var blockWriter: BlockWriter = blk: {
        if (tableKind == .mem) {
            const memTable = try MemTable.empty(alloc);
            newMemTable.* = memTable;
            break :blk BlockWriter.initFromMemTable(memTable, self.compressionPool);
        } else {
            // TODO: test if we can record compressed size and make caching more reliable
            const fitsInCache = sourceEntries <= maxItemsPerCachedTable(self.runtime.maxMem, self.runtime.cacheSize);
            break :blk try BlockWriter.initFromDiskTable(io, destinationTablePath, fitsInCache, self.compressionPool);
        }
    };
    defer blockWriter.deinit(alloc);

    const tableHeader = MemTable.mergeBlocks(
        io,
        alloc,
        &blockWriter,
        &readers,
        stopped,
    ) catch |err| {
        switch (err) {
            // TODO: replace Stopped to Io.Cancelable.Canceled
            error.Stopped => {
                if (destinationTablePath.len > 0) {
                    fs.deleteTreeAbsolute(io, destinationTablePath) catch |deleteErr| {
                        Logger.log(.err, "failed to delete half way merged index table after stopped", .{ .err = deleteErr });
                    };
                }
                return err;
            },
            else => {
                Logger.log(.err, "failed to merge index tables", .{
                    .destination = destinationTablePath,
                    .sourceTables = tables.len,
                    .sourceEntries = sourceEntries,
                    .sourceBlocks = sourceBlocks,
                    .err = err,
                });
                return err;
            },
        }
    };
    Logger.log(.info, "index table merge output written", .{
        .destination = destinationTablePath,
        .entries = tableHeader.entriesCount,
        .blocks = tableHeader.blocksCount,
    });

    return tableHeader;
}

// TODO: move it to config instead of computed property
fn maxItemsPerCachedTable(maxMem: u64, cacheSize: u64) u64 {
    const restMem = maxMem - cacheSize;
    // we anticipate 6 bytes per index item in compressed form
    return @max(restMem / (6 * blocksInMemTable), merge.minMemTableSize);
}

pub fn diskTablePath(self: *IndexRecorder, alloc: Allocator, kind: TableKind) ![]const u8 {
    const destinationTablePath: []u8 =
        if (kind == .disk) blk: {
            // 1 for / and 16 for 16 bytes of idx representation,
            // we can't bitcast it to [8]u8 because we need human readlable file names
            const mergeIdx = self.nextMergeIdx();

            const path = try alloc.alloc(u8, self.path.len + 1 + 16);
            errdefer alloc.free(path);

            _ = try std.fmt.bufPrint(path, "{s}/{X:0>16}", .{ self.path, mergeIdx });

            break :blk path;
        } else "";

    return destinationTablePath;
}

pub fn flushMemTable(
    self: *IndexRecorder,
    io: Io,
    alloc: Allocator,
    memTable: *MemTable,
    tables: []*Table,
    destinationTablePath: []const u8,
    tableKind: TableKind,
) !void {
    const z = tracy.Zone.begin(.{
        .src = @src(),
        .name = "IndexRecorder.flushMemTable",
    });
    defer z.end();

    const newTable = blk: {
        errdefer alloc.free(destinationTablePath);
        try memTable.storeToDisk(io, destinationTablePath);

        break :blk try openCreatedTable(io, alloc, destinationTablePath, null, self.decompressionPool);
    };
    errdefer newTable.release(io);

    try swapper.swapTables(self, io, alloc, tables, newTable, tableKind);
}

fn openTableReaders(
    io: Io,
    alloc: Allocator,
    readers: *std.ArrayList(*BlockReader),
    tables: []*Table,
    decompressionPool: *DecompressionPool,
) !void {
    for (tables) |table| {
        const reader = switch (table.inner) {
            .mem => try BlockReader.initFromMemTable(io, alloc, table, decompressionPool),
            .disk => try BlockReader.initFromDiskTable(io, alloc, table, decompressionPool),
        };
        readers.appendAssumeCapacity(reader);
    }
}

fn openCreatedTable(
    io: Io,
    alloc: Allocator,
    tablePath: []const u8,
    maybeMemTable: ?*MemTable,
    decompressionPool: *DecompressionPool,
) !*Table {
    if (maybeMemTable) |memTable| {
        memTable.flushAtUs = Consts.indexFlushIntervalUs + Io.Timestamp.now(io, .real).toMicroseconds();
        return Table.fromMem(io, alloc, memTable, decompressionPool);
    }

    return Table.open(io, alloc, tablePath, decompressionPool);
}
