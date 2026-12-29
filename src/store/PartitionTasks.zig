const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const xev = @import("xev");

const Partition = @import("../Partition.zig");
const IndexRecorder = @import("index/IndexRecorder.zig");
const DataRecorder = @import("../DataRecorder.zig");
const TimerLoop = @import("../stds/xev/TimerLoop.zig");

const PartitionTasks = @This();

// TODO: If many partitions wait on readers, benchmark this scan against notifications
// from the last reader and job completion. Measure CPU use and reclamation delay
// before replacing polling; notifications must not lose the coordinator's reference.
// Retry retirement without waiting for the next retention check.
const retirementIntervalNs = 100 * std.time.ns_per_ms;
const cacheInvalidationIntervalNs = 5 * std.time.ns_per_s;
const indexMemBlockFlushInterIntervalNs = std.time.ns_per_s;

io: Io,
timerLoop: *TimerLoop,
retiredMx: Io.Mutex = .init,
retired: ?*Partition = null,

pub fn init(io: Io, alloc: Allocator, timerLoop: *TimerLoop) !*PartitionTasks {
    const self = try alloc.create(PartitionTasks);
    errdefer alloc.destroy(self);
    self.* = .{ .io = io, .timerLoop = timerLoop };
    try timerLoop.addTimer(retirementIntervalNs, self, retirementTick);
    return self;
}

pub fn start(self: *PartitionTasks, alloc: Allocator, partition: *Partition) !void {
    if (self.timerLoop.stopping.load(.acquire)) return;

    // TODO: audit the recorders don't run any task when no data ingestion is expected,
    // yesterday partition is in the loop, but doesn't run anything

    try startRecorder(self.io, alloc, partition.index.recorder);
    try startRecorder(self.io, alloc, partition.data);
    const tasks = registrations(partition.index.recorder) ++ registrations(partition.data);
    try self.timerLoop.register(&tasks);
}

pub fn stopPartition(self: *PartitionTasks, partition: *Partition) void {
    partition.index.recorder.halt(self.io);
    partition.data.halt(self.io);
    stopRecorder(self.io, partition.index.recorder);
    stopRecorder(self.io, partition.data);
}

pub fn retire(self: *PartitionTasks, partition: *Partition) void {
    self.retiredMx.lockUncancelable(self.io);
    defer self.retiredMx.unlock(self.io);
    partition.nextEvicted = self.retired;
    self.retired = partition;
}

/// Collects retired partitions after the caller has stopped and joined the timer loop.
pub fn collectStopped(self: *PartitionTasks) void {
    std.debug.assert(self.timerLoop.isStopped());
    self.collect(true);
}

/// Releases the scheduler after the timer loop and store operations have stopped.
pub fn deinit(self: *PartitionTasks, alloc: Allocator) void {
    self.collectStopped();
    std.debug.assert(self.retired == null);
    alloc.destroy(self);
}

fn retirementTick(ctx: *anyopaque) void {
    const self: *PartitionTasks = @ptrCast(@alignCast(ctx));
    self.collect(false);
}

fn collect(self: *PartitionTasks, stopped: bool) void {
    self.retiredMx.lockUncancelable(self.io);
    defer self.retiredMx.unlock(self.io);

    var link = &self.retired;
    while (link.*) |partition| {
        // Keep ownership until readers finish, so a reader cannot destroy timer userdata.
        if (partition.refCounter.load(.acquire) != 1) {
            link = &partition.nextEvicted;
            continue;
        }

        if (stopped) {
            self.stopPartition(partition);
        } else if (!self.pollStop(partition)) {
            link = &partition.nextEvicted;
            continue;
        }

        link.* = partition.nextEvicted;
        partition.nextEvicted = null;
        // TODO: Benchmark timer delays during bulk eviction on slow storage. Transfer
        // ready partitions to a cleanup executor instead of flushing and deleting on
        // the loop thread. Run cleanup outside retiredMx. Keep ownership on submission
        // failure, and join cleanup before the store frees paths and shared resources.
        partition.release(self.io);
    }
}

// TODO: Before adding another background owner, share the stop protocol with
// stop(): close all owners, finish publishers, then detach callbacks. Keep the
// blocking and polling paths consistent. Test both with a publisher still running.
fn pollStop(self: *PartitionTasks, partition: *Partition) bool {
    const index = partition.index.recorder;
    const data = partition.data;
    index.halt(self.io);
    data.halt(self.io);
    if (!jobsFinished(self.io, index) or !jobsFinished(self.io, data)) return false;

    const indexDetached = self.timerLoop.pollDetach(index, &index.taskCtx, CancelTimers(*IndexRecorder).run);
    const dataDetached = self.timerLoop.pollDetach(data, &data.taskCtx, CancelTimers(*DataRecorder).run);
    return indexDetached and dataDetached;
}

// TODO: Add a locked Countdown.isIdle() query so changes to job accounting do
// not require this coordinator to know its mutex and counter representation.
fn jobsFinished(io: Io, recorder: anytype) bool {
    recorder.jobs.mx.lockUncancelable(io);
    defer recorder.jobs.mx.unlock(io);
    return recorder.jobs.pending == 0;
}

pub fn startRecorder(io: Io, alloc: Allocator, recorder: anytype) !void {
    // disk tables merge task is different,
    // it doesn't run infinitely, but runs a few merge cycles to process left overs
    // from the previous launches
    for (0..recorder.concurrency) |_| try recorder.startDiskTablesMerge(io, alloc);
}

pub fn registrations(recorder: anytype) Registrations(@TypeOf(recorder)) {
    if (@TypeOf(recorder) == *DataRecorder) {
        return .{.{ .wake = .{ .ctx = recorder, .cb = DataRecorder.deadlineWakeHandler } }};
    }
    return .{
        .{ .wake = .{ .ctx = recorder, .cb = IndexRecorder.deadlineWakeHandler } },
        .{ .timer = .{ .intervalNs = indexMemBlockFlushInterIntervalNs, .ctx = &recorder.taskCtx, .tick = IndexRecorder.memBlockFlusherTick } },
        .{ .timer = .{ .intervalNs = cacheInvalidationIntervalNs, .ctx = &recorder.taskCtx, .tick = IndexRecorder.cacheInvalidationTick } },
    };
}

fn Registrations(comptime Recorder: type) type {
    std.debug.assert(Recorder == *DataRecorder or Recorder == *IndexRecorder);
    return [if (Recorder == *DataRecorder) 1 else 3]TimerLoop.Registration;
}

pub fn stopRecorder(io: Io, recorder: anytype) void {
    recorder.halt(io);
    recorder.jobs.wait(io);
    recorder.timerLoop.detach(io, recorder, &recorder.taskCtx, CancelTimers(@TypeOf(recorder)).run);
    recorder.drain(io);
}

// TODO: Before adding another recorder timer type, move timer cancellation into
// each recorder. Keep timer storage and its cancellation together so a new timer
// cannot be omitted here. Test that all completions are dead before destruction.
fn CancelTimers(comptime Recorder: type) type {
    return struct {
        fn run(ctx: *anyopaque, loop: *xev.Loop) bool {
            const recorder: Recorder = @ptrCast(@alignCast(ctx));
            var drained = true;
            if (Recorder == *DataRecorder) {
                for (recorder.shards) |*shard| {
                    if (!TimerLoop.cancelTimer(loop, shard.xevTimer, &shard.timerC, &shard.timerCancelC)) drained = false;
                }
            }
            for (&recorder.tableTimerSlots) |*slot| {
                if (!TimerLoop.cancelTimer(loop, slot.xevTimer, &slot.completion, &slot.cancelCompletion)) drained = false;
            }
            return drained;
        }
    };
}
