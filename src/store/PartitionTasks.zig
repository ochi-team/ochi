const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;

const Partition = @import("../Partition.zig");
const TimerLoop = @import("../stds/xev/TimerLoop.zig");

const PartitionTasks = @This();

// TODO: If many partitions wait on readers, benchmark this scan against notifications
// from the last reader and job completion. Measure CPU use and reclamation delay
// before replacing polling; notifications must not lose the coordinator's reference.
// Retry retirement without waiting for the next retention check.
const retirementIntervalNs = 5 * std.time.ns_per_s;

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

    try partition.index.recorder.startRecorder(self.io, alloc);
    try partition.data.startRecorder(self.io, alloc);
    const tasks = partition.index.recorder.registrations() ++ partition.data.registrations();
    try self.timerLoop.register(&tasks);
}

pub fn stopPartition(self: *PartitionTasks, partition: *Partition) void {
    partition.index.recorder.drain(self.io);
    partition.data.drain(self.io);
}

// retire is a scheduled release of a partition.
// it polls til the it has refCounter == 1,
// then stops the tasks (recorders) and releases partition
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

pub fn retirementTick(ctx: *anyopaque) void {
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
            // shutdown branch
            self.stopPartition(partition);
        } else if (!self.pollStop(partition)) {
            // polled a partition for eviction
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

fn pollStop(self: *PartitionTasks, partition: *Partition) bool {
    const index = partition.index.recorder;
    const data = partition.data;
    index.halt(self.io);
    data.halt(self.io);
    const indexDrained = index.pollDrain(self.io);
    const dataDrained = data.pollDrain(self.io);
    return indexDrained and dataDrained;
}
