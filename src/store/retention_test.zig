const std = @import("std");
const Io = std.Io;
const testing = std.testing;
const xev = @import("xev");

const Store = @import("../Store.zig");
const Partition = @import("../Partition.zig");
const Layout = @import("../Layout.zig");
const Conf = @import("../Conf.zig");
const Runtime = @import("../Runtime.zig");
const Line = @import("lines.zig").Line;
const Field = @import("lines.zig").Field;

// A single merge worker makes queued-job retirement deterministic.
const Blocker = struct {
    task: xev.ThreadPool.Task = .{ .callback = run },
    entered: Io.Event = .unset,
    release: Io.Event = .unset,
    finished: Io.Event = .unset,

    fn run(task: *xev.ThreadPool.Task) void {
        const self: *Blocker = @fieldParentPtr("task", task);
        self.entered.set(testing.io);
        self.release.waitUncancelable(testing.io);
        self.finished.set(testing.io);
    }
};

const DeleteGate = struct {
    var active: ?*DeleteGate = null;

    key: []const u8 = "",
    entered: Io.Event = .unset,
    release: Io.Event = .unset,

    fn deleteDir(userdata: ?*anyopaque, dir: Io.Dir, path: []const u8) Io.Dir.DeleteDirError!void {
        const self = active.?;
        if (std.mem.eql(u8, path, self.key)) {
            self.entered.set(testing.io);
            self.release.waitUncancelable(testing.io);
        }
        return testing.io.vtable.dirDeleteDir(userdata, dir, path);
    }
};

const Probe = struct {
    store: *Store,
    deletion: *DeleteGate,
    cleanupResponsive: Io.Event = .unset,
    partition: *Partition,
    expectDeadline: bool,
    stopped: Io.Event = .unset,

    fn tick(ctx: *anyopaque) void {
        const self: *Probe = @ptrCast(@alignCast(ctx));
        if (self.deletion.entered.isSet()) self.cleanupResponsive.set(testing.io);
        if (self.stopped.isSet()) return;
        if (self.expectDeadline) {
            // Wait for the loop to arm the shard timer before retirement cancels it.
            if (self.partition.data.shards[0].timerC.state() == .dead) return;
            self.expectDeadline = false;
        }
        self.store.evictPartitions(testing.io);
        if (self.partition.index.recorder.jobs.isClosed(testing.io) and self.partition.data.jobs.isClosed(testing.io)) {
            self.stopped.set(testing.io);
        }
    }
};

test "partition retention cleanup keeps the timer loop and partition lock available" {
    const f = struct {
        fn check(bufferedData: bool) !void {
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
            var deletion: DeleteGate = .{};
            DeleteGate.active = &deletion;
            defer DeleteGate.active = null;
            var vtable = io.vtable.*;
            vtable.dirDeleteDir = DeleteGate.deleteDir;
            const cleanupIo: Io = .{ .userdata = io.userdata, .vtable = &vtable };
            var store = try Store.init(io, alloc, &conf, runtime, layout);
            defer store.deinit(io, alloc);
            defer deletion.release.set(io);
            const now: u64 = @intCast(Io.Timestamp.now(io, .real).nanoseconds);
            const currentDay: u32 = @intCast(now / std.time.ns_per_day);
            try store.ensurePartition(io, alloc, currentDay);
            const minDay: u32 = @intCast((now - conf.app.storeRetentionNs()) / std.time.ns_per_day);
            try store.ensurePartition(io, alloc, minDay);
            const expired = store.lruPartition.?;
            deletion.key = expired.key;
            const expiredPath = try alloc.dupe(u8, expired.path);
            defer alloc.free(expiredPath);
            if (bufferedData) {
                var fields = [_]Field{.{ .key = "message", .value = "expired" }};
                const lines = [_]Line{.{ .timestampNs = 1, .fields = .view(&fields) }};
                try expired.data.addLines(io, alloc, &lines, .{ .tenantID = 1, .id = 1 });
            }
            expired.index.recorder.jobs.wait(io);
            expired.data.jobs.wait(io);
            var blocker: Blocker = .{};
            store.threadPool.schedule(.from(&blocker.task));
            blocker.entered.waitUncancelable(io);
            defer {
                blocker.release.set(io);
                blocker.finished.waitUncancelable(io);
            }
            try expired.index.recorder.startDiskTablesMerge(io, alloc);
            try expired.data.startDiskTablesMerge(io, alloc);
            var probe: Probe = .{ .store = &store, .deletion = &deletion, .partition = expired, .expectDeadline = bufferedData };
            defer probe.stopped.set(io);
            try store.start(cleanupIo, alloc);
            conf.app.storeRetentionDays -= 1;
            try store.timerLoop.addTimer(std.time.ns_per_ms, &probe, Probe.tick);
            try probe.stopped.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
            try Io.Dir.accessAbsolute(io, expiredPath, .{});
            blocker.release.set(io);
            try deletion.entered.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
            // File removal must not hold the timer thread or partition lock.
            try probe.cleanupResponsive.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
            try testing.expect(store.partitionsMx.tryLock());
            store.partitionsMx.unlock(io);
            deletion.release.set(io);
            try waitRemoved(io, expiredPath);
            store.partitionsMx.lockUncancelable(io);
            defer store.partitionsMx.unlock(io);
            try testing.expectEqual(1, store.partitions.items.len);
            try testing.expectEqual(currentDay, store.partitions.items[0].day);
        }
    }.check;
    try f(false);
    try f(true);
}

fn waitRemoved(io: Io, path: []const u8) !void {
    // Bound the wait so a failed retirement reports an error instead of hanging the test.
    for (0..500) |_| {
        Io.Dir.accessAbsolute(io, path, .{}) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        try Io.sleep(io, .fromMilliseconds(10), .awake);
    }
    return error.PartitionRetirementTimeout;
}
