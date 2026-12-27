const std = @import("std");

const TimerLoop = @import("TimerLoop.zig");
const xev = @import("xev");
const Countdown = @import("../Countdown.zig");

const testing = std.testing;

test "TimerLoop retirement waits for jobs, cancels callbacks, and cleans outside the driver" {
    const Owner = struct {
        io: std.Io,
        loop: *TimerLoop,
        jobs: Countdown = .{},
        timer: xev.Timer,
        completion: xev.Completion = .{},
        cancellation: xev.Completion = .{},
        owners: [1]TimerLoop.Owner = undefined,
        retirement: TimerLoop.Retirement = undefined,
        queued: std.Io.Event = .unset,
        cleaned: std.Io.Event = .unset,
        driverThread: ?std.Thread.Id = null,
        cleanupThread: ?std.Thread.Id = null,
        callbacksDead: bool = false,
        cleanupCount: usize = 0,

        fn tick(ctx: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (self.jobs.isClosed(self.io)) return;
            self.driverThread = std.Thread.getCurrentId();
            self.timer.run(&self.loop.loop, &self.completion, std.time.ms_per_hour, @This(), self, deadline);
            self.loop.retire(self.io, &self.retirement);
            self.queued.set(self.io);
        }

        fn wake(ctx: *anyopaque, _: *xev.Loop) void {
            tick(ctx);
        }

        fn deadline(_: ?*@This(), _: *xev.Loop, _: *xev.Completion, result: xev.Timer.RunError!void) xev.CallbackAction {
            std.debug.assert(result == error.Canceled);
            return .disarm;
        }

        fn cancel(ctx: *anyopaque, loop: *xev.Loop) bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return TimerLoop.cancelTimer(loop, self.timer, &self.completion, &self.cancellation);
        }

        fn cleanup(ctx: *anyopaque, io: std.Io) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.loop.drainOwner(io, self.owners[0]);
            self.cleanupThread = std.Thread.getCurrentId();
            self.callbacksDead = self.completion.state() == .dead and self.cancellation.state() == .dead;
            self.cleanupCount += 1;
            self.cleaned.set(io);
        }

        fn run(fromWake: bool, stopWithPendingJob: bool) !void {
            const alloc = testing.allocator;
            const io = testing.io;
            const loop = try TimerLoop.init(alloc);
            defer loop.deinit();
            var owner: @This() = .{ .io = io, .loop = loop, .timer = try xev.Timer.init() };
            owner.owners = .{.{ .ctx = &owner, .periodicCtx = &owner, .jobs = &owner.jobs, .cancel = cancel }};
            owner.retirement = .{ .ctx = &owner, .owners = &owner.owners, .cleanup = cleanup };
            try testing.expect(owner.jobs.add(io));
            // Release the admitted job before teardown even if an assertion fails.
            defer {
                if (!owner.jobs.isIdle(io)) owner.jobs.done(io);
                loop.finishRetirements(io);
            }
            if (fromWake) {
                try loop.addWakeHandler(&owner, wake);
            } else {
                try loop.addTimer(std.time.ns_per_ms, &owner, tick);
            }
            try loop.start();
            loop.notify();
            const timeout: std.Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } };
            try owner.queued.waitTimeout(io, timeout);
            try testing.expect(!owner.jobs.add(io));
            try testing.expect(!owner.cleaned.isSet());
            const Survivor = struct {
                io: std.Io,
                called: std.Io.Event = .unset,
                fn tick(ctx: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(ctx));
                    self.called.set(self.io);
                }
            };
            var survivor: Survivor = .{ .io = io };
            try loop.addTimer(std.time.ns_per_ms, &survivor, Survivor.tick);
            try survivor.called.waitTimeout(io, timeout);
            if (stopWithPendingJob) {
                loop.stop();
                loop.join();
            }
            owner.jobs.done(io);
            if (stopWithPendingJob) {
                loop.finishRetirements(io);
            } else {
                try owner.cleaned.waitTimeout(io, timeout);
                try testing.expect(owner.callbacksDead);
                try testing.expect(owner.driverThread.? != owner.cleanupThread.?);
            }
            loop.finishRetirements(io);
            try testing.expectEqual(1, owner.cleanupCount);
        }
    };
    try Owner.run(false, false);
    try Owner.run(true, false);
    try Owner.run(false, true);
    try Owner.run(true, true);
}

test "TimerLoop retirement keeps cleanup queued when the executor is full" {
    const Owner = struct {
        jobs: Countdown = .{},
        polled: std.Io.Event = .unset,
        io: std.Io,
        cleanups: usize = 0,

        fn cancel(ctx: *anyopaque, _: *xev.Loop) bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.polled.set(self.io);
            return true;
        }

        fn cleanup(ctx: *anyopaque, _: std.Io) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.cleanups += 1;
        }

        fn run(started: bool) !void {
            const alloc = testing.allocator;
            var threaded = std.Io.Threaded.init(alloc, .{ .concurrent_limit = .nothing });
            defer threaded.deinit();
            const io = threaded.io();
            const loop = try TimerLoop.init(alloc);
            defer loop.deinit();
            var owner: @This() = .{ .io = io };
            const owners = [_]TimerLoop.Owner{.{ .ctx = &owner, .periodicCtx = &owner, .jobs = &owner.jobs, .cancel = cancel }};
            var retirement: TimerLoop.Retirement = .{ .ctx = &owner, .owners = &owners, .cleanup = cleanup };
            defer loop.finishRetirements(io);
            if (started) try loop.start();
            loop.retire(io, &retirement);
            if (started) {
                try owner.polled.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
                TimerLoop.spinLock(&loop.pendingMx);
                const state = retirement.state;
                const cleanups = owner.cleanups;
                loop.pendingMx.unlock();
                try testing.expectEqual(.queued, state);
                try testing.expectEqual(0, cleanups);
            }
            loop.finishRetirements(io);
            try testing.expectEqual(1, owner.cleanups);
        }
    };
    try Owner.run(false);
    try Owner.run(true);
}

test "TimerLoop retirement cleanup can free its request and owner" {
    const Observer = struct {
        remaining: std.atomic.Value(usize),
        done: std.Io.Event = .unset,
    };
    const Owner = struct {
        alloc: std.mem.Allocator,
        observer: *Observer,
        retirement: TimerLoop.Retirement = undefined,

        fn cleanup(ctx: *anyopaque, io: std.Io) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const observer = self.observer;
            self.alloc.destroy(self);
            if (observer.remaining.fetchSub(1, .acq_rel) == 1) observer.done.set(io);
        }

        fn run(startFirst: bool, count: usize) !void {
            const alloc = testing.allocator;
            const io = testing.io;
            const loop = try TimerLoop.init(alloc);
            defer loop.deinit();
            var observer: Observer = .{ .remaining = .init(count) };
            defer loop.finishRetirements(io);
            if (startFirst) try loop.start();
            for (0..count) |_| {
                const owner = try alloc.create(@This());
                owner.* = .{ .alloc = alloc, .observer = &observer };
                owner.retirement = .{ .ctx = owner, .owners = &.{}, .cleanup = cleanup };
                loop.retire(io, &owner.retirement);
            }
            if (!startFirst) try loop.start();
            loop.notify();
            try observer.done.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
            loop.finishRetirements(io);
            try testing.expectEqual(0, observer.remaining.load(.acquire));
        }
    };
    try Owner.run(false, 1);
    try Owner.run(false, 17);
    try Owner.run(true, 1);
    try Owner.run(true, 17);
}

test "shutdown TimerLoop driver exit closes admission even without an explicit stop request" {
    const alloc = testing.allocator;
    const loop = try TimerLoop.init(alloc);
    defer loop.deinit();
    const Owner = struct {
        fn wake(_: *anyopaque, driver: *xev.Loop) void {
            driver.stop();
        }
    };
    var ctx: u8 = 0;
    try loop.addWakeHandler(&ctx, Owner.wake);
    try loop.start();
    loop.notify();
    loop.join();
    try testing.expectError(error.Stopped, loop.addWakeHandler(&ctx, Owner.wake));
    try testing.expectError(error.Stopped, loop.start());
}

test "shutdown TimerLoop closes registration and cannot restart" {
    const f = struct {
        fn tick(_: *anyopaque) void {}
        fn wake(_: *anyopaque, _: *xev.Loop) void {}
        fn run(started: bool) !void {
            const alloc = testing.allocator;
            const loop = try TimerLoop.init(alloc);
            defer loop.deinit();
            if (started) try loop.start();
            loop.stop();
            loop.stop();
            loop.join();
            loop.join();
            var ctx: u8 = 0;
            try testing.expectError(error.Stopped, loop.addTimer(1, &ctx, tick));
            try testing.expectError(error.Stopped, loop.addWakeHandler(&ctx, wake));
            try testing.expectError(error.Stopped, loop.start());
            loop.notify();
        }
    }.run;
    try f(false);
    try f(true);
}

test "shutdown TimerLoop detaches wake handlers and embedded deadlines while other owners run" {
    const Owner = struct {
        io: std.Io,
        armed: std.Io.Event = .unset,
        timer: xev.Timer,
        completion: xev.Completion = .{},
        cancelCompletion: xev.Completion = .{},
        armedOnce: bool = false,

        fn wake(ctx: *anyopaque, loop: *xev.Loop) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (self.armedOnce) return;
            self.armedOnce = true;
            // Keep the deadline armed until detach cancels it, independent of machine speed.
            self.timer.run(loop, &self.completion, std.time.ms_per_hour, @This(), self, callback);
            self.armed.set(self.io);
        }

        fn callback(_: ?*@This(), _: *xev.Loop, _: *xev.Completion, result: xev.Timer.RunError!void) xev.CallbackAction {
            std.debug.assert(result == error.Canceled);
            return .disarm;
        }

        fn drain(ctx: *anyopaque, loop: *xev.Loop) bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return TimerLoop.cancelTimer(loop, self.timer, &self.completion, &self.cancelCompletion);
        }

        fn run(startFirst: bool) !void {
            const alloc = testing.allocator;
            const io = testing.io;
            const loop = try TimerLoop.init(alloc);
            defer loop.deinit();
            const owner = try alloc.create(@This());
            owner.* = .{ .io = io, .timer = try xev.Timer.init() };
            if (startFirst) try loop.start();
            try loop.addWakeHandler(owner, wake);
            if (!startFirst) try loop.start();
            loop.notify();
            owner.armed.waitUncancelable(io);
            loop.detach(io, owner, owner, drain);
            try testing.expectEqualDeep(.{ xev.CompletionState.dead, xev.CompletionState.dead }, .{ owner.completion.state(), owner.cancelCompletion.state() });
            alloc.destroy(owner);

            const Survivor = struct {
                io: std.Io,
                called: std.Io.Event = .unset,
                fn wake(ctx: *anyopaque, _: *xev.Loop) void {
                    const self: *@This() = @ptrCast(@alignCast(ctx));
                    self.called.set(self.io);
                }
                fn drain(_: *anyopaque, _: *xev.Loop) bool {
                    return true;
                }
            };
            var survivor: Survivor = .{ .io = io };
            try loop.addWakeHandler(&survivor, Survivor.wake);
            loop.notify();
            survivor.called.waitUncancelable(io);
            loop.detach(io, &survivor, &survivor, Survivor.drain);
        }
    };
    try Owner.run(false);
    try Owner.run(true);
}

test "shutdown TimerLoop detach waits for an executing callback with live or stopping driver" {
    const Owner = struct {
        io: std.Io,
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,
        detached: std.Io.Event = .unset,

        fn tick(ctx: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.entered.set(self.io);
            self.release.waitUncancelable(self.io);
        }
        fn drain(_: *anyopaque, _: *xev.Loop) bool {
            return true;
        }
        fn detach(self: *@This(), loop: *TimerLoop) void {
            loop.detach(self.io, self, self, drain);
            self.detached.set(self.io);
        }

        fn run(stop: bool) !void {
            const alloc = testing.allocator;
            const io = testing.io;
            const loop = try TimerLoop.init(alloc);
            defer {
                loop.stop();
                loop.join();
                loop.deinit();
            }

            var owner: @This() = .{ .io = io };
            defer owner.release.set(io);

            try loop.addTimer(std.time.ns_per_ms, &owner, tick);
            try loop.start();

            owner.entered.waitUncancelable(io);
            var detaching = try io.concurrent(detach, .{ &owner, loop });
            defer {
                owner.release.set(io);
                detaching.await(io);
            }

            // queued detach proves the other task reached the barrier while tick is blocked
            while (true) {
                TimerLoop.spinLock(&loop.pendingMx);
                const queued = loop.detaching != null;
                loop.pendingMx.unlock();
                if (queued or owner.detached.isSet()) break;
                std.atomic.spinLoopHint();
            }

            try testing.expect(!owner.detached.isSet());
            if (stop) loop.stop();
            try testing.expect(!owner.detached.isSet());
            owner.release.set(io);
            detaching.await(io);
            try testing.expect(owner.detached.isSet());
        }
    };
    try Owner.run(false);
    try Owner.run(true);
}

test "TimerLoop arms admitted timers without allocating on the driver thread" {
    const Owner = struct {
        io: std.Io,
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,
        armed: std.Io.Event = .unset,

        fn block(ctx: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.entered.set(self.io);
            self.release.waitUncancelable(self.io);
        }
        fn tick(_: *anyopaque) void {}
        fn wake(ctx: *anyopaque, _: *xev.Loop) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.armed.set(self.io);
        }

        fn run(batch: bool, count: usize) !void {
            const alloc = testing.allocator;
            const io = testing.io;
            var failing = testing.FailingAllocator.init(alloc, .{});
            const loop = try TimerLoop.init(failing.allocator());
            defer loop.deinit();
            var owner: @This() = .{ .io = io };
            defer owner.release.set(io);
            try loop.addWakeHandler(&owner, wake);
            try loop.addTimer(std.time.ns_per_ms, &owner, block);
            try loop.start();
            owner.entered.waitUncancelable(io);
            {
                TimerLoop.spinLock(&loop.pendingMx);
                defer loop.pendingMx.unlock();
                // Force the next accepted timers to require growth of the armed-entry list.
                try loop.entries.shrinkAndFreePrecise(failing.allocator(), loop.entries.items.len);
            }

            if (batch) {
                var registrations: [32]TimerLoop.Registration = undefined;
                for (registrations[0..count]) |*registration| {
                    registration.* = .{ .timer = .{ .intervalNs = std.time.ns_per_hour, .ctx = &owner, .tick = tick } };
                }
                try loop.register(registrations[0..count]);
            } else {
                for (0..count) |_| try loop.addTimer(std.time.ns_per_hour, &owner, tick);
            }
            {
                TimerLoop.spinLock(&loop.pendingMx);
                defer loop.pendingMx.unlock();
                try testing.expect(loop.entries.capacity >= loop.entries.items.len + loop.pendingEntries.items.len);
            }
            const allocations = failing.alloc_index;
            failing.fail_index = allocations;
            owner.release.set(io);
            owner.armed.waitUncancelable(io);
            loop.stop();
            loop.join();
            failing.fail_index = std.math.maxInt(usize);

            const State = struct { timers: usize, pending: usize, allocations: usize, allocationFailed: bool };
            try testing.expectEqualDeep(State{
                .timers = count + 1,
                .pending = 0,
                .allocations = allocations,
                .allocationFailed = false,
            }, State{
                .timers = loop.entries.items.len,
                .pending = loop.pendingEntries.items.len,
                .allocations = failing.alloc_index,
                .allocationFailed = failing.has_induced_failure,
            });
        }
    };
    try Owner.run(false, 1);
    try Owner.run(false, 3);
    try Owner.run(false, 17);
    try Owner.run(true, 1);
    try Owner.run(true, 3);
    try Owner.run(true, 17);
}

test "shutdown TimerLoop registration batch is atomic on allocation failure" {
    const Owner = struct {
        fn tick(_: *anyopaque) void {}
        fn wake(_: *anyopaque, _: *xev.Loop) void {}
        fn drain(_: *anyopaque, _: *xev.Loop) bool {
            return true;
        }
        fn run(failOffset: usize) !void {
            const alloc = testing.allocator;
            const io = testing.io;
            var failing = testing.FailingAllocator.init(alloc, .{});
            const loop = try TimerLoop.init(failing.allocator());
            defer loop.deinit();
            try loop.start();
            var owner: u8 = 0;
            // Exceed the pool's initial 32 entries to exercise pool growth rollback too.
            var registrations: [257]TimerLoop.Registration = undefined;
            registrations[0] = .{ .wake = .{ .ctx = &owner, .cb = wake } };
            for (registrations[1..]) |*registration| {
                registration.* = .{ .timer = .{ .intervalNs = std.time.ns_per_hour, .ctx = &owner, .tick = tick } };
            }
            failing.fail_index = failing.alloc_index + failOffset;
            try testing.expectError(error.OutOfMemory, loop.register(&registrations));
            failing.fail_index = std.math.maxInt(usize);
            TimerLoop.spinLock(&loop.pendingMx);
            const State = struct { timers: usize, wakes: usize };
            const state: State = .{
                .timers = loop.entries.items.len + loop.pendingEntries.items.len,
                .wakes = loop.wakeHandlers.items.len,
            };
            loop.pendingMx.unlock();
            try testing.expectEqualDeep(State{ .timers = 0, .wakes = 0 }, state);
            try loop.register(&registrations);
            loop.detach(io, &owner, &owner, drain);
        }
    };
    try Owner.run(0);
    try Owner.run(1);
    try Owner.run(2);
    try Owner.run(3);
    try Owner.run(4);
}

test "shutdown TimerLoop reclaims detached periodic registrations" {
    const Owner = struct {
        fn tick(_: *anyopaque) void {}
        fn drain(_: *anyopaque, _: *xev.Loop) bool {
            return true;
        }
        fn run(started: bool) !void {
            const alloc = testing.allocator;
            const io = testing.io;
            const loop = try TimerLoop.init(alloc);
            defer loop.deinit();
            if (started) try loop.start();
            var owner: u8 = 0;
            for (0..4) |_| {
                // A long deadline proves detach reclaims registrations without waiting for expiry.
                try loop.addTimer(std.time.ns_per_hour, &owner, tick);
                loop.detach(io, &owner, &owner, drain);
                TimerLoop.spinLock(&loop.pendingMx);
                const remaining = loop.entries.items.len + loop.pendingEntries.items.len;
                loop.pendingMx.unlock();
                try testing.expectEqual(0, remaining);
            }
        }
    };
    try Owner.run(false);
    try Owner.run(true);
}

test "TimerLoop fires a repeating timer and stops cleanly" {
    const alloc = testing.allocator;
    const io = testing.io;

    const loop = try TimerLoop.init(alloc);
    defer loop.deinit();

    var counter: usize = 0;
    const tick = struct {
        fn run(ctx: *anyopaque) void {
            const c: *usize = @ptrCast(@alignCast(ctx));
            c.* += 1;
        }
    }.run;

    try loop.addTimer(5 * std.time.ns_per_ms, &counter, tick);
    try loop.start();

    try std.Io.sleep(io, .fromMilliseconds(50), .real);

    loop.stop();
    loop.join();

    try testing.expect(counter > 0);
}

test "TimerLoop arms timers added after start, shared across multiple owners" {
    const alloc = testing.allocator;
    const io = testing.io;

    const loop = try TimerLoop.init(alloc);
    defer loop.deinit();

    var counterA: usize = 0;
    var counterB: usize = 0;
    const tick = struct {
        fn run(ctx: *anyopaque) void {
            const c: *usize = @ptrCast(@alignCast(ctx));
            c.* += 1;
        }
    }.run;

    try loop.addTimer(5 * std.time.ns_per_ms, &counterA, tick);
    try loop.start();
    // start() must be idempotent: recorders sharing the loop all call it
    try loop.start();

    // registered after the loop is already running, simulating a partition
    // opened later on top of a Store-owned shared TimerLoop
    try loop.addTimer(5 * std.time.ns_per_ms, &counterB, tick);

    try std.Io.sleep(io, .fromMilliseconds(50), .real);

    loop.stop();
    loop.join();

    try testing.expect(counterA > 0);
    try testing.expect(counterB > 0);
}
