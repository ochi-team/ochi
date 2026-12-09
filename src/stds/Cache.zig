const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const Mutex = std.Io.Mutex;

const tracy = @import("tracy");
const m = @import("metrics");

pub const Opts = struct {
    meter: MeterOpt,
};

pub const MeterOpt = struct {
    name: []const u8,
};

const HitRateMeter = m.Counter(u32);
const MissRateMeter = m.Counter(u32);

// TODO: make it pointerless, makes no sense allocate every node on heap
// TODO: redesign the cache, it feels Node is too large to hold especially for small key
// as 64 bytes it's doubling the size
// TODO: try a simple TTL cache if it consumes much less memory and gives enough miss/total ratio
// TODO: define several comptime buckets up to cpus count to reduce lock contention
// TODO: profile lock contention, apply seq lock, rcu or brlock, or even spin lock or lock free
// TODO: make a mechanic to clean on closing a table/partition
// TODO: memory pool is not thred safe, if we have extensive usage of it worth implementing
// TODO: consider hazard pointers instead of ref counter since it has hgh contention access
// a lock free pool, using lock cloe by is also not safe
pub fn Cache(comptime V: type) type {
    return struct {
        const Self = @This();

        const ListKind = enum { active, shadow };

        const Node = struct {
            key: []const u8,
            value: V,
            refCounter: std.atomic.Value(u32) = .init(1),
            list: ListKind,
            prev: ?*@This() = null,
            next: ?*@This() = null,

            fn retain(self: *@This()) void {
                _ = self.refCounter.fetchAdd(1, .monotonic);
            }

            fn release(
                self: *@This(),
                alloc: Allocator,
                nodesPool: *std.heap.MemoryPool(Node),
                io: Io,
                mx: *std.Io.Mutex,
            ) void {
                const prev = self.refCounter.fetchSub(1, .acq_rel);
                std.debug.assert(prev > 0);

                if (prev != 1) return;

                if (V != void) self.value.deinit(alloc);
                mx.lockUncancelable(io);
                nodesPool.destroy(self);
                mx.unlock(io);
            }
        };

        pub const Pinned = struct {
            node: *Node,
            alloc: Allocator,
            pool: *std.heap.MemoryPool(Node),
            io: Io,
            mx: *std.Io.Mutex,

            pub fn release(self: *const Pinned) void {
                self.node.release(self.alloc, self.pool, self.io, self.mx);
            }

            pub fn value(self: *const Pinned) V {
                return self.node.value;
            }
        };

        map: std.StringHashMap(*Node),
        alloc: Allocator,
        io: Io,
        nodesPool: std.heap.MemoryPool(Node),
        poolMx: Mutex = .init,
        mx: Mutex = .init,
        activeHead: ?*Node = null,
        activeTail: ?*Node = null,
        shadowHead: ?*Node = null,
        shadowTail: ?*Node = null,

        hitRate: HitRateMeter,
        missRate: MissRateMeter,

        pub const GetOrElseRes = struct {
            value: V,
            elseHit: bool,
        };
        pub const GetOrElsePinnedRes = struct {
            pinned: Pinned,
            elseHit: bool,
        };
        pub const Entry = struct {
            key: []const u8,
            value: V,
        };

        pub fn init(io: Io, alloc: Allocator, comptime opts: Opts) !*Self {
            const map = std.StringHashMap(*Node).init(alloc);

            var pool: std.heap.MemoryPool(Node) = try .initCapacity(alloc, 64);
            errdefer pool.deinit(alloc);

            const c = try alloc.create(Self);
            c.* = .{
                .map = map,
                .alloc = alloc,
                .io = io,
                .nodesPool = pool,
                .hitRate = .init(opts.meter.name ++ "_cache_hit_rate", .{ .help = "cache hit rate" }, .{}),
                .missRate = .init(opts.meter.name ++ "_cache_miss_rate", .{ .help = "cache miss rate" }, .{}),
            };
            return c;
        }

        pub fn deinit(self: *Self) void {
            var it = self.map.iterator();
            while (it.next()) |e| {
                const node = e.value_ptr.*;
                self.alloc.free(node.key);
                node.release(self.alloc, &self.nodesPool, self.io, &self.poolMx);
            }
            self.map.deinit();
            self.nodesPool.deinit(self.alloc);
            self.alloc.destroy(self);
        }

        pub fn put(self: *Self, io: Io, key: []const u8, value: V) !V {
            const z = tracy.Zone.begin(.{
                .src = @src(),
                .name = "Cache.put",
            });
            defer z.end();

            self.mx.lockUncancelable(io);
            defer self.mx.unlock(io);

            const k = try self.alloc.dupe(u8, key);
            errdefer self.alloc.free(k);

            const gop = try self.map.getOrPut(k);
            if (gop.found_existing) {
                self.alloc.free(k);
                if (V != void) value.deinit(self.alloc);
                self.promote(gop.value_ptr.*);
                return gop.value_ptr.*.value;
            }
            errdefer _ = self.map.remove(k);

            const node = n: {
                errdefer if (V != void) value.deinit(self.alloc);
                const node = try self.nodesPool.create(self.alloc);
                node.* = .{
                    .key = k,
                    .value = value,
                    .list = .active,
                };
                break :n node;
            };
            errdefer node.release(self.alloc, self.nodesPool, self.io, &self.poolMx);

            gop.value_ptr.* = node;
            self.prependActive(node);
            return value;
        }

        pub fn getOrElsePinned(
            self: *Self,
            io: Io,
            key: []const u8,
            ctx: anytype,
            comptime action: *const fn (@TypeOf(ctx)) anyerror!V,
        ) !GetOrElsePinnedRes {
            const z = tracy.Zone.begin(.{
                .src = @src(),
                .name = "Cache.getOrElsePinned",
            });
            defer z.end();

            self.mx.lockUncancelable(io);
            defer self.mx.unlock(io);

            if (self.map.get(key)) |node| {
                self.promote(node);
                node.retain();
                self.hitRate.incr();
                return .{
                    .pinned = .{ .node = node, .alloc = self.alloc, .pool = &self.nodesPool, .io = io, .mx = &self.poolMx },
                    .elseHit = false,
                };
            }

            const k = try self.alloc.dupe(u8, key);
            errdefer self.alloc.free(k);

            const value = try action(ctx);
            const node = n: {
                errdefer if (V != void) value.deinit(self.alloc);

                const node = try self.nodesPool.create(self.alloc);
                node.* = .{
                    .key = k,
                    .value = value,
                    .list = .active,
                };
                break :n node;
            };
            errdefer node.release(self.alloc, &self.nodesPool, self.io, &self.poolMx);

            try self.map.put(k, node);
            self.prependActive(node);

            node.retain();
            self.missRate.incr();
            return .{
                .pinned = .{ .node = node, .alloc = self.alloc, .pool = &self.nodesPool, .io = io, .mx = &self.poolMx },
                .elseHit = true,
            };
        }

        pub fn contains(self: *Self, io: Io, key: []const u8) bool {
            const z = tracy.Zone.begin(.{
                .src = @src(),
                .name = "Cache.contains",
            });
            defer z.end();

            self.mx.lockUncancelable(io);
            defer self.mx.unlock(io);

            if (self.map.get(key)) |node| {
                self.promote(node);
                self.hitRate.incr();
                return true;
            }
            self.missRate.incr();
            return false;
        }

        pub fn get(self: *Self, io: Io, key: []const u8) ?V {
            self.mx.lockUncancelable(io);
            defer self.mx.unlock(io);

            if (self.map.get(key)) |node| {
                self.promote(node);
                self.hitRate.incr();
                return node.value;
            }
            self.missRate.incr();
            return null;
        }

        pub fn clean(self: *Self) void {
            self.mx.lockUncancelable(self.io);
            defer self.mx.unlock(self.io);

            while (self.shadowTail) |node| {
                self.evictNode(node);
            }

            self.shadowHead = self.activeHead;
            self.shadowTail = self.activeTail;
            self.activeHead = null;
            self.activeTail = null;

            var node = self.shadowHead;
            while (node) |n| : (node = n.next) {
                n.list = .shadow;
            }
        }

        fn evictNode(self: *Self, node: *Node) void {
            self.unlink(node);
            _ = self.map.remove(node.key);
            self.alloc.free(node.key);
            node.release(self.alloc, &self.nodesPool, self.io, &self.poolMx);
        }

        fn promote(self: *Self, node: *Node) void {
            self.unlink(node);
            node.list = .active;
            self.prependActive(node);
        }

        fn prependActive(self: *Self, node: *Node) void {
            std.debug.assert(node.prev == null);
            std.debug.assert(node.next == null);

            node.list = .active;
            node.next = self.activeHead;
            if (self.activeHead) |head| {
                head.prev = node;
            } else {
                self.activeTail = node;
            }
            self.activeHead = node;
        }

        fn unlink(self: *Self, node: *Node) void {
            const head = switch (node.list) {
                .active => &self.activeHead,
                .shadow => &self.shadowHead,
            };
            const tail = switch (node.list) {
                .active => &self.activeTail,
                .shadow => &self.shadowTail,
            };

            if (node.prev) |prev| {
                prev.next = node.next;
            } else {
                head.* = node.next;
            }

            if (node.next) |next| {
                next.prev = node.prev;
            } else {
                tail.* = node.prev;
            }

            node.prev = null;
            node.next = null;
        }
    };
}
