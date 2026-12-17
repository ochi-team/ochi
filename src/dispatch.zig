const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;

const httpz = @import("httpz");
const DispatchMeter = @import("observe/DispatchMeter.zig");
const StoreMeter = @import("observe/StoreMeter.zig");
const PprofAllocator = @import("pprof/PprofAllocator.zig");
const Logger = @import("logging");
const AppConfig = @import("Conf.zig").AppConfig;
const Runtime = @import("Runtime.zig");

const Store = @import("Store.zig").Store;
const AccumulatorPool = @import("AccumulatorPool.zig");
const Countdown = @import("stds/Countdown.zig");

const ApiError = @import("server/error.zig").ApiError;

const QueryError = @import("query/Loql.zig").QueryError;

pub const AppContext = struct {
    // global dependencies
    io: Io,
    allocator: Allocator,
    conf: *const AppConfig,
    store: *Store,

    // observing
    dispatchMeter: *DispatchMeter,
    storeMeter: *StoreMeter,
    pprofAlloc: *PprofAllocator,

    // app dependencies
    accumulatorPool: *AccumulatorPool,

    // app state
    querySem: *std.Io.Semaphore,

    // request lifecycle
    request: *const RequestContext,
};

pub const RequestContext = struct {
    tenantID: u64,
    diagnostic: *Logger.Diagnostic,
};

pub const Dispatcher = struct {
    io: Io,
    allocator: Allocator,
    conf: *const AppConfig,
    store: *Store,
    meter: DispatchMeter,
    pprofAlloc: *PprofAllocator,
    accumulatorPool: *AccumulatorPool,
    querySem: std.Io.Semaphore,
    requests: Countdown = .{},

    pub fn init(
        io: Io,
        allocator: Allocator,
        conf: *const AppConfig,
        runtime: *const Runtime,
        store: *Store,
        pprofAlloc: *PprofAllocator,
    ) !Dispatcher {
        var meter = try DispatchMeter.init(allocator, io);
        errdefer meter.deinit();

        const accumulatorPool = try AccumulatorPool.init(io, allocator, store, store.timerLoop, conf.maxConnections);
        errdefer accumulatorPool.deinit(allocator);

        return .{
            .io = io,
            .allocator = allocator,
            .conf = conf,
            .store = store,
            .meter = meter,
            .pprofAlloc = pprofAlloc,
            .accumulatorPool = accumulatorPool,
            .querySem = .{ .permits = conf.maxQueryConnectionsLimit(runtime) },
        };
    }

    pub fn drain(self: *Dispatcher) void {
        self.requests.close(self.io);
        self.requests.wait(self.io);
    }

    pub fn deinit(self: *Dispatcher) void {
        self.drain();

        self.meter.deinit();
        self.accumulatorPool.deinit(self.allocator);
    }

    pub fn shutdown(self: *Dispatcher, io: Io) void {
        // close http
        self.drain();
        // flush inmemory data
        self.accumulatorPool.shutdown(io) catch |err| {
            Logger.log(.err, "failed to flush accumulator pool during shutdown", .{ .err = err });
        };
        // close background tasks
        self.store.shutdown(io);
    }

    pub fn dispatch(
        self: *Dispatcher,
        action: httpz.Action(*AppContext),
        req: *httpz.Request,
        res: *httpz.Response,
    ) void {
        if (!self.requests.add(self.io)) {
            res.status = 503;
            res.body = "server is shutting down";
            return;
        }
        defer self.requests.done(self.io);

        // write before admission is closed
        // TODO: replace this workaround to graceful response draining
        defer res.write() catch |err| {
            Logger.log(.err, "failed to finish HTTP response", .{ .err = err });
        };

        const startedAt = Io.Timestamp.now(self.io, .awake);
        defer self.observeRequest(req, res, startedAt);

        const tenantIDStr: []const u8 = req.headers.get("x-scope-orgid") orelse "";
        const tenantID = blk: {
            if (tenantIDStr.len == 0) {
                break :blk 0;
            }
            break :blk std.fmt.parseInt(u64, tenantIDStr, 10) catch {
                res.status = 400;
                res.body = "tenant id is invalid";
                return;
            };
        };

        var diagnostic: Logger.Diagnostic = .{};

        var ctx = AppContext{
            .io = self.io,
            .allocator = self.allocator,
            .conf = self.conf,
            .store = self.store,
            .dispatchMeter = &self.meter,
            .storeMeter = &self.store.meter,
            .pprofAlloc = self.pprofAlloc,
            .accumulatorPool = self.accumulatorPool,
            .request = &.{
                .tenantID = tenantID,
                .diagnostic = &diagnostic,
            },
            .querySem = &self.querySem,
        };

        if (req.body()) |body| {
            if (body.len > ctx.conf.maxRequestSize) {
                res.status = 413;
                res.body = "max body size is exceeded";
                return;
            }
        }

        action(&ctx, req, res) catch |err| {
            switch (err) {
                error.NoSpaceLeft, error.DiskQuota => {
                    res.status = 507;
                    res.body =
                        \\{"code":"DISK_FULL"}
                    ;
                },
                // ingest api errors
                ApiError.InvalidTimestamp => {
                    res.status = 400;
                    res.body =
                        \\{"code":"INVALID_TIMESTAMP"}
                    ;
                },
                // others
                ApiError.EmptyBody => {
                    res.status = 400;
                    res.body = "request body is empty";
                },
                ApiError.DecompressFailed => {
                    res.status = 400;
                    res.body = "failed to decompress request body";
                },
                ApiError.ContentEncodingNotSupported => {
                    res.status = 415;
                    res.body = "content-encoding is not supported";
                },
                ApiError.ContentTypeNotSupported => {
                    res.status = 415;
                    res.body = "content-type is not supported";
                },
                ApiError.MaxBodySize => {
                    res.status = 413;
                    res.body = "max body size is exceeded";
                },
                ApiError.Timeout => {
                    res.status = 400;
                    res.body =
                        \\{"code": "TIMEOUT", "message": "timeout, try again"}
                    ;
                },
                QueryError.EmptyQuery => {
                    res.status = 400;
                    res.body = "query is too long";
                },
                QueryError.QueryTooLong => {
                    res.status = 400;
                    res.body = "query is too long";
                },
                std.mem.Allocator.Error.OutOfMemory => {
                    res.status = 500;
                    res.body = "server is out of memory";
                },
                else => {
                    res.status = 500;
                    res.body = "internal server error";
                },
            }

            Logger.logWithDiagnostic(.err, "failed to handle request", .{ .err = err }, ctx.request.diagnostic);
        };
    }

    fn observeRequest(self: *Dispatcher, req: *httpz.Request, res: *httpz.Response, startedAt: Io.Timestamp) void {
        const status: u16 = if (res.status == 0) 200 else res.status;
        const size: u64 = if (req.body()) |body| body.len else 0;
        const elapsedMs = startedAt.untilNow(self.io, .awake).toMilliseconds();
        const latencyMs: u64 = if (elapsedMs < 0) 0 else @intCast(elapsedMs);
        const labels: DispatchMeter.Labels = .{ .status = status, .path = req.url.path };

        self.meter.requests.incr(labels) catch |err| {
            Logger.log(.err, "failed to observe request count", .{ .err = err });
        };
        self.meter.throughput.incrBy(labels, size) catch |err| {
            Logger.log(.err, "failed to observe request throughput", .{ .err = err });
        };
        self.meter.latencyMs.observe(labels, latencyMs) catch |err| {
            Logger.log(.err, "failed to observe request latency", .{ .err = err });
        };
    }
};
