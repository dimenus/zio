// SPDX-FileCopyrightText: 2025 Lukáš Lalinský
// SPDX-License-Identifier: MIT
//
// Tests of several ev ops waiting on one sim datagram socket (t-5120). The
// protocol is the comment above `dgramPark` in sim.zig.
//
// How they run:
// - The parity table (`sim: dgram waiters parity`) runs its rows through ev
//   ops on the runtime's loop: in a build without sim on real loopback
//   sockets, in a sim build in a sim run for several seeds. Each row writes
//   what every op got as a string, one character per op in submit order
//   (`outcome`), and the order the ops completed in; both must equal the
//   column of the backend that ran it. kqueue, epoll and the poll backend
//   serve the oldest waiter first and the sim follows them (`kernel_col`; one
//   row differs, named there); io_uring serves the newest first
//   (`io_uring_col`).
// - The other tests are sim runs: a close with waiters, a receive submitted
//   inside a harvest before a woken one's turn, the state digest, the cap,
//   and every seed giving the same pairing.
// - Every run cancels what still waits, and closes its sockets, before
//   `sim.end` (it refuses an open socket) or a real close (the real backends
//   assert that nothing waits on a socket they close).

const std = @import("std");
const builtin = @import("builtin");
const sim = @import("sim.zig");
const rt_mod = @import("runtime.zig");
const ev = @import("ev/root.zig");
const os_net = @import("os/net.zig");
const io_common = @import("common.zig");

const skip_sim = !sim.compiled_in or builtin.os.tag == .windows;

// ---- The ops of one row ----

const n_slots = 8;

const Slot = struct {
    op: union(enum) { none, recv: ev.NetRecvFrom, poll: ev.NetPoll } = .none,
    iov: [1]os_net.iovec = undefined,
    buf: [8]u8 = undefined,
    done: bool = false,
};

var slots: [n_slots]Slot = undefined;
/// Slot numbers in the order their ops completed.
var done_order: [n_slots]u8 = undefined;
var done_len: usize = 0;

fn reset() void {
    slots = @splat(.{});
    done_len = 0;
}

fn loop() *ev.Loop {
    return &rt_mod.getCurrentExecutor().loop;
}

fn onDone(_: *ev.Loop, c: *ev.Completion) void {
    const k: usize = @intFromPtr(c.userdata.?) - 1;
    if (slots[k].done) @panic("dgram waiters test: an op completed twice");
    slots[k].done = true;
    done_order[done_len] = @intCast(k);
    done_len += 1;
}

fn arm(k: usize, c: *ev.Completion) void {
    c.callback = onDone;
    c.userdata = @ptrFromInt(k + 1);
    // The callback runs as the op completes, so `done_order` is the order
    // the loop completed them in.
    c.flags.defer_callback = false;
    loop().add(c);
}

fn recv(k: usize, fd: i32) void {
    slots[k].op = .{ .recv = ev.NetRecvFrom.init(fd, .fromSlice(&slots[k].buf, &slots[k].iov), .{}, null, null) };
    arm(k, &slots[k].op.recv.c);
}

fn poll(k: usize, fd: i32) void {
    slots[k].op = .{ .poll = ev.NetPoll.init(fd, .recv) };
    arm(k, &slots[k].op.poll.c);
}

fn cancel(k: usize) void {
    switch (slots[k].op) {
        .none => unreachable,
        .recv => |*o| loop().cancel(&o.c),
        .poll => |*o| loop().cancel(&o.c),
    }
}

/// What op `k` has now: `w` waits, a digit is the one-byte datagram a
/// receive got, `R` a poll that completed ready, `C` canceled, `F`
/// FileDescriptorNotASocket, `?` any other error.
fn outcome(k: usize) u8 {
    if (!slots[k].done) return 'w';
    const r: anyerror!void = switch (slots[k].op) {
        .none => unreachable,
        .recv => |*o| if (o.getResult()) |n| {
            if (n != 1) return '?';
            return slots[k].buf[0];
        } else |err| err,
        .poll => |*o| if (o.getResult()) |_| return 'R' else |err| err,
    };
    r catch |err| return switch (err) {
        error.Canceled => 'C',
        error.FileDescriptorNotASocket => 'F',
        else => '?',
    };
    unreachable;
}

/// Every op's outcome, `n` ops, in submit order.
fn outcomes(n: usize, out: []u8) []const u8 {
    for (0..n) |k| out[k] = outcome(k);
    return out[0..n];
}

fn order(out: []u8) []const u8 {
    for (done_order[0..done_len], 0..) |k, i| out[i] = '0' + k;
    return out[0..done_len];
}

/// Cancels every op that still waits, and lets the cancels complete.
fn cancelWaiting() !void {
    for (&slots, 0..) |*s, k| {
        if (s.op != .none and !s.done) cancel(k);
    }
    try pause();
}

// ---- Sockets, in a sim run or on real loopback ----

fn open() !i32 {
    return os_net.socket(.ipv4, .dgram, .ip, .{ .nonblocking = true });
}

fn loopback(port: u16) os_net.sockaddr.in {
    return .{ .port = std.mem.nativeToBig(u16, port), .addr = @bitCast([4]u8{ 127, 0, 0, 1 }) };
}

/// A socket bound to 127.0.0.1 on a port the system picks, and its address.
fn bound() !struct { fd: i32, addr: os_net.sockaddr.in } {
    const fd = try open();
    var a = loopback(0);
    try os_net.bind(fd, @ptrCast(&a), @sizeOf(os_net.sockaddr.in));
    var len: os_net.socklen_t = @sizeOf(os_net.sockaddr.in);
    try os_net.getsockname(fd, @ptrCast(&a), &len);
    return .{ .fd = fd, .addr = a };
}

/// Closes through the loop (`NetClose`), as `zio.net.Socket.close` does. A
/// close through the socket layer alone skips the epoll and kqueue
/// backends' registration table: the next socket that gets the same fd
/// number finds the old entry, is never registered with the poller, and its
/// waiters never wake (seen on kqueue while writing these rows).
fn close(fd: i32) void {
    var op = ev.NetClose.init(fd);
    io_common.waitForIoUncancelable(&op.c);
    op.getResult() catch {};
}

fn send(tx: i32, to: os_net.sockaddr.in, byte: u8) !void {
    var iov = [1]os_net.iovec_const{os_net.iovecConstFromSlice(&.{byte})};
    _ = try os_net.sendto(tx, &iov, .{}, @ptrCast(&to), @sizeOf(os_net.sockaddr.in));
}

/// A receive through the socket layer that does not wait: the byte, or
/// `-` when nothing is queued.
fn layerRecv(fd: i32) !u8 {
    var b: [8]u8 = undefined;
    var iov = [1]os_net.iovec{os_net.iovecFromSlice(&b)};
    const n = os_net.recvfrom(fd, &iov, .{ .dontwait = true }, null, null) catch |err| switch (err) {
        error.WouldBlock => return '-',
        else => return err,
    };
    if (n != 1) return '?';
    return b[0];
}

/// Long enough for loopback on a real kernel and for the wire in a sim run
/// (virtual time there, so it costs nothing).
fn pause() !void {
    try rt_mod.sleep(.fromMilliseconds(20));
}

// ---- The parity table ----

const Row = struct {
    /// Outcomes after the first batch of datagrams.
    first: []const u8,
    /// The completion order then.
    first_order: []const u8,
    /// Outcomes at the end of the row.
    last: []const u8,
    /// What a layer receive then finds queued: a byte, or `-`.
    left: u8,
};

const n_rows = 5;
const Got = [n_rows]struct { first: [n_slots]u8, first_len: usize, first_order: [n_slots]u8, first_order_len: usize, last: [n_slots]u8, last_len: usize, left: u8 };
var got: Got = undefined;

fn record(row: usize, n: usize, phase: enum { first, last }) void {
    switch (phase) {
        .first => {
            got[row].first_len = outcomes(n, &got[row].first).len;
            got[row].first_order_len = order(&got[row].first_order).len;
        },
        .last => got[row].last_len = outcomes(n, &got[row].last).len,
    }
}

const parity = struct {
    /// Row 0: four receives wait, a burst of six lands. The four get the
    /// first four in submit order and complete in that order; two receives
    /// submitted later take the other two at once.
    fn row0() !void {
        reset();
        const rx = try bound();
        defer close(rx.fd);
        const tx = try open();
        defer close(tx);
        for (0..4) |k| recv(k, rx.fd);
        try pause();
        for ("012345") |b| try send(tx, rx.addr, b);
        try pause();
        record(0, 4, .first);
        recv(4, rx.fd);
        recv(5, rx.fd);
        try pause();
        record(0, 6, .last);
        got[0].left = try layerRecv(rx.fd);
        try cancelWaiting();
    }

    /// Row 1: three receives wait; three datagrams land one at a time. Each
    /// goes to the oldest receive still waiting.
    fn row1() !void {
        reset();
        const rx = try bound();
        defer close(rx.fd);
        const tx = try open();
        defer close(tx);
        for (0..3) |k| recv(k, rx.fd);
        try pause();
        try send(tx, rx.addr, '0');
        try pause();
        record(1, 3, .first);
        try send(tx, rx.addr, '1');
        try pause();
        try send(tx, rx.addr, '2');
        try pause();
        record(1, 3, .last);
        got[1].left = try layerRecv(rx.fd);
        try cancelWaiting();
    }

    /// Row 2: four receives wait; the second is canceled; three datagrams
    /// land. The others get them in their order, as if the canceled one had
    /// never been there.
    fn row2() !void {
        reset();
        const rx = try bound();
        defer close(rx.fd);
        const tx = try open();
        defer close(tx);
        for (0..4) |k| recv(k, rx.fd);
        try pause();
        cancel(1);
        try pause();
        for ("012") |b| try send(tx, rx.addr, b);
        try pause();
        record(2, 4, .first);
        record(2, 4, .last);
        got[2].left = try layerRecv(rx.fd);
        try cancelWaiting();
    }

    /// Row 3: a receive waits, then a poll for reading; one datagram lands,
    /// then a second.
    fn row3() !void {
        reset();
        const rx = try bound();
        defer close(rx.fd);
        const tx = try open();
        defer close(tx);
        recv(0, rx.fd);
        poll(1, rx.fd);
        try pause();
        try send(tx, rx.addr, '0');
        try pause();
        record(3, 2, .first);
        try send(tx, rx.addr, '1');
        try pause();
        record(3, 2, .last);
        got[3].left = try layerRecv(rx.fd);
        try cancelWaiting();
    }

    /// Row 4: a poll for reading waits, then a receive; one datagram lands.
    /// The poll completes and the receive takes it.
    fn row4() !void {
        reset();
        const rx = try bound();
        defer close(rx.fd);
        const tx = try open();
        defer close(tx);
        poll(0, rx.fd);
        recv(1, rx.fd);
        try pause();
        try send(tx, rx.addr, '0');
        try pause();
        record(4, 2, .first);
        record(4, 2, .last);
        got[4].left = try layerRecv(rx.fd);
        try cancelWaiting();
    }

    fn body() !void {
        try row0();
        try row1();
        try row2();
        try row3();
        try row4();
    }

    /// macOS 25.6 with kqueue and with the poll backend, and Linux 6.8 with
    /// epoll and with the poll backend (colima), 3 runs each: the oldest
    /// waiter first, as src/ev/sockreg.zig `service` reads. One
    /// row differs from the sim's: in row 3 the kernel completes the poll
    /// behind the receive at the same edge, though the receive took the only
    /// datagram (`checkCompletion` completes a parked `net_poll` on the edge
    /// without probing the socket again). The sim probes again
    /// (`tryDgramOp`), so its poll waits for the second datagram, which it
    /// then leaves queued.
    const kernel_col = [n_rows]Row{
        .{ .first = "0123", .first_order = "0123", .last = "012345", .left = '-' },
        .{ .first = "0ww", .first_order = "0", .last = "012", .left = '-' },
        .{ .first = "0C12", .first_order = "1023", .last = "0C12", .left = '-' },
        .{ .first = "0R", .first_order = "01", .last = "0R", .left = '1' },
        .{ .first = "R0", .first_order = "01", .last = "R0", .left = '-' },
    };

    /// Linux 6.8 (colima, aarch64) with io_uring, 3 runs: the newest
    /// waiter first, the reverse of epoll and kqueue. Each pending receive
    /// there is its own request to the kernel, not a member of zio's waiter
    /// queue; why the kernel serves the newest first is not measured here.
    /// The sim does not follow this column: it models epoll and kqueue.
    const io_uring_col = [n_rows]Row{
        .{ .first = "3210", .first_order = "3210", .last = "321045", .left = '-' },
        .{ .first = "ww0", .first_order = "2", .last = "120", .left = '-' },
        .{ .first = "2C10", .first_order = "1320", .last = "2C10", .left = '-' },
        .{ .first = "0R", .first_order = "10", .last = "0R", .left = '1' },
        .{ .first = "R0", .first_order = "10", .last = "R0", .left = '-' },
    };

    const sim_col = [n_rows]Row{
        kernel_col[0],
        kernel_col[1],
        kernel_col[2],
        .{ .first = "0w", .first_order = "0", .last = "0R", .left = '1' },
        kernel_col[4],
    };

    fn check(name: []const u8, want: [n_rows]Row) !void {
        var bad: usize = 0;
        for (want, 0..) |w, r| {
            const g = got[r];
            const ok = std.mem.eql(u8, w.first, g.first[0..g.first_len]) and
                std.mem.eql(u8, w.first_order, g.first_order[0..g.first_order_len]) and
                std.mem.eql(u8, w.last, g.last[0..g.last_len]) and w.left == g.left;
            std.debug.print("dgram waiters parity, {s}, row {d}: first {s} (completed {s}), last {s}, left {c}{s}\n", .{ name, r, g.first[0..g.first_len], g.first_order[0..g.first_order_len], g.last[0..g.last_len], g.left, if (ok) "" else "  WRONG" });
            if (!ok) {
                std.debug.print("  want first {s} (completed {s}), last {s}, left {c}\n", .{ w.first, w.first_order, w.last, w.left });
                bad += 1;
            }
        }
        if (bad != 0) return error.ParityMismatch;
    }
};

test "sim: dgram waiters parity: five rows of several ops waiting on one socket, on this host's kernel without sim, in sim runs of 20 seeds with sim" {
    if (comptime builtin.os.tag == .windows) return error.SkipZigTest;
    if (comptime sim.compiled_in) {
        var s: u64 = 1;
        while (s <= 20) : (s += 1) {
            got = undefined;
            try simRun(s, parity.body);
            var name_buf: [32]u8 = undefined;
            try parity.check(try std.fmt.bufPrint(&name_buf, "sim, seed {d}", .{s}), parity.sim_col);
        }
        return;
    }
    const rt = try rt_mod.Runtime.init(std.testing.allocator, .{ .executors = .exact(1) });
    defer rt.deinit();
    got = undefined;
    var h = try rt.spawn(parity.body, .{});
    try h.join();
    if (comptime @hasDecl(ev.Backend, "selectedEngine")) {
        if (rt.main_executor.loop.backend.selectedEngine() == .io_uring) return parity.check("io_uring", parity.io_uring_col);
    }
    try parity.check("epoll, kqueue or poll", parity.kernel_col);
}

// ---- Sim runs ----

fn simRun(seed: u64, comptime body: fn () anyerror!void) !void {
    sim.begin(seed);
    defer sim.end();
    var o: rt_mod.RuntimeOptions = .{
        .executors = .exact(1),
        .thread_pool = .{ .max_threads = 0 },
    };
    o.stack_pool.shrink_interval = .zero;
    const rt = try rt_mod.Runtime.init(std.heap.page_allocator, o);
    defer rt.deinit();
    var h = try rt.spawn(body, .{});
    h.join() catch |err| {
        std.debug.print("dgram waiters run failed: {t} (seed {d})\n", .{ err, seed });
        return err;
    };
}

test "sim: dgram waiters: a close wakes every waiting op, and each ends FileDescriptorNotASocket" {
    if (skip_sim) return error.SkipZigTest;
    const T = struct {
        var outs: [3]u8 = undefined;
        fn body() !void {
            reset();
            const rx = try bound();
            recv(0, rx.fd);
            poll(1, rx.fd);
            recv(2, rx.fd);
            try pause();
            close(rx.fd);
            try pause();
            _ = outcomes(3, &outs);
        }
    };
    var s: u64 = 1;
    while (s <= 5) : (s += 1) {
        try simRun(s, T.body);
        try std.testing.expectEqualStrings("FFF", &T.outs);
    }
}

/// Receives on sockets X and Y are woken by landings at one instant. The
/// first one's callback, inside the harvest, submits two receives on the
/// other socket, whose receive is woken and not harvested yet. The first of
/// the two takes the datagram at submit (a real backend's submit tries the
/// receive first); the second waits behind the woken one, which keeps its
/// place. The next datagram goes to the woken one, the one after to the
/// second. Before t-5120 the sim refused the first of the two.
const in_harvest = struct {
    var fds: [2]i32 = undefined;
    var addrs: [2]os_net.sockaddr.in = undefined;
    /// The socket the callback submitted on, or null before it ran.
    var other: ?usize = null;

    fn onFirst(l: *ev.Loop, c: *ev.Completion) void {
        onDone(l, c);
        if (other != null) return;
        const k: usize = @intFromPtr(c.userdata.?) - 1;
        other = 1 - k;
        recv(2, fds[1 - k]);
        recv(3, fds[1 - k]);
    }

    fn body() !void {
        reset();
        other = null;
        const tx = try open();
        defer close(tx);
        for (0..2) |k| {
            const b = try bound();
            fds[k] = b.fd;
            addrs[k] = b.addr;
            recv(k, fds[k]);
            slots[k].op.recv.c.callback = onFirst;
        }
        defer for (fds) |fd| close(fd);
        try pause();
        for (0..2) |k| try send(tx, addrs[k], '0');
        try pause();
        const o = other orelse return error.CallbackNeverRan;
        // The first socket's receive got its datagram; on the other, the
        // woken receive waits, slot 2 took its datagram at submit, and slot 3
        // waits behind the woken one.
        try expectOutcomes("0w0w", &.{ outcome(1 - o), outcome(o), outcome(2), outcome(3) }, "after the harvest");
        try send(tx, addrs[o], '1');
        try pause();
        try expectOutcomes("10w", &.{ outcome(o), outcome(2), outcome(3) }, "after one more datagram");
        try send(tx, addrs[o], '2');
        try pause();
        try expectOutcomes("102", &.{ outcome(o), outcome(2), outcome(3) }, "after another");
    }

    fn expectOutcomes(want: []const u8, have: []const u8, what: []const u8) !void {
        if (!std.mem.eql(u8, want, have)) {
            std.debug.print("in harvest, {s}: have {s}, want {s}\n", .{ what, have, want });
            return error.WrongOutcome;
        }
    }
};

test "sim: dgram waiters: a receive submitted inside a harvest takes a datagram whose waiter is woken and not harvested, and that waiter keeps its place" {
    if (skip_sim) return error.SkipZigTest;
    var s: u64 = 1;
    while (s <= 20) : (s += 1) try simRun(s, in_harvest.body);
}

/// Slot 0 waits on socket X; slots 1 and 2 wait on socket Y, 1 first. One
/// datagram to each lands at one instant. Slot 0's callback cancels slot 1.
/// When the seed harvests slot 0 before slot 1, the cancel takes slot 1 out
/// while it is woken and not harvested, and slot 2 must get Y's datagram in
/// the same harvest, as a real backend's service gives it to the next
/// waiter at the same edge. Otherwise slot 1 already has it, and the cancel
/// loses (slot 2 waits).
const cancel_in_harvest = struct {
    var fds: [2]i32 = undefined;
    var addrs: [2]os_net.sockaddr.in = undefined;
    var canceled_first: usize = 0;
    var completed_first: usize = 0;

    fn onX(l: *ev.Loop, c: *ev.Completion) void {
        onDone(l, c);
        cancel(1);
    }

    fn body() !void {
        reset();
        const tx = try open();
        defer close(tx);
        for (0..2) |k| {
            const b = try bound();
            fds[k] = b.fd;
            addrs[k] = b.addr;
        }
        defer for (fds) |fd| close(fd);
        recv(0, fds[0]);
        slots[0].op.recv.c.callback = onX;
        recv(1, fds[1]);
        recv(2, fds[1]);
        try pause();
        for (0..2) |k| try send(tx, addrs[k], '0');
        // No other datagram is sent, so a waiter the harvest missed is
        // still waiting here.
        try pause();
        var outs: [3]u8 = undefined;
        const o = outcomes(3, &outs);
        if (std.mem.eql(u8, o, "0C0")) {
            canceled_first += 1;
        } else if (std.mem.eql(u8, o, "00w")) {
            completed_first += 1;
        } else {
            std.debug.print("cancel in harvest: outcomes {s}, want 0C0 or 00w\n", .{o});
            return error.WrongOutcome;
        }
        try cancelWaiting();
    }
};

test "sim: dgram waiters: a waiter canceled inside the harvest before its turn passes the datagram to the next waiter in that harvest" {
    if (skip_sim) return error.SkipZigTest;
    cancel_in_harvest.canceled_first = 0;
    cancel_in_harvest.completed_first = 0;
    var s: u64 = 1;
    while (s <= 40) : (s += 1) try simRun(s, cancel_in_harvest.body);
    std.debug.print("cancel in harvest: 40 seeds, the cancel came first in {d}, the service in {d}\n", .{ cancel_in_harvest.canceled_first, cancel_in_harvest.completed_first });
    // Both orders must happen, or the test did not reach the case it is for.
    try std.testing.expect(cancel_in_harvest.canceled_first > 0);
    try std.testing.expect(cancel_in_harvest.completed_first > 0);
}

/// Two receives and a poll wait on one socket in an order the variant sets;
/// the state digest is taken while they wait.
const queue_digest = struct {
    const Variant = enum { base, poll_second, swapped_ids };
    var variant: Variant = .base;
    var state: u64 = 0;

    fn body() !void {
        reset();
        const rx = try bound();
        defer close(rx.fd);
        switch (variant) {
            .base => {
                recv(0, rx.fd);
                recv(1, rx.fd);
                poll(2, rx.fd);
            },
            // The same first waiter: only the bytes for two or more
            // waiters can tell these apart.
            .poll_second => {
                recv(0, rx.fd);
                poll(2, rx.fd);
                recv(1, rx.fd);
            },
            // The same kinds in the same places, submitted from other slots:
            // the same ops in another order of their ids.
            .swapped_ids => {
                recv(1, rx.fd);
                recv(0, rx.fd);
                poll(2, rx.fd);
            },
        }
        try pause();
        state = sim.stateDigest();
        try cancelWaiting();
    }

    fn run(v: Variant) !u64 {
        variant = v;
        try simRun(3, body);
        return state;
    }
};

test "sim: dgram waiters: the state digest sees the order of the ops waiting on a socket" {
    if (skip_sim) return error.SkipZigTest;
    const base = try queue_digest.run(.base);
    try std.testing.expectEqual(base, try queue_digest.run(.base));
    try std.testing.expect(base != try queue_digest.run(.poll_second));
    // Slot numbers never reach the sim: the ids are allocated in submit
    // order either way, so this run is the base run.
    try std.testing.expectEqual(base, try queue_digest.run(.swapped_ids));
}

/// The ops of one run, each a receive on one socket, past the cap.
const over_cap = struct {
    var ops: [sim.max_dgram_waiters + 1]ev.NetRecvFrom = undefined;
    var iovs: [sim.max_dgram_waiters + 1][1]os_net.iovec = undefined;
    var buf: [1]u8 = undefined;

    fn body() !void {
        const rx = try bound();
        for (&ops, &iovs) |*o, *iov| {
            o.* = ev.NetRecvFrom.init(rx.fd, .fromSlice(&buf, iov), .{}, null, null);
            loop().add(&o.c);
        }
        try pause();
    }
};

test "sim: dgram waiters refuse: one ev receive more than max_dgram_waiters on a socket" {
    if (skip_sim) return error.SkipZigTest;
    const name = "sim: dgram waiters refuse: one ev receive more than max_dgram_waiters on a socket";
    if (!sim.isDeathChild()) return sim.expectChildPanics(name, std.fmt.comptimePrint("sim: op {d} would be ev receive or poll number {d} waiting on sim datagram socket 100032: the sim holds at most {d} (max_dgram_waiters)", .{ sim.max_dgram_waiters + 1, sim.max_dgram_waiters + 1, sim.max_dgram_waiters }));
    sim.noCoreDump();
    try simRun(1, over_cap.body);
}
