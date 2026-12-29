"""Local workers as new processes: `Runtime(workers=4, spawn=True)` (#171).

By default local mode forks its workers. A forked child has only the thread
that called `fork`, so what needs the parent's others doesn't work there: the
Mojo runtime starts its CPU pool when a process starts, and
`max.algorithm.parallelize` in a forked worker hangs or crashes. A spawned
worker is this program started again, with threads of its own.

The program's `main` therefore runs again in each worker, from the top, until
it makes its `Runtime`, as it does in a cluster's. The environment tells that
`Runtime` what it is:

| Variable | |
|---|---|
| `DISTA_ROLE=worker`, `DISTA_HEAD` | as in a cluster |
| `DISTA_GROUP` | its group, unset for none |
| `DISTA_LOCAL_SHARING` | how many local workers share this machine |
| `DISTA_LOCAL_REGISTRY` | the driver's registry hash |
| `DISTA_LOCAL_READY` | the pipe's descriptor on which it says it's here |

All but `DISTA_GROUP` are unset once read, so a program that a task starts
doesn't take itself for a worker.
"""

import libc
from std.ffi import c_int, c_size_t, c_uint, get_errno
from std.os import getenv, setenv, unsetenv
from std.sys import argv
from std.sys.info import CompilationTarget

from dista.socket import EINTR, exit_now, fork, wait_child


def _program() raises -> String:
    """The path of this process's executable."""
    var buf = List[UInt8](length=4096, fill=0)
    comptime if CompilationTarget.is_macos():
        var size: List[c_uint] = [c_uint(len(buf))]
        if (
            libc.ns_get_executable_path(buf.unsafe_ptr(), size.unsafe_ptr())
            != 0
        ):
            raise Error("spawn: this program's path is too long")
    else:
        var link = String("/proc/self/exe")
        var n = libc.readlink(
            link.as_c_string_span(), buf.unsafe_ptr(), c_size_t(len(buf) - 1)
        )
        if n <= 0:
            raise Error("spawn: can't read /proc/self/exe")
    var end = 0
    while buf[end] != 0:
        end += 1
    var path = String(unsafe_from_utf8=Span(buf)[:end])
    if path.endswith("/mojo"):
        raise Error(
            "spawn=True needs a built program (mojo build), not `mojo run`:"
            " each worker starts the program again"
        )
    return path^


def spawn_workers(
    groups: List[String], port: Int, registry: UInt64
) raises -> List[Int]:
    """Starts a worker per entry of `groups` (its group, "" for none) for the
    head at `port`, and returns their pids once each has reached its
    `Runtime`. If one never does, stops them all and raises."""
    var path = _program()
    var args = List[String]()
    for a in argv():
        args.append(String(a))
    # execv's argv: the strings' addresses, then NULL.
    var ptrs = List[Int]()
    for i in range(len(args)):
        # Ends the string with a NUL, in place.
        _ = args[i].as_c_string_span()
        ptrs.append(Int(args[i].unsafe_ptr()))
    ptrs.append(0)
    var fds = List[c_int](length=2, fill=0)
    if libc.pipe(fds.unsafe_ptr()) != 0:
        raise Error("spawn: pipe failed")
    var pids = List[Int]()
    for ref g in groups:
        var pid = fork()
        if pid == 0:
            _ = libc.close(fds[0])
            _ = setenv("DISTA_ROLE", "worker")
            _ = setenv("DISTA_HEAD", String("127.0.0.1:", port))
            if g == "":
                _ = unsetenv("DISTA_GROUP")
            else:
                _ = setenv("DISTA_GROUP", g)
            _ = setenv("DISTA_LOCAL_SHARING", String(len(groups)))
            _ = setenv("DISTA_LOCAL_REGISTRY", String(registry))
            _ = setenv("DISTA_LOCAL_READY", String(fds[1]))
            _ = libc.execv(path.as_c_string_span(), ptrs.unsafe_ptr())
            exit_now(127)
        pids.append(pid)
    # The strings `ptrs` points into, kept until every child has them.
    _ = args^
    _ = libc.close(fds[1])
    # A byte from each. The pipe ends early when every worker that hasn't
    # written one has exited.
    var ready = 0
    var byte = List[UInt8](length=1, fill=0)
    while ready < len(groups):
        var n = libc.read(fds[0], byte.unsafe_ptr(), c_size_t(1))
        if n == 1:
            ready += 1
        elif n == 0 or get_errno().value != EINTR:
            break
    _ = libc.close(fds[0])
    if ready < len(groups):
        for pid in pids:
            _ = libc.kill(c_int(pid), c_int(9))
            _ = wait_child(pid)
        raise Error(
            len(groups) - ready,
            " of ",
            len(groups),
            " spawned workers exited before joining: with spawn=True the",
            " program's main runs again in each, and has to reach the same",
            " Runtime",
        )
    return pids^


struct SpawnedAs(Movable):
    """What the environment says of a worker that `spawn_workers` started."""

    var spawned: Bool
    """False for a cluster's worker, and then nothing else is set."""
    var sharing: Int

    def __init__(out self, registry: UInt64) raises:
        """Reads it, unsets it, and tells the driver this worker is here.
        Ends the process if this isn't the `Runtime` the driver made, but a
        program's first one when the driver is at a later one of other tasks:
        an error could be caught, and the worker go on as a driver."""
        var sharing = getenv("DISTA_LOCAL_SHARING")
        self.spawned = sharing != ""
        self.sharing = 1
        if not self.spawned:
            return
        self.sharing = Int(sharing)
        var want = getenv("DISTA_LOCAL_REGISTRY")
        var fd = c_int(Int(getenv("DISTA_LOCAL_READY")))
        for name in [
            "DISTA_ROLE",
            "DISTA_HEAD",
            "DISTA_LOCAL_SHARING",
            "DISTA_LOCAL_REGISTRY",
            "DISTA_LOCAL_READY",
        ]:
            _ = unsetenv(name)
        if want != String(registry):
            print(
                (
                    "dista worker: reached another Runtime than its driver's:"
                    " with spawn=True, a program's first Runtime must have the"
                    " tasks of the one that spawns"
                ),
                flush=True,
            )
            exit_now(1)
        var byte: List[UInt8] = [1]
        _ = libc.write(fd, byte.unsafe_ptr(), c_size_t(1))
        _ = libc.close(fd)
