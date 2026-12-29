"""Local mode's workers as new processes (`Runtime(spawn=True)`, #171).

Each worker is this test program started again, so `before_tests` runs in it
too, and then the first test, up to its `Runtime`: every test here has the
same tasks. That `parallelize` works in such a worker isn't tested here, as
max-core isn't one of dista's dependencies."""

import libc
from std.os import getenv, setenv, unsetenv
from std.testing import (
    TestSuite,
    assert_equal,
    assert_raises,
    assert_true,
)

from dista import Runtime, Task
from dista.socket import exit_now


def _pid() -> Int:
    return Int(libc.getpid())


def main_ran_here(x: Int) raises -> Bool:
    """Whether this worker ran the program from its start."""
    return getenv("SPAWN_TEST_MAIN") == String(_pid())


def env_here(x: Int) raises -> String:
    """The worker's group, and the variables that would make a program it
    starts a worker too."""
    var out = String(getenv("DISTA_GROUP"), "|")
    for name in [
        "DISTA_ROLE",
        "DISTA_HEAD",
        "DISTA_LOCAL_SHARING",
        "DISTA_LOCAL_REGISTRY",
        "DISTA_LOCAL_READY",
    ]:
        out += getenv(name)
    return out^


def env_here_gpu(x: Int) raises -> String:
    return env_here(x)


def square(x: Int) raises -> Int:
    return x * x


comptime MainRan = Task[Int, Bool, main_ran_here]
comptime Where = Task[Int, String, env_here]
comptime WhereGpu = Task[Int, String, env_here_gpu, group="gpu"]
comptime Square = Task[Int, Int, square]
comptime RT = Runtime[MainRan, Where, WhereGpu, Square]


def before_tests() raises:
    if getenv("DISTA_ROLE") == "worker" and getenv("SPAWN_TEST_EARLY"):
        exit_now(3)
    _ = setenv("SPAWN_TEST_MAIN", String(_pid()))


def after_tests() raises:
    _ = unsetenv("SPAWN_TEST_MAIN")


def test_spawned_workers_run_main_again() raises:
    var rt = RT(workers=2, spawn=True)
    for i in range(8):
        assert_true(rt.take(rt.remote[MainRan](i)))


def test_forked_workers_do_not() raises:
    var rt = RT(workers=1)
    assert_true(not rt.take(rt.remote[MainRan](0)))


def test_many_tasks_and_groups() raises:
    var rt = RT(workers=2, groups="gpu=1", spawn=True)
    var total = 0
    for i in range(200):
        total += rt.take(rt.remote[Square](i))
    assert_equal(total, 2646700)
    assert_equal(rt.take(rt.remote[Where](0)), "|")
    assert_equal(rt.take(rt.remote[WhereGpu](0)), "gpu|")


def test_main_that_exits_first_is_an_error() raises:
    _ = setenv("SPAWN_TEST_EARLY", "1")
    try:
        with assert_raises(contains="exited before joining"):
            _ = RT(workers=2, spawn=True)
    finally:
        _ = unsetenv("SPAWN_TEST_EARLY")


def test_another_runtime_first_is_an_error() raises:
    # A worker reaches the first test's Runtime, of other tasks than this.
    with assert_raises(contains="exited before joining"):
        _ = Runtime[Square](workers=1, spawn=True)


def main() raises:
    before_tests()
    TestSuite.discover_tests[__functions_in_module()]().run()
    after_tests()
