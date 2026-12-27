"""A program that uses dista can call C itself, through `libc`.

Mojo allows one signature per C function in a program. This test calls the
socket functions dista also uses, in the same program as dista's own calls, and
sends a byte over a dista socket: it builds only while the two agree.
"""

import libc
from std.ffi import c_uint
from std.sys.info import CompilationTarget
from std.testing import TestSuite, assert_equal

from dista.socket import Listener, Stream


def test_dista_and_libc_build_together() raises:
    var l = Listener(0)
    var c = Stream.connect(l.port)
    var s = l.accept()
    var one = List[UInt8](length=1, fill=7)
    assert_equal(libc.send(c.fd, one.unsafe_ptr(), 1, 0), 1)
    var got = List[UInt8](length=1, fill=0)
    assert_equal(s.read_into(got.unsafe_ptr(), 1), 1)
    assert_equal(got[0], 7)
    s.write_all(got)
    # The stream is non-blocking: wait for the echo with poll(POLLIN).
    var pfd: Array[Int32, 2] = [c.fd, 1]
    assert_equal(libc.poll(pfd.unsafe_ptr(), 1, 5000), 1)
    var back = List[UInt8](length=1, fill=0)
    assert_equal(libc.recv(c.fd, back.unsafe_ptr(), 1, 0), 1)
    assert_equal(back[0], 7)
    var level: Int32 = 0xFFFF if CompilationTarget.is_macos() else 1
    var so_error: Int32 = 0x1007 if CompilationTarget.is_macos() else 4
    var err: Int32 = 99
    var size: c_uint = 4
    assert_equal(
        libc.getsockopt(
            c.fd, level, so_error, Pointer(to=err), Pointer(to=size)
        ),
        0,
    )
    assert_equal(err, 0)
    # Both ends stay open until here: a value dies after its last use, which
    # can be before a call that was passed its `fd` runs.
    c.close()
    s.close()


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
