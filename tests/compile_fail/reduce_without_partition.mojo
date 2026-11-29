"""Must not compile: a flow with a `Reduce` but no `Partition` before it.
tests/compile_fail.sh checks the error says why."""

from dista import Emit, Runtime, Seq, TaskStream, TaskWith
from dista.flow import Flow, Read, Reduce


def count_to(n: Int, mut out: Emit[Int]) raises:
    for k in range(n):
        out.put(k)


def total(j: Int, xs: Seq[Int]) -> Int:
    var t = 0
    for i in range(len(xs)):
        t += xs[i]
    return t


comptime CountTo = TaskStream[Int, Int, count_to]
comptime Total = TaskWith[Int, Int, Int, total]


def main() raises:
    var rt = Runtime[CountTo, Total](workers=1)
    var inputs: List[Int] = [3]
    print(len(Flow[Read[CountTo], Reduce[Total]].run(rt, inputs^)))
