"""Must not compile: a `Reduce` whose task's value isn't an `Int`, the
partition's index. tests/compile_fail.sh checks the error says why."""

from dista import Emit, Runtime, Seq, TaskMany, TaskStream, TaskWith
from dista.flow import Flow, Partition, Read, Reduce


def count_to(n: Int, mut out: Emit[Int]) raises:
    for k in range(n):
        out.put(k)


def split(xs: Seq[Int]) -> Seq[Int]:
    return Seq[Int]([len(xs), 0])


def total(name: String, xs: Seq[Int]) -> Int:
    var t = 0
    for i in range(len(xs)):
        t += xs[i]
    return t


comptime CountTo = TaskStream[Int, Int, count_to]
comptime Split = TaskMany[Seq[Int], Int, split]
comptime Total = TaskWith[String, Int, Int, total]


def main() raises:
    var rt = Runtime[CountTo, Split, Total](workers=1)
    var inputs: List[Int] = [3]
    print(
        len(
            Flow[Read[CountTo], Partition[Split, 2], Reduce[Total]].run(
                rt, inputs^
            )
        )
    )
