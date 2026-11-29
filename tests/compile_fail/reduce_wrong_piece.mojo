"""Must not compile: a `Reduce` whose task takes pieces of another type than
its `Partition` makes. `Split` makes `Int` pieces, and `Join` takes
`String`s. tests/compile_fail.sh checks the error says why."""

from dista import Emit, Runtime, Seq, TaskMany, TaskStream, TaskWith
from dista.flow import Flow, Partition, Read, Reduce


def count_to(n: Int, mut out: Emit[Int]) raises:
    for k in range(n):
        out.put(k)


def split(xs: Seq[Int]) -> Seq[Int]:
    return Seq[Int]([len(xs), 0])


def join(j: Int, xs: Seq[String]) -> Int:
    return len(xs)


comptime CountTo = TaskStream[Int, Int, count_to]
comptime Split = TaskMany[Seq[Int], Int, split]
comptime Join = TaskWith[Int, String, Int, join]


def main() raises:
    var rt = Runtime[CountTo, Split, Join](workers=1)
    var inputs: List[Int] = [3]
    print(
        len(
            Flow[Read[CountTo], Partition[Split, 2], Reduce[Join]].run(
                rt, inputs^
            )
        )
    )
