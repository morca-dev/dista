"""Writes Iceberg tables for the distributed scan's example, test and
benchmark: `files` data files of `rows` rows each, one append per file.

The rows are `id` (long, 0 up, unique across the table), `grp` (long,
`id % 97`), `v` (double) and `tag` (string). With `delete_grp` 0 or more,
a merge-on-read delete then removes the rows of that `grp` from every file:
deletion vectors on format v3, position delete files on v2.
"""

from std.os import listdir, makedirs, remove, rmdir
from std.os.path import exists, isdir
from std.pathlib import cwd

from iceberg.batch import ColumnBuilder, batch_of
from iceberg.catalog.filesystem import FilesystemCatalog
from iceberg.schema import Schema
from iceberg.values import Datum

comptime DEMO_SCHEMA = (
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":true,"type":"long"},'
    '{"id":2,"name":"grp","required":true,"type":"long"},'
    '{"id":3,"name":"v","required":true,"type":"double"},'
    '{"id":4,"name":"tag","required":true,"type":"string"}]}'
)


def remove_tree(path: String) raises:
    """Removes `path` and everything under it, if it exists."""
    if not exists(path):
        return
    if not isdir(path):
        remove(path)
        return
    for name in listdir(path):
        remove_tree(path + "/" + name)
    rmdir(path)


def absolute(path: String) raises -> String:
    """`path` from the working directory, unless it starts with "/"."""
    if path.startswith("/"):
        return path
    return String(cwd()) + "/" + path


def write_demo_table(
    warehouse: String,
    name: String,
    files: Int,
    rows: Int,
    delete_grp: Int = -1,
    format_version: Int = 2,
) raises -> String:
    """Creates table `db.<name>` under `warehouse` (which it empties
    first if the table is there), writes it, and returns its current
    metadata file. `files` of 0 leaves the table with no snapshot."""
    var root = absolute(warehouse)
    remove_tree(root + "/db/" + name)
    makedirs(root + "/db", exist_ok=True)
    var catalog = FilesystemCatalog.local(root)
    var schema = Schema.parse(DEMO_SCHEMA)
    var table = catalog.create_table(
        "db", name, schema, format_version=format_version
    )
    for f in range(files):
        var ids = ColumnBuilder.of(schema, 1)
        var grp = ColumnBuilder.of(schema, 2)
        var v = ColumnBuilder.of(schema, 3)
        var tag = ColumnBuilder.of(schema, 4)
        for r in range(rows):
            var id = f * rows + r
            ids.add(Datum.long_(Int64(id)))
            grp.add(Datum.long_(Int64(id % 97)))
            v.add(Datum.double_(Float64(id) * 0.5))
            tag.add(Datum.string_(String("t", id % 13)))
        var tx = table.new_append()
        tx.add(batch_of([ids^, grp^, v^, tag^]))
        _ = tx.commit()
        table.refresh()
    if delete_grp >= 0 and files > 0:
        _ = table.delete_where(
            String('["=","grp",', delete_grp, "]"), "merge-on-read"
        )
        table.refresh()
    return table.metadata_location
