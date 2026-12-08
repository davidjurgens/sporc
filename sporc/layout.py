"""
Writing trees in the sporc layout, format 2.

The reference implementation of ``docs/layout-spec.md``. Datasets built with it
pack several podcasts into each row group of a tree, so that a part file's
footer stays small, and say where each podcast is in
``metadata/shard_map_v2.parquet`` with a ``row_offset``. SPoRC's own repacking
and derived corpora use the same code, so their files agree byte for byte in
everything but content.

Two entry points:

- :class:`TreeWriter` takes podcasts one at a time, already in the order they
  should be stored, and returns shard-map rows. A builder that produces rows
  sorted by its cluster key and ``podcast_id`` streams them through it.
- :func:`repack_tree` rewrites one tree of an existing dataset in this format,
  keeping its podcast and row order. ``scripts/repack_layout.py`` builds a
  whole release with it.

Format 1, SPoRC 1.1's layout, is the same thing with one podcast per row group
and the map in ``metadata/shard_map.parquet``. The map file is renamed in
format 2 because sporc before 1.4 ignores ``row_offset``: given a packed map
under the old name it would return every podcast in a row group as the one
asked for. Without the old name it still serves the catalogs, which packing
does not change, and raises on its first read of a tree.
"""

import os
from typing import Dict, Iterable, List, Optional

import pyarrow as pa
import pyarrow.parquet as pq

#: Layout format this module writes, recorded in ``manifest.json``.
FORMAT_VERSION = 2

#: Shard map file name for each format.
SHARD_MAP_FILES = {1: "shard_map.parquet", 2: "shard_map_v2.parquet"}

#: The oldest sporc that reads format 2.
MIN_SPORC_VERSION = "1.4.1"

#: Row-group targets per tree: ``(rows, in-memory bytes)``. A group is closed
#: before a podcast that would take it past either one; a podcast larger than
#: both gets a group to itself and is never split. None means one podcast per
#: row group, which suits trees whose podcasts are already thousands of rows.
#: The episodes byte cap is what usually binds: reading one podcast decodes its
#: whole group, so the cap bounds that cost, while the row cap only matters for
#: podcasts with near-empty transcripts.
ROW_GROUP_TARGETS = {
    "episodes": (512, 2 << 20),
    "turns_text": None,
    "turns_metrics": None,
    "acoustics": None,
    "words": None,
}

#: A part file is closed before a row group that would take its in-memory size
#: past this; at zstd's ratio on transcript text that is roughly 128 MB on disk.
PART_TARGET_BYTES = 512 << 20

#: Parquet writer settings, the same for every tree. Statistics only on the
#: key columns: they are what lets a reader skip row groups, and statistics on
#: every column double the footer for nothing.
WRITER_OPTIONS = dict(
    compression="zstd",
    compression_level=3,
    use_dictionary=True,
    write_statistics=["podcast_id", "episode_id"],
    write_page_index=False,
    data_page_size=1 << 20,
    version="2.6",
)

SHARD_MAP_SCHEMA = pa.schema([
    ("podcast_id", pa.string()),
    ("tree", pa.string()),
    ("part", pa.string()),
    ("row_group", pa.int64()),
    ("row_offset", pa.int64()),
    ("num_rows", pa.int64()),
])


def part_name(n: int) -> str:
    """File name of part *n* of a tree."""
    return f"part-{n:04d}.parquet"


class TreeWriter:
    """
    Write one tree's part files, podcast by podcast, and collect its shard map.

    Podcasts must arrive in storage order and each exactly once, as a table of
    all its rows in the order they should be stored. ``close()`` flushes and
    returns the shard-map rows.

    Args:
        dest_dir: Directory for the tree's part files; created if missing.
        schema: Arrow schema every podcast's table conforms to.
        tree: Tree name as the shard map spells it, e.g. ``"episodes"``.
        target: ``(rows, bytes)`` per row group, or None for one podcast per
            row group. Defaults to :data:`ROW_GROUP_TARGETS` for *tree*.
        part_bytes: In-memory bytes at which to start a new part file.
    """

    def __init__(self, dest_dir: str, schema: pa.Schema, tree: str, *,
                 target=ROW_GROUP_TARGETS, part_bytes: int = PART_TARGET_BYTES,
                 writer_options: Optional[dict] = None):
        if target is ROW_GROUP_TARGETS:
            target = ROW_GROUP_TARGETS.get(tree)
        os.makedirs(dest_dir, exist_ok=True)
        self.dest_dir = dest_dir
        self.schema = schema
        self.tree = tree
        self.target = target
        self.part_bytes = part_bytes
        opts = dict(WRITER_OPTIONS if writer_options is None else writer_options)
        stats = opts.get("write_statistics")
        if isinstance(stats, list):
            opts["write_statistics"] = [c for c in stats if c in schema.names]
        self.options = opts
        self.rows: List[dict] = []
        self._writer = None
        self._part = -1
        self._part_size = 0
        self._group = 0
        self._pending: List[pa.Table] = []
        self._pending_ids: List[str] = []
        self._pending_rows = 0
        self._pending_bytes = 0

    def add(self, podcast_id: str, table: pa.Table) -> None:
        """Append one podcast's rows."""
        if table.num_rows == 0:
            return
        if table.schema != self.schema:
            table = table.select(self.schema.names).cast(self.schema)
        n, size = table.num_rows, table.nbytes
        if self._pending and (
                self.target is None
                or self._pending_rows + n > self.target[0]
                or self._pending_bytes + size > self.target[1]):
            self._flush()
        self._pending.append(table)
        self._pending_ids.append(podcast_id)
        self._pending_rows += n
        self._pending_bytes += size

    def _flush(self) -> None:
        if not self._pending:
            return
        if self._writer is None or (
                self._part_size
                and self._part_size + self._pending_bytes > self.part_bytes):
            self._roll()
        group = pa.concat_tables(self._pending).combine_chunks()
        # One write_table call with row_group_size >= its rows is one group.
        self._writer.write_table(group, row_group_size=max(group.num_rows, 1))
        offset = 0
        for pid, t in zip(self._pending_ids, self._pending):
            self.rows.append({"podcast_id": pid, "tree": self.tree,
                              "part": part_name(self._part),
                              "row_group": self._group, "row_offset": offset,
                              "num_rows": t.num_rows})
            offset += t.num_rows
        self._group += 1
        self._part_size += self._pending_bytes
        self._pending, self._pending_ids = [], []
        self._pending_rows = self._pending_bytes = 0

    def _roll(self) -> None:
        if self._writer is not None:
            self._writer.close()
        self._part += 1
        self._group = 0
        self._part_size = 0
        path = os.path.join(self.dest_dir, part_name(self._part))
        self._writer = pq.ParquetWriter(path, self.schema, **self.options)

    def close(self) -> List[dict]:
        """Write what is pending, close the last part, return the map rows."""
        self._flush()
        if self._writer is not None:
            self._writer.close()
            self._writer = None
        return self.rows


def pack_sorted(src_parquet: str, dest_dir: str, tree: str,
                batch_size: int = 20_000, **kwargs) -> List[dict]:
    """
    Pack a Parquet file sorted by storage order into a tree.

    *src_parquet* must already be in storage order: by the dataset's cluster
    key, then ``podcast_id``, then the order rows should keep within a
    podcast. Streams, holding one row group's worth of podcasts at a time.
    """
    pf = pq.ParquetFile(src_parquet)
    schema = pf.schema_arrow
    if "podcast_id" not in schema.names:
        raise ValueError(f"{src_parquet} has no podcast_id column")
    out = TreeWriter(dest_dir, schema, tree, **kwargs)
    seen = set()
    pending: List[pa.RecordBatch] = []
    key = None

    def emit():
        if key in seen:
            raise ValueError(f"{src_parquet}: podcast {key!r} appears in two "
                             "separate runs; sort the input by podcast first")
        seen.add(key)
        out.add(key, pa.Table.from_batches(pending, schema=schema))

    for batch in pf.iter_batches(batch_size=batch_size):
        ids = batch.column("podcast_id").to_numpy(zero_copy_only=False)
        start = 0
        for i in range(1, len(ids) + 1):
            if i == len(ids) or ids[i] != ids[start]:
                k = ids[start]
                piece = batch.slice(start, i - start)
                if key is None or k == key:
                    key = k
                    pending.append(piece)
                else:
                    emit()
                    key, pending = k, [piece]
                start = i
    if key is not None:
        emit()
    return out.close()


def repack_tree(src_root: str, tree: str, dest_dir: str,
                shard_rows: Iterable[dict], **kwargs) -> List[dict]:
    """
    Rewrite one tree of an existing dataset in format 2.

    Podcasts are written in the order the source stores them (by part, row
    group and offset), and each podcast's rows keep their order, so the
    content is unchanged and only the grouping differs.

    Args:
        src_root: The source dataset's root directory.
        tree: Tree to rewrite.
        dest_dir: Directory for the new part files.
        shard_rows: The source's shard-map rows for *tree*, as dicts with
            ``podcast_id``, ``part``, ``row_group``, ``num_rows`` and
            optionally ``row_offset``.
    """
    from .shard_map import TREE_DIRS

    rows = sorted(shard_rows, key=lambda r: (r["part"], r["row_group"],
                                             r.get("row_offset") or 0))
    src_dir = os.path.join(src_root, TREE_DIRS[tree])
    out = None
    by_part: Dict[str, List[dict]] = {}
    for r in rows:
        by_part.setdefault(r["part"], []).append(r)
    for part in sorted(by_part):
        pf = pq.ParquetFile(os.path.join(src_dir, part))
        if out is None:
            out = TreeWriter(dest_dir, pf.schema_arrow, tree, **kwargs)
        group_cache = (None, None)
        for r in by_part[part]:
            g = r["row_group"]
            if group_cache[0] != g:
                group_cache = (g, pf.read_row_group(g))
            table = group_cache[1].slice(r.get("row_offset") or 0,
                                         r["num_rows"])
            out.add(r["podcast_id"], table)
    return out.close() if out is not None else []


def write_shard_map(rows: Iterable[dict], path: str) -> int:
    """
    Write shard-map rows to *path*, one row group per tree.

    Rows are sorted by tree, part, row group and offset, and ``row_offset`` is
    filled with 0 where absent, so a map is the same file whichever order the
    trees were built in.
    """
    rows = sorted(rows, key=lambda r: (r["tree"], r["part"], r["row_group"],
                                       r.get("row_offset") or 0))
    table = pa.table({
        name: [r.get(name) if name != "row_offset" else (r.get(name) or 0)
               for r in rows]
        for name in SHARD_MAP_SCHEMA.names}, schema=SHARD_MAP_SCHEMA)
    import pyarrow.compute as pc
    with pq.ParquetWriter(path, SHARD_MAP_SCHEMA, compression="zstd") as w:
        for tree in sorted(set(table.column("tree").to_pylist())):
            w.write_table(table.filter(pc.equal(table.column("tree"), tree)),
                          row_group_size=1 << 30)
    return table.num_rows


def _version_tuple(v: str):
    out = []
    for piece in str(v).split("."):
        digits = "".join(ch for ch in piece if ch.isdigit())
        out.append(int(digits) if digits else 0)
    return tuple(out)


def check_reader_version(manifest: dict, installed: str) -> None:
    """
    Raise if *manifest* needs a newer sporc than *installed*.

    ``sporc_min_version`` in ``manifest.json`` names the oldest sporc that reads
    the dataset correctly. A dataset in a newer layout format can look
    readable to an older client and come back wrong, so this refuses early.
    """
    from .exceptions import DatasetAccessError

    need = (manifest or {}).get("sporc_min_version")
    if need and _version_tuple(need) > _version_tuple(installed):
        raise DatasetAccessError(
            f"This dataset needs sporc>={need} (its manifest.json says so) and "
            f"sporc {installed} is installed. Older versions can misread its "
            f"layout. Upgrade with: pip install -U 'sporc>={need}'")
