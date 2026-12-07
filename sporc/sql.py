"""
SQL over the dataset, through DuckDB.

``SPORCDataset.duckdb()`` returns a DuckDB connection with a view for every
table in the layout, so a question that spans the corpus is one query rather
than a loop::

    con = ds.duckdb()
    con.sql('''
        SELECT e.topic_type, count(*) AS turns
        FROM turns t JOIN episodes e USING (episode_id)
        WHERE t.block_kind = 'content'
        GROUP BY 1 ORDER BY 2 DESC
    ''').df()

The views:

- ``episodes`` and ``podcasts``: the catalogs, limited to the loaded view when
  the dataset is pinned to a subset. ``episode_catalog`` and
  ``podcast_catalog`` are the same files unrestricted.
- ``turns``, ``turn_metrics``, ``acoustics``, ``episode_text`` (the episodes
  tree, with transcripts) and ``words``: the trees, over the part files that
  cover the view.
- every other ``metadata/*.parquet`` under its file name: ``speakers``,
  ``persons``, ``appearances``, ``guest_index`` and so on.

Views over trees read only part files already on disk unless the connection
was made with ``download=True``. Against the Hub that matters: one
``turns`` view over the whole corpus is tens of gigabytes. Which parts were
left out is logged.

DuckDB is optional: ``pip install duckdb``.
"""

import logging
import os
import re
from typing import TYPE_CHECKING, Dict, List, Optional

if TYPE_CHECKING:  # pragma: no cover
    from .parquet_backend import ParquetBackend

logger = logging.getLogger(__name__)

#: View name for each tree.
TREE_VIEWS: Dict[str, str] = {
    "turns_text": "turns",
    "turns_metrics": "turn_metrics",
    "acoustics": "acoustics",
    "episodes": "episode_text",
    "words": "words",
}

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _require_duckdb():
    try:
        import duckdb
    except ImportError:
        raise ImportError(
            "SQL access needs DuckDB, which is optional. Install it with: "
            "pip install duckdb")
    return duckdb


def _quote_path(path: str) -> str:
    return "'" + path.replace("'", "''") + "'"


def _path_list(paths: List[str]) -> str:
    return "[" + ", ".join(_quote_path(p) for p in paths) + "]"


def connect(backend: "ParquetBackend", *, database: str = ":memory:",
            download: bool = False, threads: Optional[int] = None):
    """
    A DuckDB connection with a view per table; see the module docstring.

    Args:
        database: Passed to ``duckdb.connect``. The default keeps nothing on
            disk; the views read the Parquet in place either way.
        download: Let tree views fetch part files that are not yet local.
        threads: DuckDB worker threads. Defaults to DuckDB's own choice.
    """
    duckdb = _require_duckdb()
    con = duckdb.connect(database)
    if threads is not None:
        con.execute(f"SET threads = {int(threads)}")

    # The restriction, as a table the views can join against.
    pinned = backend._restrict is not None
    if pinned:
        import pyarrow as pa
        pins = pa.table({"podcast_id": pa.array(sorted(backend._restrict),
                                                pa.string())})
        con.register("_sporc_view_podcasts", pins)

    _catalog_views(backend, con, pinned)
    _tree_views(backend, con, pinned, download)
    return con


def _catalog_views(backend, con, pinned: bool) -> None:
    meta = backend._meta_dir
    names = sorted(n for n in os.listdir(meta)
                   if n.endswith(".parquet") and not n.startswith("_"))
    for fname in names:
        stem = fname[:-len(".parquet")]
        if not _IDENT.match(stem):
            logger.info("Skipping %s: not usable as a view name", fname)
            continue
        path = os.path.join(meta, fname)
        con.execute(f'CREATE VIEW "{stem}" AS SELECT * FROM '
                    f"read_parquet({_quote_path(path)})")

    for view, stem in (("episodes", "episode_catalog"),
                       ("podcasts", "podcast_catalog")):
        if stem + ".parquet" not in names:
            continue
        where = (" WHERE podcast_id IN (SELECT podcast_id FROM "
                 "_sporc_view_podcasts)") if pinned else ""
        con.execute(f'CREATE VIEW "{view}" AS SELECT * FROM "{stem}"{where}')


def _tree_views(backend, con, pinned: bool, download: bool) -> None:
    from .exceptions import DatasetAccessError

    try:
        smap = backend.shard_map
    except DatasetAccessError:
        logger.info("No shard map, so no tree views")
        return
    ids = backend.resolve_podcast_ids(None)
    for tree, view in TREE_VIEWS.items():
        try:
            parts = smap.parts_for(tree, ids)
        except Exception:  # a tree the shard map does not have
            parts = []
        if not parts:
            continue
        paths, missing = [], 0
        for part in parts:
            rel = smap.relpath(tree, part)
            if download:
                path = backend._source.path(rel)
            elif backend._source.exists_locally(rel):
                path = os.path.join(backend._source.root, rel)
            else:
                path = None
            if path is None:
                missing += 1
            else:
                paths.append(path)
        if missing:
            logger.warning(
                "View %s covers %d of %d part files; the rest are not on "
                "disk. Connect with download=True, or prefetch a subset, to "
                "include them.", view, len(paths), len(parts))
        if not paths:
            continue
        from . import schema
        filt = ""
        if pinned and tree in schema.TREE_HAS_PODCAST_ID:
            filt = (" WHERE podcast_id IN (SELECT podcast_id FROM "
                    "_sporc_view_podcasts)")
        con.execute(f'CREATE VIEW "{view}" AS SELECT * FROM read_parquet('
                    f"{_path_list(paths)}, union_by_name = true){filt}")
