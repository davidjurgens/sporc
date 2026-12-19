"""
Parquet-based backend for the SPORC dataset.

Loads in-memory indexes from pre-built Parquet catalog files and reads
per-podcast partitioned data on demand, providing O(1) lookups by podcast,
hostname, and category.
"""

import hashlib
import json
import logging
import os
import pickle
import random
import re
import time
import warnings
from collections import OrderedDict
from typing import Any, Callable, Dict, Iterable, List, Optional

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from . import filters
from .catalog_store import (
    EpisodeCatalog,
    as_pylist,
    file_signature,
    mapped_table,
    resolve_cache_dir,
)
from .episode import Episode
from .exceptions import DatasetAccessError, IndexNotBuiltError, NotFoundError
from .persons import PersonMixin
from .podcast import Podcast
from .source import DataSource, LocalDataSource
from .turn import Turn

logger = logging.getLogger(__name__)

# Version tag embedded in the cache so that code changes automatically
# invalidate stale caches.
_CACHE_VERSION = 5

# The catalogs the pickled index cache is derived from. Only these are hashed
# to validate it: hashing every file in metadata/ made a cache check cost as
# much as reading a large side table, and none of the others feed the cache.
_INDEXED_CATALOGS = ("podcast_catalog.parquet", "episode_catalog.parquet",
                     "category_index.parquet", "hostname_index.parquet")

# Podcast episode-partitions held in memory, as Arrow tables. Bounded by count
# and by size, whichever binds first, because the partitions carry full
# transcripts: a large show's run to tens of megabytes, a small one's to a few
# kilobytes, and a count alone either thrashes on small shows or holds far too
# much of large ones.
_EPISODE_PARTITION_CACHE_SIZE = 64
_EPISODE_PARTITION_CACHE_BYTES = 256 << 20

# Row groups held in memory, keyed on (tree, podcast_id). Without this, reading
# a podcast's episodes re-read its turns and its acoustics once per episode --
# 80 row-group reads for a 40-episode show instead of 2. Kept smaller than the
# episode cache because a podcast's acoustics run to tens of megabytes, and
# because two entries already cover the common case of turns plus acoustics for
# the podcast being iterated.
_TREE_CACHE_SIZE = 4

# Open ``pq.ParquetFile`` handles held in memory, keyed on path. Constructing
# one parses the file footer -- about 12 ms against a packed part file, versus
# 0.1 ms for the row-group read itself -- so rebuilding a handle per call made
# the footer parse dominate. Neighbouring podcasts share a part file (the parts
# are ordered by category), so caching the handle lets a whole part's worth of
# podcasts reuse a single footer parse. Bounded because each handle keeps a file
# descriptor open.
_PARQUET_HANDLE_CACHE_SIZE = 16

# Everything search_episodes() knows how to filter on. Anything else is a
# mistake on the caller's part and is refused rather than ignored.
_EPISODE_CRITERIA = frozenset({
    "min_duration", "max_duration", "min_speakers", "max_speakers",
    "host_name", "guest_name", "category", "subcategory", "language",
    "podcast_name", "podcast_id",
    "min_overlap_prop_duration", "max_overlap_prop_duration",
    # Generic filters: any catalog column, the podcast catalog through
    # podcast_where, and a publication-date range.
    "where", "podcast_where", "start_date", "end_date", "date_column",
    "podcast_ids", "episode_ids",
})

# What search_podcasts() filters on.
_PODCAST_CRITERIA = frozenset({
    "where", "category", "subcategory", "host_name", "guest_name",
    "podcast_name", "language", "podcast_ids",
})


def _missing(value: Any) -> bool:
    return value is None or (isinstance(value, float) and value != value)


def _text(value: Any, default: str = "") -> str:
    """*value* as a string, with null and NaN read as *default*, not "None"."""
    return default if _missing(value) else str(value)


def _number(value: Any, default: float) -> float:
    """*value* as a float, with null, NaN and junk read as *default*."""
    if _missing(value):
        return default
    try:
        out = float(value)
    except (TypeError, ValueError):
        return default
    return default if out != out else out


def _extra(row: Dict[str, Any], known: frozenset) -> Optional[Dict[str, Any]]:
    """The entries of *row* that no dataclass field accounts for."""
    out = {k: v for k, v in row.items() if k not in known}
    return out or None


def _known_columns(*tables: str, also=()) -> frozenset:
    from . import schema

    names = set(also)
    for t in tables:
        names.update(schema.COLUMNS[t])
    return frozenset(names)


_KNOWN: Dict[str, frozenset] = {}


def _known_episode_columns() -> frozenset:
    if "episodes" not in _KNOWN:
        _KNOWN["episodes"] = _known_columns(
            "episodes", "episodes_full", also=("podcast_id", "episode_id"))
    return _KNOWN["episodes"]


def _known_podcast_columns() -> frozenset:
    if "podcasts" not in _KNOWN:
        _KNOWN["podcasts"] = _known_columns("podcasts")
    return _KNOWN["podcasts"]


def _known_turn_columns() -> frozenset:
    if "turns" not in _KNOWN:
        _KNOWN["turns"] = _known_columns(
            "turns", "acoustics",
            also=("word_count", "mp3_url", "person_id", "podcast_id",
                  "episode_id", "turn_count_audio"))
    return _KNOWN["turns"]


def _to_epoch_ms(value: Any) -> float:
    """A date-like value as epoch milliseconds (UTC when naive)."""
    if isinstance(value, (int, float, np.integer, np.floating)):
        v = float(value)
        return v * 1000.0 if abs(v) < 1e11 else v
    import pandas as pd

    ts = pd.Timestamp(value)
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    return (ts - pd.Timestamp(0, tz="UTC")) / pd.Timedelta(milliseconds=1)


def _end_bound_ms(value: Any):
    """
    Upper date bound as ``(ms, inclusive)``.

    A bare date covers the whole of that day, so ``end_date="2021-06-30"``
    includes an episode published that afternoon. Anything with a time of day
    is taken literally.
    """
    import datetime as _dt

    is_day = (isinstance(value, _dt.date) and not isinstance(value, _dt.datetime)) \
        or (isinstance(value, str) and len(value.strip()) == 10)
    if is_day:
        return _to_epoch_ms(value) + 86_400_000.0, False
    return _to_epoch_ms(value), True


class ParquetBackend(PersonMixin):
    """
    Backend that reads from a partitioned Parquet layout produced by
    ``scripts/convert_to_parquet.py``.

    At startup it loads podcast-level dict indexes (one entry per podcast) for
    O(1) lookups by id, title, category and hostname. The catalogs themselves
    are memory-mapped Arrow tables opened on first use, and episode lookups go
    through numpy arrays derived from them -- nothing is a Python object per
    episode, which is what lets the same code serve ten million episodes.

    The first load writes these caches next to the catalogs (or under the user
    cache directory when the dataset is read-only); later loads reuse them.
    """

    def __init__(self, data_dir: str,
                 source: Optional["DataSource"] = None,
                 load_audio_features: bool = False) -> None:
        start = time.time()
        self.data_dir = data_dir
        self.load_audio_features = load_audio_features
        self._meta_dir = os.path.join(data_dir, "metadata")
        # Resolves per-podcast partitions. A HubDataSource fetches them on
        # demand; the default reads whatever is already on disk.
        self._source = source if source is not None else LocalDataSource(data_dir)
        # podcast_id -> (Arrow rows, {episode_id: row}); see _episode_partition.
        self._episode_partition_cache: "OrderedDict[str, Any]" = OrderedDict()
        self._episode_cache_bytes = 0
        # (tree, part, row_group) -> (row group, {podcast_id: slice});
        # see _read_tree.
        self._tree_cache: "OrderedDict[Any, Any]" = OrderedDict()
        # path -> open pq.ParquetFile handle; see _open_parquet.
        self._parquet_file_cache: "OrderedDict[str, Any]" = OrderedDict()
        # (tree, podcast_id) -> {episode_id: row positions}; see _episode_rows_in.
        self._turn_group_cache: "OrderedDict[Any, Any]" = OrderedDict()

        if not os.path.isdir(self._meta_dir):
            raise DatasetAccessError(
                f"Parquet metadata directory not found: {self._meta_dir}. "
                "Run scripts/convert_to_parquet.py first."
            )

        # Where derived caches go: metadata/ when it is writable, otherwise a
        # per-dataset directory under the user cache. None when neither works.
        self._cache_dir = resolve_cache_dir(self._meta_dir)

        # The catalogs as Arrow, memory-mapped from an IPC copy; see
        # sporc/catalog_store.py. Opened on first use.
        self._podcast_table = None
        self._episode_catalog = None
        # Boolean mask over episode rows for the current restriction, built on
        # first use and dropped whenever the restriction changes.
        self._restrict_mask = None
        self._num_episodes_total: int = 0

        # pandas copies of the catalogs, built only when something asks for a
        # DataFrame. Nothing in the backend's own paths needs them any more.
        self._podcast_df = None
        self._episode_df = None
        # The full episode catalog converted to row dicts, cached because
        # iterate_episodes()/get_all_episodes() ask for it repeatedly and
        # turning ~1.1M rows into dicts is the costly part; see
        # _all_episode_records. Reflects the current restrict view, so
        # restrict_to_podcasts clears it.
        self._episode_records_cache: Optional[List[Dict[str, Any]]] = None
        self._num_podcasts: int = 0
        self._num_episodes: int = 0

        # When set, the bulk-access surface (get_all_podcast_ids, unfiltered
        # search_episodes, the num_* counts) is limited to these podcast ids.
        # Used to pin a dataset to a prefetched subset; see restrict_to_podcasts.
        self._restrict: Optional[frozenset] = None

        # Lazy-loaded indexes for search / metrics
        self._speaker_index_df = None
        self._host_index_df = None
        self._host_episode_index_df = None
        self._guest_index_df = None
        self._guest_episode_index_df = None
        self._episode_metrics_df = None
        self._search_db_con = None
        # Whether the optional turn-text database is attached alongside the
        # search index. Set when the search database is opened.
        self._has_text_db = False

        # Whether the pickled index cache has been checked against the
        # catalogs it was built from.
        self._cache_validated = False

        # Which optional layers (speakers, persons, words, ...) exist; see
        # has_layer.
        self._layers: Dict[str, bool] = {}
        # tree -> Arrow schema of its parts (or None); see tree_schema.
        self._tree_schemas: Dict[str, Any] = {}
        # Optional person-layer tables and their key indexes; see persons.py.
        self._person_tables: Dict[str, Any] = {}
        self._person_indexes: Dict[Any, Any] = {}

        # Podcasts already reported as having no turns partition, so the
        # warning fires once per podcast rather than once per episode.
        self._missing_turns_warned: set = set()
        self._turn_partition_exists: Dict[str, bool] = {}
        self._turn_episode_ids: Dict[str, frozenset] = {}

        # Locates each podcast's row group within the packed part files. Loaded
        # on first use, and per tree, so a session that never touches acoustics
        # never pays for that tree's entries.
        self._shard_map = None

        # Before any cache: a dataset may need a newer reader than this one,
        # and an older reader can misread a newer layout without erroring.
        self._check_reader_version()

        cache_idx = os.path.join(self._cache_dir or self._meta_dir,
                                 "_index_cache.pkl")
        self._lookups_path = cache_idx[:-len(".pkl")] + ".lookups.pkl"
        self._cache_key: Optional[str] = None
        if self._load_cache(cache_idx):
            elapsed = time.time() - start
            logger.info(
                "ParquetBackend loaded from cache in %.2fs  "
                "(%s podcasts, %s episodes)",
                elapsed,
                f"{self._num_podcasts:,}",
                f"{self._num_episodes:,}",
            )
            return

        # --- Build from Parquet files ---
        self._build_indexes()

        # Save cache for fast subsequent loads
        self._save_cache(cache_idx)

        elapsed = time.time() - start
        logger.info(
            "ParquetBackend loaded in %.2fs  (%s podcasts, %s episodes)",
            elapsed,
            f"{self._num_podcasts:,}",
            f"{self._num_episodes:,}",
        )

    # ------------------------------------------------------------------
    # Catalog access
    # ------------------------------------------------------------------
    def metadata_path(self, name: str, *, required: bool = True
                      ) -> Optional[str]:
        """
        Local path to the catalog *name*, fetching it if the source allows.

        Routed through ``self._source`` rather than probing ``metadata/``
        directly. That matters for a lazily-loaded dataset: a catalog that ships
        with the corpus but was not among the files downloaded at construction
        is fetched here rather than reported as missing, which is what used to
        happen and read like the dataset was incomplete.

        Args:
            name: Catalog name, e.g. ``"guest_index"``. Aliases are accepted.
            required: Raise if it cannot be resolved, rather than returning None.

        Raises:
            IndexNotBuiltError: when *required* and the catalog is unavailable.
        """
        from . import schema

        canonical = schema.resolve_table(name)
        rel = schema.catalog_file(canonical)
        path = self._source.path(rel)
        if path is None and required:
            raise IndexNotBuiltError(
                f"{schema.catalog_label(canonical)} not found at "
                f"{os.path.join(self.data_dir, rel)}. "
                f"{schema.catalog_hint(canonical, self.data_dir)}"
            )
        return path

    def read_catalog(self, name: str, columns: Optional[List[str]] = None):
        """
        Read a metadata catalog as an Arrow table.

        Unlike the per-podcast trees, catalogs are single files and small -- the
        guest index is a megabyte -- so this reads the whole thing. Pass
        *columns* to project.
        """
        from . import schema

        canonical = schema.resolve_table(name)
        cols = schema.validate_columns(canonical, columns)
        path = self.metadata_path(canonical)
        logger.info("Loading %s from %s", canonical, path)
        return pq.read_table(path, columns=cols)

    def _ensure_catalog_df(self, attr: str, name: str) -> None:
        """
        Materialize a catalog into ``self.<attr>`` on first access.

        One implementation for what used to be eight near-identical loaders,
        each with its own path join and existence probe. They differed only in
        which attribute they filled and what they said when the file was
        missing, and both of those are data.
        """
        if getattr(self, attr) is not None:
            return
        setattr(self, attr, self.read_catalog(name).to_pandas())

    # ------------------------------------------------------------------
    # The catalogs as Arrow
    # ------------------------------------------------------------------
    @property
    def podcast_table(self) -> pa.Table:
        """The podcast catalog, memory-mapped. Row order matches ``_pid_to_idx``."""
        if self._podcast_table is None:
            path = self.metadata_path("podcasts")
            self._podcast_table = mapped_table(path, self._cache_dir,
                                               "podcast_catalog")
        return self._podcast_table

    @property
    def episode_catalog(self) -> EpisodeCatalog:
        """
        The episode catalog and its lookup indexes, opened on first use.

        Memory-mapped, so opening it costs the same at 1 million episodes as at
        10 million; see :mod:`sporc.catalog_store`.
        """
        if self._episode_catalog is None:
            ep_path = self.metadata_path("episodes")
            table = mapped_table(ep_path, self._cache_dir, "episode_catalog")
            pc_path = self.metadata_path("podcasts")
            stamp = f"{file_signature(ep_path)}|{file_signature(pc_path)}"
            self._episode_catalog = EpisodeCatalog(
                table, list(self._pid_to_idx), self._cache_dir, stamp)
        return self._episode_catalog

    @property
    def episode_table(self) -> pa.Table:
        """The episode catalog as an Arrow table (memory-mapped)."""
        return self.episode_catalog.table

    # ------------------------------------------------------------------
    # Lazy DataFrame access
    #
    # Kept for callers that want pandas. The backend itself filters and looks
    # up through the Arrow tables above, so these are never built unless asked
    # for -- at ten million episodes the DataFrame is gigabytes.
    # ------------------------------------------------------------------
    def _ensure_podcast_df(self):
        """Materialize the podcast DataFrame on first access."""
        if self._podcast_df is not None:
            return
        self._podcast_df = self.podcast_table.to_pandas()

    def _ensure_episode_df(self):
        """Materialize the episode DataFrame on first access."""
        if self._episode_df is not None:
            return
        self._episode_df = self.episode_table.to_pandas()

    # ------------------------------------------------------------------
    # Cache helpers
    # ------------------------------------------------------------------
    @staticmethod
    def _indexed_files(meta_dir: str) -> List[str]:
        return [n for n in _INDEXED_CATALOGS
                if os.path.exists(os.path.join(meta_dir, n))]

    @staticmethod
    def _stat_signature(meta_dir: str) -> str:
        """
        Cheap size+mtime signature of the catalogs the index cache comes from.

        Only meaningful on the machine that wrote it: ``snapshot_download``
        rewrites mtimes, so this is used purely to skip re-hashing files that
        this machine has already verified.
        """
        parts = []
        for name in ParquetBackend._indexed_files(meta_dir):
            st = os.stat(os.path.join(meta_dir, name))
            parts.append(f"{name}:{st.st_size}:{st.st_mtime_ns}")
        return hashlib.md5("|".join(parts).encode()).hexdigest()

    @staticmethod
    def _fingerprint(meta_dir: str) -> str:
        """
        Content hash of the catalogs the index cache comes from.

        Content-based rather than mtime-based so that a cache built elsewhere
        (notably the one shipped with the dataset) still validates after a
        fresh download, which rewrites every mtime.
        """
        h = hashlib.sha256()
        for name in ParquetBackend._indexed_files(meta_dir):
            p = os.path.join(meta_dir, name)
            h.update(f"{name}:{os.path.getsize(p)}".encode())
            with open(p, "rb") as f:
                for chunk in iter(lambda: f.read(1 << 22), b""):
                    h.update(chunk)
        return h.hexdigest()

    def _cache_matches_data(self, cache: Dict[str, Any], cache_path: str) -> bool:
        """Check a loaded cache against the Parquet files it was built from."""
        stat_sig = self._stat_signature(self._meta_dir)
        if cache.get("stat_signature") == stat_sig:
            return True
        if cache.get("fingerprint") != self._fingerprint(self._meta_dir):
            logger.info("Parquet files changed, rebuilding cache")
            return False
        # Content is identical but stats differ (e.g. right after a download).
        # Re-stamp so later loads take the cheap path instead of re-hashing.
        cache["stat_signature"] = stat_sig
        try:
            with open(cache_path, "wb") as f:
                pickle.dump(cache, f, protocol=pickle.HIGHEST_PROTOCOL)
        except OSError as e:
            logger.debug("Could not re-stamp index cache: %s", e)
        return True

    def _load_cache(self, cache_path: str) -> bool:
        """Load pre-built podcast-level indexes from the pickle cache."""
        if not os.path.exists(cache_path):
            return False
        try:
            with open(cache_path, "rb") as f:
                cache = pickle.load(f)
            if cache.get("version") != _CACHE_VERSION:
                logger.info("Cache version mismatch, rebuilding")
                return False
            if not self._cache_matches_data(cache, cache_path):
                return False
            logger.info("Loading indexes from cache %s", cache_path)
            self._pid_to_idx = cache["pid_to_idx"]
            # The title, category and hostname maps live in a second file
            # and load on first use; see _lookup.
            self._cache_key = cache["fingerprint"]
            self._manifest = cache["manifest"]
            self._num_podcasts = cache["num_podcasts"]
            self._num_episodes = cache["num_episodes"]
            self._num_episodes_total = self._num_episodes
            self._cache_validated = True
            return True
        except Exception as e:
            logger.warning("Failed to load cache: %s", e)
            return False

    def _save_cache(self, cache_path: str) -> None:
        """Persist the podcast-level indexes to pickle."""
        fingerprint = self._fingerprint(self._meta_dir)
        self._cache_key = fingerprint
        cache = {
            "version": _CACHE_VERSION,
            "fingerprint": fingerprint,
            "stat_signature": self._stat_signature(self._meta_dir),
            "pid_to_idx": self._pid_to_idx,
            "manifest": self._manifest,
            "num_podcasts": self._num_podcasts,
            "num_episodes": self._num_episodes,
        }
        try:
            with open(cache_path, "wb") as f:
                pickle.dump(cache, f, protocol=pickle.HIGHEST_PROTOCOL)
            logger.info("Saved index cache to %s", cache_path)
            self._cache_validated = True
        except Exception as e:
            logger.warning("Failed to save index cache: %s", e)
        self._save_lookups()

    # ------------------------------------------------------------------
    # Lookup maps, loaded on first use
    #
    # Title, category and hostname maps serve name and category searches
    # only, and at a million podcasts unpickling them is about half of
    # startup. They are kept in a second file, stamped with the main cache's
    # fingerprint, and read the first time one of them is used.
    # ------------------------------------------------------------------
    _LOOKUP_KEYS = ("title_lower_to_pid", "category_to_pids",
                    "hostname_to_pids")

    def _lookup(self, key: str):
        lookups = self.__dict__.get("_lookups")
        if lookups is None or key not in lookups:
            self._load_lookups()
            lookups = self.__dict__["_lookups"]
        return lookups[key]

    def _set_lookup(self, key: str, value) -> None:
        self.__dict__.setdefault("_lookups", {})[key] = value

    _title_lower_to_pid = property(
        lambda self: self._lookup("title_lower_to_pid"),
        lambda self, v: self._set_lookup("title_lower_to_pid", v))
    _category_to_pids = property(
        lambda self: self._lookup("category_to_pids"),
        lambda self, v: self._set_lookup("category_to_pids", v))
    _hostname_to_pids = property(
        lambda self: self._lookup("hostname_to_pids"),
        lambda self, v: self._set_lookup("hostname_to_pids", v))

    def _load_lookups(self) -> None:
        path = getattr(self, "_lookups_path", None)
        key = getattr(self, "_cache_key", None)
        if path and key and os.path.exists(path):
            try:
                with open(path, "rb") as f:
                    saved = pickle.load(f)
                if saved.get("fingerprint") == key and all(
                        k in saved for k in self._LOOKUP_KEYS):
                    lookups = self.__dict__.setdefault("_lookups", {})
                    for k in self._LOOKUP_KEYS:
                        lookups.setdefault(k, saved[k])
                    return
            except Exception as e:
                logger.debug("Could not read %s: %s", path, e)
        self._build_lookup_indexes()
        self._save_lookups()

    def _save_lookups(self) -> None:
        path = getattr(self, "_lookups_path", None)
        key = getattr(self, "_cache_key", None)
        lookups = self.__dict__.get("_lookups") or {}
        if not path or not key or not all(k in lookups
                                         for k in self._LOOKUP_KEYS):
            return
        try:
            with open(path, "wb") as f:
                pickle.dump(dict(lookups, fingerprint=key), f,
                            protocol=pickle.HIGHEST_PROTOCOL)
        except OSError as e:
            logger.debug("Could not save %s: %s", path, e)

    # ------------------------------------------------------------------
    # Index building (first load)
    # ------------------------------------------------------------------
    def _build_indexes(self) -> None:
        """
        Build the podcast-level indexes from the catalog files.

        Episode-level lookups are not built here. They come from the
        memory-mapped episode catalog (:attr:`episode_catalog`) on first use,
        so a session that never looks an episode up never pays for them, and
        none of them is a Python object per episode.
        """
        meta_dir = self._meta_dir

        # --- Podcast catalog ---
        pc_table = self.podcast_table
        self._num_podcasts = pc_table.num_rows
        pc_pids = as_pylist(pc_table.column("podcast_id"))
        self._pid_to_idx: Dict[str, int] = dict(zip(pc_pids,
                                                    range(len(pc_pids))))

        # --- Episode count, from the footer: no rows are read ---
        ec_path = os.path.join(meta_dir, "episode_catalog.parquet")
        self._num_episodes = pq.ParquetFile(ec_path).metadata.num_rows
        self._num_episodes_total = self._num_episodes

        self._build_lookup_indexes()

        # --- Load manifest ---
        manifest_path = os.path.join(self.data_dir, "manifest.json")
        if os.path.exists(manifest_path):
            with open(manifest_path) as f:
                self._manifest = json.load(f)
        else:
            self._manifest = {}

    def _build_lookup_indexes(self) -> None:
        """Title, category and hostname maps, from the catalogs."""
        meta_dir = self._meta_dir
        pc_table = self.podcast_table
        pc_pids = as_pylist(pc_table.column("podcast_id"))
        pc_titles = as_pylist(pc_table.column("pod_title"))
        self._title_lower_to_pid = {
            (title or "").lower(): pid for pid, title in zip(pc_pids, pc_titles)
        }

        # --- Category index ---
        ci_path = os.path.join(meta_dir, "category_index.parquet")
        logger.info("Loading category index from %s", ci_path)
        ci_table = pq.read_table(ci_path)
        ci_cats = as_pylist(ci_table.column("category"))
        ci_pids = as_pylist(ci_table.column("podcast_id"))
        by_category: Dict[str, set] = {}
        for cat, pid in zip(ci_cats, ci_pids):
            by_category.setdefault(cat, set()).add(pid)
        self._category_to_pids = by_category

        # --- Hostname index ---
        hi_path = os.path.join(meta_dir, "hostname_index.parquet")
        logger.info("Loading hostname index from %s", hi_path)
        hi_table = pq.read_table(hi_path)
        hi_hosts = as_pylist(hi_table.column("hostname"))
        hi_pids = as_pylist(hi_table.column("podcast_id"))
        by_host: Dict[str, set] = {}
        for host, pid in zip(hi_hosts, hi_pids):
            by_host.setdefault(host, set()).add(pid)
        self._hostname_to_pids = by_host

    # ------------------------------------------------------------------
    # Podcast lookups
    # ------------------------------------------------------------------
    def _check_reader_version(self) -> None:
        from . import __version__
        from .layout import check_reader_version

        path = os.path.join(self.data_dir, "manifest.json")
        try:
            with open(path) as f:
                manifest = json.load(f)
        except (OSError, ValueError):
            return
        check_reader_version(manifest, __version__)

    def get_podcast_by_name(self, name: str) -> Dict[str, Any]:
        """
        Lookup a podcast by title (exact, then case-insensitive, then partial).

        Returns:
            Dict with podcast catalog fields.

        Raises:
            NotFoundError: if no match is found.
        """
        name_lower = name.lower()

        # Exact (case-insensitive)
        pid = self._title_lower_to_pid.get(name_lower)
        if pid is not None:
            return self._podcast_row_to_dict(self._pid_to_idx[pid])

        # Partial match
        for title_lower, pid in self._title_lower_to_pid.items():
            if name_lower in title_lower:
                return self._podcast_row_to_dict(self._pid_to_idx[pid])

        raise NotFoundError(f"Podcast '{name}' not found")

    def get_podcast_by_id(self, podcast_id: str) -> Dict[str, Any]:
        """Lookup a podcast by its podcast_id."""
        idx = self._pid_to_idx.get(podcast_id)
        if idx is None:
            raise NotFoundError(f"Podcast id '{podcast_id}' not found")
        return self._podcast_row_to_dict(idx)

    @property
    def shard_map(self):
        """The podcast -> (part, row group) index, loaded on first use."""
        if self._shard_map is None:
            from .shard_map import ShardMap

            from .layout import SHARD_MAP_FILES

            # Format 2 (packed row groups) names its map differently, so that
            # sporc before 1.4 errors on its first tree read rather than
            # misread it.
            path = self._source.path(f"metadata/{SHARD_MAP_FILES[2]}")
            if path is None:
                path = self._source.path(f"metadata/{SHARD_MAP_FILES[1]}")
            if path is None:
                raise DatasetAccessError(
                    "metadata/shard_map.parquet is missing. It is required from "
                    "dataset version 1.1 onward, which packs podcasts into "
                    "shared part files. If you are pointing at a version 1.0 "
                    "copy of the data, install sporc<1.1 or fetch the current "
                    "dataset."
                )
            self._shard_map = ShardMap(path)
        return self._shard_map

    def _open_parquet(self, path: str):
        """
        Return a cached ``pq.ParquetFile`` for *path*, opening one on a miss.

        The handle parses the footer on construction, which is the expensive
        part of a row-group read; caching it lets every podcast packed into the
        same part file share one parse. See ``_PARQUET_HANDLE_CACHE_SIZE``.
        """
        handle = self._parquet_file_cache.get(path)
        if handle is not None:
            self._parquet_file_cache.move_to_end(path)
            return handle
        handle = pq.ParquetFile(path)
        self._parquet_file_cache[path] = handle
        while len(self._parquet_file_cache) > _PARQUET_HANDLE_CACHE_SIZE:
            self._parquet_file_cache.popitem(last=False)
        return handle

    def _read_tree(self, tree: str, podcast_id: str,
                   columns: Optional[List[str]] = None):
        """
        Read one podcast's rows from *tree*, or None if it has none there.

        A podcast's rows sit in one row group, alone or in a contiguous run
        beside other podcasts', so this reads that group rather than the whole
        part file and slices the podcast out of it. A full read fetches the part in full on
        first touch and it stays in the local cache, which means the next
        podcast in the same file costs nothing -- and neighbouring podcasts
        share a file because the parts are ordered by category. A column-
        projected read of a part not yet on disk instead range-reads just this
        podcast's row group, so a per-podcast probe does not download the whole
        part to keep one group's worth of one column.
        """
        loc = self.shard_map.locate(tree, podcast_id)
        if loc is None:
            return None
        rel = self.shard_map.relpath(tree, loc.part)

        # Cached on the full row group, so a request for a subset of columns
        # neither reads from nor writes to the cache. Serving a projection from
        # a cached full read would be free, but storing one would let a
        # single-column probe -- _episode_ids_with_turns does exactly that --
        # shadow the full table for every later reader.
        #
        # Episodes are excluded: _read_podcast_episodes_partition already caches
        # them, parsed, and holding the row group here as well would keep every
        # transcript in memory twice over the largest tree in the corpus.
        cacheable = columns is None and tree != "episodes"
        # Keyed on the row group, not the podcast, so the podcasts packed into
        # one group share a single read.
        key = (tree, loc.part, loc.row_group)
        if cacheable:
            hit = self._tree_cache.get(key)
            if hit is not None:
                self._tree_cache.move_to_end(key)
                return self._cached_slice(hit, podcast_id, loc)

        # Only projections range-read, and only when the part isn't already
        # local: a full read still wants the whole part on disk and cached, and
        # a projection of a part we already hold is free to read locally. This
        # is the non-cacheable branch, so declining to persist the file costs a
        # later reader nothing it would have kept.
        if columns is not None and not self._source.exists_locally(rel):
            table = self._source.read_row_group_columns(
                rel, loc.row_group, columns)
        else:
            path = self._source.path(rel)
            if path is None:
                return None
            table = self._open_parquet(path).read_row_group(loc.row_group,
                                                            columns=columns)
        if table is None:
            return None

        if cacheable:
            entry = (table, {})
            self._tree_cache[key] = entry
            while len(self._tree_cache) > _TREE_CACHE_SIZE:
                self._tree_cache.popitem(last=False)
            return self._cached_slice(entry, podcast_id, loc)
        return self._podcast_slice(table, loc)

    def _cached_slice(self, entry, podcast_id: str, loc):
        """
        A podcast's slice of a cached row group, the same object every time.

        :meth:`_episode_rows_in` keys its per-episode index on the identity of
        the table it was handed, so a fresh slice per call would rebuild it.
        """
        table, slices = entry
        got = slices.get(podcast_id)
        if got is None:
            got = slices[podcast_id] = self._podcast_slice(table, loc)
        return got

    @staticmethod
    def _podcast_slice(table, loc):
        """One podcast's rows out of its row group: zero-copy, often all of it."""
        if loc.row_offset == 0 and table.num_rows == loc.num_rows:
            return table
        return table.slice(loc.row_offset, loc.num_rows)

    def _episode_rows_in(self, tree: str, podcast_id: str, table
                         ) -> Dict[str, np.ndarray]:
        """
        Row positions of each episode within one podcast's *tree* table.

        Computed with one sort and cached alongside the row-group cache, so the
        episodes of a podcast are each a ``take`` rather than a filter over all
        of the podcast's rows.
        """
        key = (tree, podcast_id)
        hit = self._turn_group_cache.get(key)
        if hit is not None and hit[0] is table:
            self._turn_group_cache.move_to_end(key)
            return hit[1]
        import pyarrow.compute as pc

        enc = pc.dictionary_encode(table.column("episode_id")).combine_chunks()
        codes = enc.indices.to_numpy(zero_copy_only=False)
        names = enc.dictionary.to_pylist()
        order = np.argsort(codes, kind="stable")
        bounds = np.searchsorted(codes[order], np.arange(len(names) + 1))
        groups = {name: order[bounds[i]:bounds[i + 1]]
                  for i, name in enumerate(names)}
        self._turn_group_cache[key] = (table, groups)
        while len(self._turn_group_cache) > _TREE_CACHE_SIZE:
            self._turn_group_cache.popitem(last=False)
        return groups

    def has_layer(self, name: str) -> bool:
        """
        Whether the dataset carries the optional layer *name*.

        ``"speakers"``, ``"persons"``, ``"person_shows"``, ``"appearances"``
        and ``"speaker_embeddings"`` are files under ``metadata/``; ``"words"``
        is a tree. Answered from what is on disk and the shard map, never by
        asking the Hub for a file SPoRC does not have, and remembered.
        """
        known = self._layers.get(name)
        if known is None:
            if name == "words":
                try:
                    known = bool(self.shard_map.podcast_ids("words"))
                except Exception:  # no shard map: no trees at all
                    known = False
            else:
                from . import schema
                known = self._source.exists_locally(schema.catalog_file(name))
            self._layers[name] = known
        return known

    def words_for_episode(self, podcast_id: str, episode_id: str):
        """One episode's word timings as a DataFrame, or None without them."""
        table = self._read_tree("words", podcast_id)
        if table is None:
            return None
        rows = self._episode_rows_in("words", podcast_id, table).get(episode_id)
        if rows is None:
            rows = np.array([], dtype=np.int64)
        df = table.take(pa.array(rows, type=pa.int64())).to_pandas()
        keys = [k for k in ("start", "turn_count", "word_index")
                if k in df.columns]
        return df.sort_values(keys, kind="stable").reset_index(drop=True) \
            if keys else df

    def has_turn_data(self, podcast_id: str) -> bool:
        """
        Whether the corpus contains turns for *podcast_id*.

        Roughly a third of podcasts have none, so their episodes yield no turns.
        Note that a podcast having turns does not mean every episode in it was
        diarized; use :meth:`episode_has_turn_data` for a per-episode answer.

        This is answered from the shard map, in memory. Before 1.1 it probed for
        a file, which against the Hub meant an HTTP request per podcast.
        """
        known = self._turn_partition_exists.get(podcast_id)
        if known is None:
            known = self.shard_map.has("turns_text", podcast_id)
            self._turn_partition_exists[podcast_id] = known
        return known

    def _episode_ids_with_turns(self, podcast_id: str) -> frozenset:
        """
        Episode ids that actually have turns for *podcast_id*.

        Reads only the ``episode_id`` column and memoizes per podcast.
        """
        known = self._turn_episode_ids.get(podcast_id)
        if known is None:
            table = self._read_tree("turns_text", podcast_id,
                                    columns=["episode_id"])
            known = (frozenset() if table is None
                     else frozenset(as_pylist(table.column("episode_id"))))
            self._turn_episode_ids[podcast_id] = known
        return known

    def episode_has_turn_data(self, podcast_id: str, episode_id: str) -> bool:
        """Whether the corpus has turn data for a specific episode."""
        return episode_id in self._episode_ids_with_turns(podcast_id)

    def ensure_podcast_data(self, podcast_id: str) -> Dict[str, bool]:
        """
        Make a podcast's partition files local, fetching them if the source
        allows it.

        Returns:
            Mapping of repo-relative path -> whether it is now available. Paths
            map to False when the dataset simply has no such file (for example
            a podcast with no turns), which is not an error.
        """
        rels = []
        for tree in ("episodes", "turns_text", "acoustics", "turns_metrics"):
            loc = self.shard_map.locate(tree, podcast_id)
            if loc is not None:
                rels.append(self.shard_map.relpath(tree, loc.part))
        with self._source.downloads_enabled():
            return {rel: self._source.path(rel) is not None for rel in rels}

    # ------------------------------------------------------------------
    # Bulk (columnar) reads
    #
    # These read many podcasts at once, which is a different problem from
    # _read_tree's one-podcast-at-a-time. Going through _read_tree in a loop
    # would reproduce the object model's cost profile -- a row-group read and an
    # Arrow table per podcast, then a concat -- and could not push a projection
    # or a filter into a single scan. See sporc/frames.py for the callers.
    # ------------------------------------------------------------------
    def resolve_podcast_ids(self, podcast_ids: Optional[Iterable[str]] = None,
                            *, respect_restrict: bool = True) -> List[str]:
        """
        The podcast ids a bulk read should cover.

        None means "the current view", which honours an active
        :meth:`restrict_to_podcasts`. An explicit list is intersected with that
        restriction as well, so pinning a dataset to a subset cannot be
        sidestepped by accident -- and ids not in the catalog are dropped.
        """
        if podcast_ids is None:
            return self.get_all_podcast_ids()
        # dict.fromkeys rather than set(): duplicates go, order stays, and a
        # frame's row order should not depend on hash seeding.
        wanted = list(dict.fromkeys(podcast_ids))
        known = self._pid_to_idx
        out = [p for p in wanted if p in known]
        if respect_restrict and self._restrict is not None:
            out = [p for p in out if p in self._restrict]
        return out

    def in_view(self, podcast_id: str) -> bool:
        """Whether *podcast_id* is in the catalog and the current view."""
        if podcast_id not in self._pid_to_idx:
            return False
        return self._restrict is None or podcast_id in self._restrict

    def tree_row_count(self, tree: str,
                       podcast_ids: Optional[Iterable[str]] = None) -> int:
        """
        How many rows *podcast_ids* have in *tree*.

        Exact, and free: the shard map records a row count per podcast per tree,
        so this answers from memory without opening a file. It is what lets a
        frame request be refused before anything is read.
        """
        smap = self.shard_map
        ids = self.resolve_podcast_ids(podcast_ids)
        total = 0
        for pid in ids:
            loc = smap.locate(tree, pid)
            if loc is not None:
                total += loc.num_rows
        return total

    def tree_parts(self, tree: str,
                   podcast_ids: Optional[Iterable[str]] = None) -> List[str]:
        """Part file names in *tree* needed to cover *podcast_ids*."""
        return self.shard_map.parts_for(
            tree, self.resolve_podcast_ids(podcast_ids))

    def part_paths(self, tree: str,
                   podcast_ids: Optional[Iterable[str]] = None) -> List[str]:
        """
        Local paths of the part files covering *podcast_ids* in *tree*.

        Resolved through the data source, so against the Hub this downloads the
        parts. That is deliberate for a bulk read: the caller wants the data,
        will very likely ask again (a notebook cell gets re-run), and a part is
        the unit the Hub serves.

        Exposed publicly because it is the honest primitive underneath the frame
        API -- and the whole answer for anyone who would rather point DuckDB or
        ``pd.read_parquet`` at the files themselves.
        """
        smap = self.shard_map
        out = []
        for part in self.tree_parts(tree, podcast_ids):
            path = self._source.path(smap.relpath(tree, part))
            if path is not None:
                out.append(path)
        return out

    def _covers_parts(self, tree: str, parts: List[str],
                      podcast_ids: List[str]) -> bool:
        """Whether *podcast_ids* is every podcast living in *parts*."""
        smap = self.shard_map
        entries = smap.entries(tree)
        part_set = set(parts)
        found = sum(1 for pid in set(podcast_ids)
                    if pid in entries and entries[pid][0] in part_set)
        per_part = smap.podcasts_per_part(tree)
        return found == sum(per_part.get(p, 0) for p in part_set)

    def tree_schema(self, tree: str) -> Optional[pa.Schema]:
        """
        The Arrow schema of *tree*'s part files, read from one local footer.

        None when no part of the tree is on disk yet; nothing is downloaded to
        answer this. Used to accept columns a dataset has beyond the ones the
        registry in :mod:`sporc.schema` describes.
        """
        if tree in self._tree_schemas:
            return self._tree_schemas[tree]
        found = None
        try:
            smap = self.shard_map
            for part in smap.parts(tree):
                rel = smap.relpath(tree, part)
                if self._source.exists_locally(rel):
                    path = self._source.path(rel)
                    found = self._open_parquet(path).schema_arrow
                    break
        except DatasetAccessError:
            found = None
        self._tree_schemas[tree] = found
        return found

    def available_columns(self, table: str) -> List[str]:
        """
        Columns *table* actually has in this dataset, where that can be known
        without a download. Empty when it cannot.
        """
        from . import schema

        canonical = schema.resolve_table(table)
        spec = schema.TABLES[canonical]
        if spec.kind == "tree":
            found = self.tree_schema(spec.source)
            return list(found.names) if found is not None else []
        if canonical == "episodes":
            return self.episode_table.column_names
        if canonical == "podcasts":
            return self.podcast_table.column_names
        if not self._source.exists_locally(schema.catalog_file(canonical)):
            return []
        return pq.read_schema(self.metadata_path(canonical)).names

    def scan_tree(self, tree: str, *,
                  podcast_ids: Optional[Iterable[str]] = None,
                  columns: Optional[List[str]] = None,
                  parts: Optional[List[str]] = None,
                  filter: Any = None,
                  filter_columns: Optional[List[str]] = None):
        """
        Read many podcasts' rows from *tree* as one Arrow table.

        A read of whole parts goes through ``pyarrow.dataset``, which decodes
        several files at once. A read of some of the podcasts in them goes to
        their row groups directly, using the shard map, so rows belonging to
        other podcasts are not decoded.

        Args:
            tree: One of the names in :data:`sporc.shard_map.TREE_DIRS`.
            podcast_ids: Restrict to these; None means the current view.
            columns: Project to these; None means all.
            parts: Read only these part files. Used by the chunked iterator;
                the podcast filter still applies.
            filter: A ``pyarrow.dataset`` expression to push into the scan as
                well, such as one built by :func:`sporc.filters.to_expression`.
            filter_columns: The columns *filter* reads. Giving them lets a
                read of a few podcasts go straight to their row groups even
                when *columns* leaves the filter's columns out.

        Returns:
            An Arrow table, empty (with the right schema, if it could be
            determined) when nothing matches.
        """
        import pyarrow.dataset as pads

        smap = self.shard_map
        ids = self.resolve_podcast_ids(podcast_ids)
        wanted_parts = parts if parts is not None else smap.parts_for(tree, ids)

        paths = []
        for part in wanted_parts:
            path = self._source.path(smap.relpath(tree, part))
            if path is not None:
                paths.append(path)
        if not paths:
            return pa.table({})

        # When only some of the podcasts in these parts are wanted, read their
        # row groups straight from the shard map. A dataset scan with an isin
        # filter gets the same rows, but it tests the filter against every row
        # group's statistics first, and at a few thousand row groups per part
        # that costs more than the reading.
        from . import schema
        covered = self._covers_parts(tree, wanted_parts, ids)
        if not covered and (filter is None or filter_columns is not None):
            return self._read_mapped_groups(
                tree, ids, wanted_parts, columns, filter, filter_columns)

        dset = pads.dataset(paths, format="parquet")
        filt = filter
        if not covered and tree in schema.TREE_HAS_PODCAST_ID:
            e = pads.field("podcast_id").isin(ids)
            filt = e if filt is None else (e & filt)
        return dset.to_table(columns=columns, filter=filt)

    def _read_mapped_groups(self, tree: str, ids: List[str], parts: List[str],
                            columns: Optional[List[str]], filt: Any,
                            filter_columns: Optional[List[str]]):
        """
        The rows of *ids* in *tree*, read by row group from the shard map.

        Each part's footer is parsed once (the handle is cached) and only the
        mapped row groups are decoded. Podcasts that share a row group with
        others are sliced out of it, so no other podcast's rows come back.
        """
        smap = self.shard_map
        entries = smap.entries(tree)
        part_set = set(parts)
        by_part: Dict[str, list] = {}
        for pid in ids:
            e = entries.get(pid)
            if e is not None and e[0] in part_set:
                by_part.setdefault(e[0], []).append(e)

        read_cols = columns
        if read_cols is not None and filt is not None and filter_columns:
            read_cols = list(dict.fromkeys(list(read_cols) + list(filter_columns)))

        tables = []
        for part in sorted(by_part):
            path = self._source.path(smap.relpath(tree, part))
            if path is None:
                continue
            pf = self._open_parquet(path)
            names = pf.schema_arrow.names
            cols = (None if read_cols is None
                    else [c for c in read_cols if c in names])
            locs = by_part[part]
            groups = sorted({e[1] for e in locs})
            table = pf.read_row_groups(groups, columns=cols, use_threads=True)

            # Row positions of each group within the table just read.
            meta = pf.metadata
            base, at = {}, 0
            for g in groups:
                base[g] = at
                at += meta.row_group(g).num_rows
            whole = all((e[3] if len(e) > 3 else 0) == 0
                        and e[2] == meta.row_group(e[1]).num_rows
                        for e in locs)
            if not whole:
                ranges = sorted((base[e[1]] + (e[3] if len(e) > 3 else 0), e[2])
                                for e in locs)
                take = np.concatenate([np.arange(lo, lo + n, dtype=np.int64)
                                       for lo, n in ranges])
                table = table.take(pa.array(take))
            if filt is not None:
                table = table.filter(filt)
            if read_cols is not columns and columns is not None:
                table = table.select([c for c in columns
                                      if c in table.column_names])
            tables.append(table)

        if not tables:
            return pa.table({})
        if len(tables) == 1:
            return tables[0]
        return pa.concat_tables(tables, promote_options="default")

    def has_podcast(self, podcast_id: str) -> bool:
        """Whether *podcast_id* is in the catalog."""
        return podcast_id in self._pid_to_idx

    def restrict_to_podcasts(self, podcast_ids: Optional[List[str]]) -> None:
        """
        Limit the corpus view to *podcast_ids* (or lift the limit with None).

        Afterwards the bulk-access surface -- :meth:`get_all_podcast_ids`,
        :meth:`search_episodes` with no explicit podcast filter, and the
        ``num_podcasts`` / ``num_episodes`` counts -- reports only these
        podcasts. Direct lookups by id (:meth:`get_podcast`,
        :meth:`get_episode_by_id`) still reach the whole catalog.

        Ids not in the catalog are dropped. Used to pin a dataset to a
        prefetched subset so that iterating it stays inside the slice on disk
        rather than walking the full catalog -- which, on a lazy source, would
        download the corpus.
        """
        # The cached record list and mask reflect a particular view of the
        # catalog, so changing the restriction invalidates them.
        self._episode_records_cache = None
        self._restrict_mask = None
        if podcast_ids is None:
            self._restrict = None
            self._num_podcasts = len(self._pid_to_idx)
            self._num_episodes = self._num_episodes_total
            return
        restrict = frozenset(podcast_ids) & self._pid_to_idx.keys()
        self._restrict = restrict
        self._num_podcasts = len(restrict)
        counts = self.episode_catalog.episode_counts()
        self._num_episodes = int(sum(
            counts[self._pid_to_idx[pid]] for pid in restrict))

    def _view_mask(self) -> Optional[np.ndarray]:
        """
        Mask over episode rows for the current restriction, or None if there
        is none. Built once per restriction.
        """
        if self._restrict is None:
            return None
        if self._restrict_mask is None:
            self._restrict_mask = self.episode_catalog.mask_for_podcasts(
                self._pid_to_idx[p] for p in self._restrict)
        return self._restrict_mask

    def get_all_podcast_ids(self) -> List[str]:
        """
        Return every podcast_id in catalog order.

        Served from the in-memory index, which is always populated (whether
        built from Parquet or restored from cache), so this never needs the
        heavier podcast DataFrame. Honours an active
        :meth:`restrict_to_podcasts` limit.
        """
        if self._restrict is not None:
            return [pid for pid in self._pid_to_idx if pid in self._restrict]
        return list(self._pid_to_idx.keys())

    def get_podcasts_by_category(self, category: str) -> List[str]:
        """Return podcast_ids that have episodes in *category*."""
        cat_lower = category.lower()
        for cat, pids in self._category_to_pids.items():
            if cat.lower() == cat_lower:
                return list(pids)
        return []

    def get_podcasts_by_hostname(self, hostname: str) -> List[str]:
        """Return podcast_ids whose RSS URL matches *hostname*."""
        return list(self._hostname_to_pids.get(hostname, []))

    # ------------------------------------------------------------------
    # Episode lookups
    # ------------------------------------------------------------------
    def get_episodes_for_podcast(
        self, podcast_id: str, include_transcript: bool = False
    ) -> List[Dict[str, Any]]:
        """
        Return episode metadata for a podcast.

        If *include_transcript* is True, reads the per-podcast partition
        file (which contains transcripts).  Otherwise returns catalog data
        (no transcripts, in-memory).
        """
        if include_transcript:
            return self._read_podcast_episodes_partition(podcast_id)

        rows = self._catalog_rows_for_podcast(podcast_id)
        if not len(rows):
            return []
        return self.episode_catalog.take(rows).to_pylist()

    def _catalog_rows_for_podcast(self, podcast_id: str) -> np.ndarray:
        """Episode-catalog rows of *podcast_id* (empty if unknown)."""
        pidx = self._pid_to_idx.get(podcast_id)
        if pidx is None:
            return np.array([], dtype=np.int64)
        return self.episode_catalog.rows_for_podcast(pidx)

    def get_episode_by_id(self, episode_id: str) -> Optional[Dict[str, Any]]:
        """Look up one episode by episode_id in the catalog."""
        idx = self.episode_catalog.row_of(episode_id)
        if idx is None:
            return None
        return self._episode_row_to_dict(idx)

    def podcast_ids_for_episodes(self, episode_ids: Iterable[str]) -> List[str]:
        """
        The podcasts the given episodes belong to, without duplicates.

        Lets a read that names episodes touch only their podcasts' row groups
        rather than every part in the view.
        """
        cat = self.episode_catalog
        rows = cat.rows_of(list(dict.fromkeys(episode_ids)))
        rows = rows[rows >= 0]
        if not len(rows):
            return []
        codes = np.unique(np.asarray(cat.codes)[rows])
        return [p for p in cat.podcast_ids_at_codes(codes) if p is not None]

    # ------------------------------------------------------------------
    # Turn lookups
    # ------------------------------------------------------------------
    def get_turns_for_episode(
        self,
        podcast_id: str,
        episode_id: str,
        include_audio: bool = False,
    ) -> List[Dict[str, Any]]:
        """
        Read turn data for a single episode from the partition files.

        Args:
            podcast_id: The podcast partition key.
            episode_id: Episode to filter for.
            include_audio: If True, join audio features onto each turn row.

        Returns:
            List of turn dicts, sorted by start_time.
        """
        text_table = self._read_tree("turns_text", podcast_id)
        if text_table is None:
            if podcast_id not in self._missing_turns_warned:
                self._missing_turns_warned.add(podcast_id)
                logger.warning(
                    "No turn data for podcast_id=%s, so its episodes will have "
                    "no turns. Turn coverage in SPoRC is partial (~65%% of "
                    "episodes as of dataset version 1.1, up from ~33%% in 1.0); "
                    "use Episode.has_turn_data to tell a coverage gap apart "
                    "from an episode that genuinely has no turns.",
                    podcast_id,
                )
            return []

        import pyarrow.compute as pc

        # Take this episode's rows through a per-podcast grouping built once.
        # Filtering the podcast's table on episode_id instead costs a pass over
        # every turn in the podcast for every episode, which is quadratic in
        # the podcast's size: a 2,000-episode show did four million string
        # comparisons per episode.
        rows = self._episode_rows_in("turns_text", podcast_id, text_table)\
            .get(episode_id)
        if rows is None or not len(rows):
            return []
        text_table = text_table.take(pa.array(rows))

        if include_audio:
            audio_table = self._read_tree("acoustics", podcast_id)
            if audio_table is not None:
                audio_rows = self._episode_rows_in(
                    "acoustics", podcast_id, audio_table).get(episode_id)
                audio_table = audio_table.take(pa.array(
                    audio_rows if audio_rows is not None else [],
                    type=pa.int64()))
                # Drop duplicate key columns before join, convert to pandas for merge
                text_df = text_table.to_pandas()
                audio_df = audio_table.to_pandas()
                # One acoustic row per turn. 81,807 turns are stored twice or
                # more -- duplicated verbatim in version 1.0 and carried
                # forward -- in the acoustics tree as well as the text one, and
                # merging both sides multiplies them: an episode with four
                # copies of a turn came back with sixteen.
                audio_df = audio_df.drop_duplicates(subset=["turn_count"])
                text_df = text_df.merge(
                    audio_df.drop(columns=["episode_id", "podcast_id"],
                                  errors="ignore"),
                    # turn_count alone: the acoustics tree no longer repeats
                    # start_time, and turn_count is unique within an episode.
                    on=["turn_count"],
                    how="left",
                    suffixes=("", "_audio"),
                )
                text_df = text_df.sort_values("start_time")
                return text_df.to_dict(orient="records")

        # Sort by start_time using pyarrow (no pandas conversion needed)
        sort_indices = pc.sort_indices(text_table, sort_keys=[("start_time", "ascending")])
        text_table = text_table.take(sort_indices)
        # Convert column-oriented pydict to list of row dicts
        cols = text_table.to_pydict()
        n = text_table.num_rows
        return [{k: cols[k][i] for k in cols} for i in range(n)]

    # ------------------------------------------------------------------
    # Search / filter
    #
    # Everything here works on boolean masks over the memory-mapped catalogs
    # and converts to Python only the rows it returns. The DataFrame these used
    # to filter cost several gigabytes at ten million episodes before the first
    # query ran.
    # ------------------------------------------------------------------
    def _view_rows(self) -> np.ndarray:
        """Episode-catalog rows in the current view, in catalog order."""
        mask = self._view_mask()
        if mask is None:
            return np.arange(self.episode_catalog.num_rows, dtype=np.int64)
        return np.flatnonzero(mask)

    def covers_whole_catalog(self, podcast_ids: Iterable[str]) -> bool:
        """Whether *podcast_ids* is every podcast in the catalog."""
        return len(set(podcast_ids)) >= len(self._pid_to_idx)

    def restricted_episode_frame(self, columns: Optional[List[str]] = None):
        """
        The episode catalog for the current view, as a new DataFrame.

        Always a fresh object: callers add columns to it, and nothing the
        backend keeps is shared with it.
        """
        return self.episode_view(columns=columns).to_pandas()

    def episode_view(self, *, columns: Optional[List[str]] = None,
                     **criteria) -> pa.Table:
        """
        Catalog rows in the current view that match *criteria*, as Arrow.

        Takes the same criteria as :meth:`search_episodes`. The bulk route:
        it never builds a Python object per row.
        """
        self._check_criteria(criteria, _EPISODE_CRITERIA, "episode_view()")
        rows = np.flatnonzero(self._episode_mask(criteria))
        return self.episode_catalog.take(rows, self._project(
            columns, self.episode_table.column_names, "the episode catalog"))

    def podcast_view(self, *, columns: Optional[List[str]] = None,
                     **criteria) -> pa.Table:
        """Podcast-catalog rows in the current view matching *criteria*."""
        self._check_criteria(criteria, _PODCAST_CRITERIA, "podcast_view()")
        rows = np.flatnonzero(self._podcast_mask(criteria))
        table = self.podcast_table
        cols = self._project(columns, table.column_names,
                             "the podcast catalog")
        if cols is not None:
            table = table.select(cols)
        return table.take(pa.array(rows, type=pa.int64()))

    @staticmethod
    def _project(columns: Optional[Iterable[str]], available: List[str],
                 what: str) -> Optional[List[str]]:
        if columns is None:
            return None
        cols = list(dict.fromkeys(columns))
        filters.check_columns({c: None for c in cols}, available, what)
        return cols

    def _all_episode_records(self) -> List[Dict[str, Any]]:
        """
        The whole (restricted) episode catalog as row dicts, converted once.

        Cached because the unfiltered fetch is the common repeated call and the
        conversion is the expensive part; the cache is cleared whenever the
        restriction changes. See restrict_to_podcasts. At millions of episodes
        this list is itself the problem, which is why the dataset's own
        iterators use :meth:`iter_episode_keys` instead.
        """
        cached = self._episode_records_cache
        if cached is not None:
            return cached
        records = self.episode_catalog.take(self._view_rows()).to_pylist()
        self._episode_records_cache = records
        return records

    @staticmethod
    def _sample_records(records: List[Dict[str, Any]],
                        max_results: Optional[int],
                        sampling_mode: str) -> List[Dict[str, Any]]:
        """Apply a row cap to an already-materialized record list."""
        if max_results is None:
            return records
        if sampling_mode == "first":
            return records[:max_results]
        if len(records) <= max_results:
            return list(records)
        return random.sample(records, max_results)

    @staticmethod
    def _sample_rows(rows: np.ndarray, max_results: Optional[int],
                     sampling_mode: str) -> np.ndarray:
        """Apply a row cap to an array of catalog positions."""
        if max_results is None or len(rows) <= max_results:
            return rows
        if sampling_mode == "first":
            return rows[:max_results]
        picks = random.sample(range(len(rows)), max_results)
        return rows[np.asarray(picks, dtype=np.int64)]

    @staticmethod
    def _check_criteria(criteria: Dict[str, Any], allowed: frozenset,
                        what: str) -> None:
        unknown = set(criteria) - allowed
        if not unknown:
            return
        msg = (f"{what} got unsupported criteria {sorted(unknown)}; "
               f"supported: {sorted(allowed)}")
        # The commonest wrong guess is a row cap, and naming only the
        # filters would leave someone who passed limit= reading a list of
        # keys none of which is the answer.
        if unknown & {"limit", "n", "top_k", "count", "num_episodes"}:
            msg += (". To cap the number of episodes returned, "
                    "use max_episodes=")
        else:
            msg += (". Any catalog column can be filtered with "
                    "where={column: value}")
        raise TypeError(msg)

    def iter_episode_keys(self, max_results: Optional[int] = None,
                          sampling_mode: str = "first", **criteria):
        """
        Yield ``(podcast_id, episode_id)`` for matching episodes.

        What the dataset's iterators walk. Only the two key columns are ever
        converted to Python, a batch at a time, so iterating ten million
        episodes does not first build ten million dicts.
        """
        self._check_criteria(criteria, _EPISODE_CRITERIA, "iter_episode_keys()")
        rows = np.flatnonzero(self._episode_mask(criteria))
        rows = self._sample_rows(rows, max_results, sampling_mode)
        cat = self.episode_catalog
        step = 50_000
        for lo in range(0, len(rows), step):
            part = rows[lo:lo + step]
            # Podcast ids come from the codes array; only episode_id needs a
            # take. to_numpy().tolist() is ~10x faster than to_pylist() here.
            eids = cat.take(part, ["episode_id"]).column(0)
            yield from zip(cat.podcast_ids_at(part),
                           eids.to_numpy(zero_copy_only=False).tolist())

    def reading_order(self, keys) -> List[int]:
        """
        Positions of ``(podcast_id, episode_id)`` *keys*, sorted by where the
        episodes tree keeps each podcast: part file, then row group. Keys of
        podcasts the tree does not hold go last, in their original order.
        """
        try:
            entries = self.shard_map.entries("episodes")
        except DatasetAccessError:
            return list(range(len(keys)))
        last = ("\uffff", 0)

        def where(i):
            e = entries.get(keys[i][0])
            return (e[0], e[1]) if e is not None else last

        return sorted(range(len(keys)), key=where)

    def search_episodes(self, *, max_results: Optional[int] = None,
                        sampling_mode: str = "first",
                        columns: Optional[List[str]] = None,
                        **criteria) -> List[Dict[str, Any]]:
        """
        Filter the episode catalog.

        Criteria:
            min_duration, max_duration, min_speakers, max_speakers,
            min_overlap_prop_duration, max_overlap_prop_duration: numeric bounds.
            language: case-insensitive equality.
            podcast_id, podcast_ids, episode_ids: restrict to these.
            podcast_name: substring of the podcast title.
            category, subcategory: substring of a category name.
            host_name, guest_name: name lookups through the name indexes.
            where: ``{column: filter}`` over any episode-catalog column; see
                :mod:`sporc.filters` for the forms a filter can take.
            podcast_where: the same, over podcast-catalog columns.
            start_date, end_date: publication-date bounds, inclusive. A bare
                date (``"2021-06-30"``) as ``end_date`` covers that whole day.
            date_column: the column the date bounds read; ``episode_date`` by
                default. Millisecond epochs, ISO strings, epoch seconds and
                Arrow timestamps are all understood.

        Args:
            max_results: Cap on the number of rows returned, applied before any
                row is converted to a dict.
            sampling_mode: ``"first"`` takes the head; anything else takes a
                random sample of ``max_results`` rows.
            columns: Return only these columns. Much cheaper on a wide catalog.

        Raises:
            TypeError: on a criterion that is not one of those. Unknown keys
                used to be dropped, so a typo or an unsupported filter returned
                the whole catalog -- a million episodes presented as a result
                set rather than an error.
            ValueError: when ``where`` names a column the catalog lacks.
        """
        self._check_criteria(criteria, _EPISODE_CRITERIA, "search_episodes()")
        cat = self.episode_catalog
        cols = self._project(columns, cat.table.column_names,
                             "the episode catalog")

        # No filter is the hot path -- iterate_episodes()/get_all_episodes()
        # used to take it every call. Serve it from the converted-once record
        # cache, but only build that cache when the whole list is actually
        # needed: a bounded "first" request takes the head instead, so a fresh
        # dataset does not convert every row to return ten.
        if not criteria and cols is None:
            cached = self._episode_records_cache
            if cached is not None:
                return self._sample_records(cached, max_results, sampling_mode)
            if sampling_mode == "first" and max_results is not None:
                rows = self._view_rows()[:max_results]
                return cat.take(rows).to_pylist()
            return self._sample_records(
                self._all_episode_records(), max_results, sampling_mode)

        rows = np.flatnonzero(self._episode_mask(criteria))
        rows = self._sample_rows(rows, max_results, sampling_mode)
        return cat.take(rows, cols).to_pylist()

    # -- masks ---------------------------------------------------------------

    def _pids_matching_category(self, text: str) -> set:
        key = text.lower()
        out: set = set()
        for c, pids in self._category_to_pids.items():
            if key in c.lower():
                out.update(pids)
        return out

    def _pids_matching_title(self, text: str) -> List[str]:
        key = text.lower()
        return [pid for title, pid in self._title_lower_to_pid.items()
                if key in title]

    def _podcast_rows(self, pids: Iterable[str]) -> List[int]:
        known = self._pid_to_idx
        return [known[p] for p in pids if p in known]

    def _episode_mask(self, criteria: Dict[str, Any]) -> np.ndarray:
        """Boolean mask over the episode catalog for *criteria* and the view."""
        cat = self.episode_catalog
        table = cat.table
        n = cat.num_rows
        mask = np.ones(n, dtype=bool)
        view = self._view_mask()
        if view is not None:
            mask &= view

        def col(name, spec):
            return filters.column_mask(table.column(name), spec)

        if "min_duration" in criteria:
            mask &= col("duration_seconds", {"ge": criteria["min_duration"]})
        if "max_duration" in criteria:
            mask &= col("duration_seconds", {"le": criteria["max_duration"]})
        if "min_speakers" in criteria:
            mask &= col("num_main_speakers", {"ge": criteria["min_speakers"]})
        if "max_speakers" in criteria:
            mask &= col("num_main_speakers", {"le": criteria["max_speakers"]})
        if "min_overlap_prop_duration" in criteria:
            mask &= col("overlap_prop_duration",
                        {"ge": criteria["min_overlap_prop_duration"]})
        if "max_overlap_prop_duration" in criteria:
            mask &= col("overlap_prop_duration",
                        {"le": criteria["max_overlap_prop_duration"]})
        if "language" in criteria:
            import pyarrow.compute as pc
            lowered = pc.utf8_lower(table.column("language"))
            mask &= filters.column_mask(lowered,
                                        str(criteria["language"]).lower())

        podcast_sets = []
        if "podcast_id" in criteria:
            podcast_sets.append({criteria["podcast_id"]})
        if criteria.get("podcast_ids") is not None:
            podcast_sets.append(set(criteria["podcast_ids"]))
        if "podcast_name" in criteria:
            podcast_sets.append(set(self._pids_matching_title(
                criteria["podcast_name"])))
        if "category" in criteria:
            podcast_sets.append(self._pids_matching_category(
                criteria["category"]))
        if "subcategory" in criteria:
            podcast_sets.append(self._pids_matching_category(
                criteria["subcategory"]))
        if criteria.get("podcast_where"):
            prow = np.flatnonzero(filters.table_mask(
                self.podcast_table, criteria["podcast_where"],
                "the podcast catalog (podcast_where=)"))
            podcast_sets.append({self._podcast_id_at(i) for i in prow})
        for pids in podcast_sets:
            mask &= cat.mask_for_podcasts(self._podcast_rows(pids))

        if criteria.get("episode_ids") is not None:
            rows = cat.rows_of(list(criteria["episode_ids"]))
            keep = np.zeros(n, dtype=bool)
            keep[rows[rows >= 0]] = True
            mask &= keep
        if "host_name" in criteria:
            mask &= self._name_mask("host", criteria["host_name"])
        if "guest_name" in criteria:
            mask &= self._name_mask("guest", criteria["guest_name"])

        if criteria.get("where"):
            mask &= filters.table_mask(table, criteria["where"],
                                       "the episode catalog")

        start, end = criteria.get("start_date"), criteria.get("end_date")
        if start is not None or end is not None:
            date_col = criteria.get("date_column") or "episode_date"
            filters.check_columns({date_col: None}, table.column_names,
                                  "the episode catalog (date_column=)")
            ms = cat.date_ms(date_col)
            with np.errstate(invalid="ignore"):
                if start is not None:
                    mask &= ms >= _to_epoch_ms(start)
                if end is not None:
                    bound, inclusive = _end_bound_ms(end)
                    mask &= (ms <= bound) if inclusive else (ms < bound)
        return mask

    def _podcast_id_at(self, idx: int) -> str:
        ids = getattr(self, "_podcast_id_list", None)
        if ids is None or len(ids) != len(self._pid_to_idx):
            ids = self._podcast_id_list = list(self._pid_to_idx)
        return ids[idx]

    def _name_mask(self, role: str, name: str) -> np.ndarray:
        """Episodes whose predicted *role* names include *name* (substring)."""
        cat = self.episode_catalog
        column = f"{role}_predicted_names"
        try:
            if role == "host":
                self._ensure_host_episode_index()
                ids = self._index_episode_ids(self._host_episode_index_df, name)
            else:
                self._ensure_speaker_index()
                ids = self._index_episode_ids(
                    self._speaker_index_df, name, role="guest")
        except IndexNotBuiltError:
            return self._filter_episodes_by_name_scan(column, name)
        rows = cat.rows_of(list(ids))
        keep = np.zeros(cat.num_rows, dtype=bool)
        keep[rows[rows >= 0]] = True
        return keep

    def _filter_episodes_by_name_scan(self, column: str, name: str
                                      ) -> np.ndarray:
        """
        Substring match over a predicted-names list column, for datasets that
        predate the name indexes. A vectorised scan of the list column; the
        indexes are still much faster, which is why this is only the fallback.
        """
        cat = self.episode_catalog
        if column not in cat.table.column_names:
            return np.zeros(cat.num_rows, dtype=bool)
        return filters.column_mask(cat.table.column(column),
                                   {"contains": name})

    def _podcast_mask(self, criteria: Dict[str, Any]) -> np.ndarray:
        """Boolean mask over the podcast catalog for *criteria* and the view."""
        table = self.podcast_table
        n = table.num_rows
        mask = np.ones(n, dtype=bool)

        def keep_only(pids):
            keep = np.zeros(n, dtype=bool)
            idx = self._podcast_rows(pids)
            if idx:
                keep[np.asarray(idx, dtype=np.int64)] = True
            return keep

        if self._restrict is not None:
            mask &= keep_only(self._restrict)
        if criteria.get("podcast_ids") is not None:
            mask &= keep_only(criteria["podcast_ids"])
        if "podcast_name" in criteria:
            mask &= keep_only(self._pids_matching_title(
                criteria["podcast_name"]))
        if "category" in criteria:
            mask &= keep_only(self._pids_matching_category(
                criteria["category"]))
        if "subcategory" in criteria:
            mask &= keep_only(self._pids_matching_category(
                criteria["subcategory"]))
        if "host_name" in criteria:
            mask &= keep_only(self.get_podcasts_by_host(criteria["host_name"]))
        if "guest_name" in criteria:
            mask &= keep_only(self.get_podcasts_by_guest(
                criteria["guest_name"]))
        if "language" in criteria:
            import pyarrow.compute as pc
            lowered = pc.utf8_lower(table.column("language"))
            mask &= filters.column_mask(lowered,
                                        str(criteria["language"]).lower())
        if criteria.get("where"):
            mask &= filters.table_mask(table, criteria["where"],
                                       "the podcast catalog")
        return mask

    def search_podcasts(self, *, max_results: Optional[int] = None,
                        sampling_mode: str = "first",
                        columns: Optional[List[str]] = None,
                        **criteria) -> List[Dict[str, Any]]:
        """
        Filter the podcast catalog; returns row dicts.

        Criteria: ``where`` (any podcast-catalog column), ``category``,
        ``subcategory``, ``host_name``, ``guest_name``, ``podcast_name``,
        ``language``, ``podcast_ids``. Honours an active restriction.
        """
        self._check_criteria(criteria, _PODCAST_CRITERIA, "search_podcasts()")
        table = self.podcast_table
        cols = self._project(columns, table.column_names,
                             "the podcast catalog")
        rows = np.flatnonzero(self._podcast_mask(criteria))
        rows = self._sample_rows(rows, max_results, sampling_mode)
        if cols is not None:
            table = table.select(cols)
        return table.take(pa.array(rows, type=pa.int64())).to_pylist()

    @staticmethod
    def _index_episode_ids(index_df, name, *, role=None):
        """Episode ids in *index_df* whose normalized name contains *name*."""
        key = name.lower().strip()
        mask = index_df["name_normalized"].str.contains(
            key, na=False, regex=False)
        if role is not None:
            mask = mask & (index_df["role"] == role)
        return set(index_df.loc[mask, "episode_id"])

    # ------------------------------------------------------------------
    # Statistics
    # ------------------------------------------------------------------
    def get_statistics(self) -> Dict[str, Any]:
        """Compute dataset statistics from the catalogs, in Arrow."""
        import pyarrow.compute as pc

        cat = self.episode_catalog
        # Only the columns counted here, and only those this catalog has: a
        # derived corpus may lack language or the category columns.
        wanted = (["duration_seconds", "language", "num_main_speakers"]
                  + [f"category{i}" for i in range(1, 11)])
        ec = cat.table.select([c for c in wanted
                               if c in cat.table.column_names])
        view = self._view_mask()
        if view is not None:
            ec = ec.filter(pa.array(view))
        total_podcasts = (self.num_podcasts if self._restrict is not None
                          else self.podcast_table.num_rows)
        total_episodes = ec.num_rows

        if "duration_seconds" in ec.column_names:
            dur = ec.column("duration_seconds")
            total = pc.sum(dur).as_py() or 0.0
            mean = pc.mean(dur).as_py() if total_episodes else 0.0
        else:
            total, mean = 0.0, 0.0

        def counts(column) -> Dict[Any, int]:
            out: Dict[Any, int] = {}
            for item in pc.value_counts(column).to_pylist():
                if item["values"] is not None:
                    out[item["values"]] = item["counts"]
            return out

        category_counts: Dict[str, int] = {}
        for i in range(1, 11):
            name = f"category{i}"
            if name not in ec.column_names:
                continue
            for val, n in counts(ec.column(name)).items():
                v = str(val).strip()
                if v:
                    category_counts[v] = category_counts.get(v, 0) + n

        language_counts = (counts(ec.column("language"))
                           if "language" in ec.column_names else {})
        speaker_counts = (counts(ec.column("num_main_speakers"))
                          if "num_main_speakers" in ec.column_names else {})

        return {
            "total_podcasts": total_podcasts,
            "total_episodes": total_episodes,
            "total_duration_hours": float(total) / 3600.0,
            "avg_episode_duration_minutes": float(mean or 0.0) / 60.0,
            "category_distribution": category_counts,
            "language_distribution": {str(k): int(v)
                                      for k, v in language_counts.items()},
            "speaker_distribution": {int(k): int(v)
                                     for k, v in speaker_counts.items()
                                     if k is not None},
        }

    # ------------------------------------------------------------------
    # DuckDB (optional)
    # ------------------------------------------------------------------
    def query_duckdb(self, sql: str) -> Any:
        """
        Run a SQL query against the Parquet layout using DuckDB.

        Requires ``duckdb`` to be installed (``pip install duckdb``).

        The query can reference files via their paths. ``self.data_dir`` is the
        root of the layout, so for example::

            backend.query_duckdb(f'''
                SELECT * FROM read_parquet(
                    '{backend.data_dir}/metadata/podcast_catalog.parquet')
                WHERE pod_title ILIKE '%comedy%'
            ''')
        """
        try:
            import duckdb
        except ImportError:
            raise ImportError(
                "DuckDB is required for SQL queries. Install it with: "
                "pip install duckdb"
            )
        con = duckdb.connect()
        return con.execute(sql).fetchdf()

    # ------------------------------------------------------------------
    # Object construction helpers
    # ------------------------------------------------------------------
    def build_podcast_object(self, podcast_id: str, include_turns: bool = False) -> Podcast:
        """
        Construct a full ``Podcast`` object with ``Episode`` children.

        Episodes are populated from the per-podcast partition file (includes
        transcripts).  If *include_turns* is True, turns are also loaded.
        """
        pinfo = self.get_podcast_by_id(podcast_id)
        podcast = Podcast(
            title=_text(pinfo.get("pod_title")) or f"Untitled Podcast ({podcast_id})",
            description=_text(pinfo.get("pod_description")),
            rss_url=_text(pinfo.get("rss_url")) or "unknown",
            language=_text(pinfo.get("language"), "en"),
            explicit=bool(_number(pinfo.get("explicit"), 0)),
            image_url=_text(pinfo.get("image_url")) or None,
            itunes_author=_text(pinfo.get("itunes_author")) or None,
            extra=_extra(pinfo, _known_podcast_columns()),
            _podcast_id=_text(pinfo.get("podcast_id")) or None,
        )

        for erow in self._read_podcast_episodes_partition(podcast_id):
            episode = self._episode_dict_to_object(erow, pinfo)
            if include_turns:
                self._load_turns_into_episode(episode, podcast_id, erow["episode_id"])
            else:
                self._attach_turn_loader(episode, podcast_id, erow["episode_id"])
            podcast.episodes.append(episode)

        return podcast

    def build_episode_object(
        self,
        podcast_id: str,
        episode_id: str,
        include_turns: bool = False,
    ) -> Episode:
        """Construct a single ``Episode`` object."""
        erow = self._episode_row(podcast_id, episode_id)
        if erow is None:
            raise NotFoundError(
                f"Episode '{episode_id}' not found in podcast '{podcast_id}'")
        pinfo = self.get_podcast_by_id(podcast_id)
        episode = self._episode_dict_to_object(erow, pinfo)
        if include_turns:
            self._load_turns_into_episode(episode, podcast_id, episode_id)
        else:
            self._attach_turn_loader(episode, podcast_id, episode_id)
        return episode

    def _attach_turn_loader(self, episode: Episode, podcast_id: str,
                            episode_id: str) -> None:
        episode._turn_loader = (
            lambda e=episode, p=podcast_id, ei=episode_id:
            self._load_turns_into_episode(e, p, ei))

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------
    def _podcast_row_to_dict(self, idx: int) -> Dict[str, Any]:
        return self.podcast_table.slice(int(idx), 1).to_pylist()[0]

    def _episode_row_to_dict(self, idx: int) -> Dict[str, Any]:
        return self.episode_catalog.row(idx)

    def _episode_partition(self, podcast_id: str):
        """
        One podcast's rows of the episodes tree as ``(table, row_of_episode)``,
        or None when the tree has none.

        Cached as Arrow, not as dicts: building one Episode then converts one
        row, where converting the whole partition turned every transcript of
        the show into a Python string to serve one of them.
        """
        cache = self._episode_partition_cache
        hit = cache.get(podcast_id)
        if hit is not None:
            cache.move_to_end(podcast_id)
            return hit

        table = self._read_tree("episodes", podcast_id)
        if table is None or table.num_rows == 0:
            return None
        ids = table.column("episode_id").to_numpy(zero_copy_only=False)
        entry = (table, {e: i for i, e in enumerate(ids.tolist())})
        cache[podcast_id] = entry
        total = self.__dict__.get("_episode_cache_bytes", 0) + table.nbytes
        while cache and (len(cache) > _EPISODE_PARTITION_CACHE_SIZE
                         or (total > _EPISODE_PARTITION_CACHE_BYTES
                             and len(cache) > 1)):
            _pid, (old, _ix) = cache.popitem(last=False)
            total -= old.nbytes
        self._episode_cache_bytes = total
        return entry

    def _catalog_only_episode_columns(self) -> List[str]:
        """Catalog columns sporc does not model, candidates for merging."""
        got = self.__dict__.get("_catalog_only_cols")
        if got is None:
            got = [c for c in self.episode_table.column_names
                   if c not in _known_episode_columns()]
            self._catalog_only_cols = got
        return got

    def _merge_catalog_columns(self, rows: List[Dict[str, Any]]) -> None:
        """
        Add catalog columns the episodes tree does not carry to *rows*. In
        SPoRC there are none, so this costs nothing there; in a derived corpus
        that keeps its labels in the catalog, it is how they reach
        ``Episode.extra``.
        """
        missing = [c for c in self._catalog_only_episode_columns()
                   if rows and c not in rows[0]]
        if not missing:
            return
        cat = self.episode_catalog
        where = cat.rows_of([r.get("episode_id") for r in rows])
        ok = where >= 0
        if not ok.any():
            return
        extra = cat.take(where[ok], missing).to_pylist()
        for row, add in zip((r for r, k in zip(rows, ok) if k), extra):
            row.update(add)

    def _read_podcast_episodes_partition(self, podcast_id: str) -> List[Dict[str, Any]]:
        """
        Every episode row of one podcast from the episodes tree (transcripts
        included), as dicts, with catalog-only columns merged in.
        """
        entry = self._episode_partition(podcast_id)
        if entry is None:
            return []
        rows = entry[0].to_pylist()
        self._merge_catalog_columns(rows)
        return rows

    def _episode_row(self, podcast_id: str, episode_id: str
                     ) -> Optional[Dict[str, Any]]:
        """One episode's row from the episodes tree, or None."""
        entry = self._episode_partition(podcast_id)
        if entry is None:
            return None
        i = entry[1].get(episode_id)
        if i is None:
            return None
        rows = entry[0].slice(i, 1).to_pylist()
        self._merge_catalog_columns(rows)
        return rows[0]

    def _episode_dict_to_object(
        self, erow: Dict[str, Any], pinfo: Dict[str, Any]
    ) -> Episode:
        """Convert a partition row dict to an Episode object."""

        def _to_list(val):
            if isinstance(val, list):
                return val
            if val is None:
                return []
            return list(val) if hasattr(val, "__iter__") and not isinstance(val, str) else []

        def _to_dict(val):
            if isinstance(val, dict):
                return val
            if isinstance(val, str):
                try:
                    return json.loads(val)
                except (json.JSONDecodeError, ValueError):
                    return {}
            return {}

        title = _text(erow.get("ep_title")).strip()
        if not title:
            title = f"Untitled Episode ({_text(erow.get('mp3_url'), 'unknown')})"
        mp3_url = _text(erow.get("mp3_url")).strip()
        if not mp3_url:
            mp3_url = "unknown"

        pid = _text(erow.get("podcast_id")) or _text(pinfo.get("podcast_id"))
        eid = _text(erow.get("episode_id"))

        def cat(i):
            return _text(erow.get(f"category{i}")) or None

        episode = Episode(
            title=title,
            description=_text(erow.get("ep_description")),
            mp3_url=mp3_url,
            duration_seconds=max(0.0, _number(erow.get("duration_seconds"), 0.0)),
            transcript=_text(erow.get("transcript")),
            podcast_title=_text(pinfo.get("pod_title")),
            podcast_description=_text(pinfo.get("pod_description")),
            rss_url=_text(pinfo.get("rss_url")),
            category1=cat(1), category2=cat(2), category3=cat(3),
            category4=cat(4), category5=cat(5), category6=cat(6),
            category7=cat(7), category8=cat(8), category9=cat(9),
            category10=cat(10),
            host_predicted_names=_to_list(erow.get("host_predicted_names")),
            guest_predicted_names=_to_list(erow.get("guest_predicted_names")),
            neither_predicted_names=_to_list(erow.get("neither_predicted_names")),
            main_ep_speakers=_to_list(erow.get("main_ep_speakers")),
            host_speaker_labels=_to_dict(erow.get("host_speaker_labels")),
            guest_speaker_labels=_to_dict(erow.get("guest_speaker_labels")),
            overlap_prop_duration=_number(erow.get("overlap_prop_duration"), 0.0),
            overlap_prop_turn_count=_number(erow.get("overlap_prop_turn_count"), 0.0),
            avg_turn_duration=_number(erow.get("avg_turn_duration"), 0.0),
            total_speaker_labels=int(_number(erow.get("total_sp_labels"), 0)),
            language=_text(erow.get("language"), "en"),
            explicit=bool(_number(erow.get("explicit"), 0)),
            image_url=_text(erow.get("image_url")) or None,
            episode_date_localized=_text(erow.get("episode_date_localized")) or None,
            oldest_episode_date=_text(erow.get("oldest_episode_date")) or None,
            last_update=_text(erow.get("last_update")) or None,
            created_on=_text(erow.get("created_on")) or None,
            extra=_extra(erow, _known_episode_columns()),
            _episode_id=eid or None,
            _podcast_id=pid or None,
            _turn_data_check=lambda p=pid, e=eid: self.episode_has_turn_data(p, e),
        )
        if self.has_layer("speakers"):
            episode._speaker_loader = (
                lambda e=eid: self.speakers_for_episode(e))
        if self.has_layer("words"):
            episode._words_loader = (
                lambda p=pid, e=eid: self.words_for_episode(p, e))
        return episode

    def _load_turns_into_episode(
        self, episode: Episode, podcast_id: str, episode_id: str
    ) -> None:
        """Load turn data from Parquet into an Episode object."""
        if episode._turns_loaded:
            return

        # Acoustics are their own tree, 14.5 GB across 140 parts, and joining
        # them costs whole part files against the Hub -- reading turns used to
        # drag that down whether or not anyone looked at an MFCC. Off by
        # default: six of the eight tutorial notebooks never touch an audio
        # feature, and this is the difference between 27 GB and 40 GB for their
        # working set. Ask for them with load_audio_features=True.
        turn_rows = self.get_turns_for_episode(
            podcast_id, episode_id, include_audio=self.load_audio_features
        )

        known = _known_turn_columns()
        extra_cols: Optional[List[str]] = None

        turns = []
        for row in turn_rows:
            if extra_cols is None:
                extra_cols = [c for c in row if c not in known]
            speaker = row.get("speaker", [])
            if isinstance(speaker, str):
                speaker = [speaker]
            if not isinstance(speaker, list):
                try:
                    speaker = list(speaker)
                except (TypeError, ValueError):
                    speaker = [str(speaker)]
            # An empty speaker list is kept. Where diarization produced no
            # segments the transcript arrives as one unattributed turn, and
            # dropping it here would lose the text entirely rather than leave
            # it anonymous.
            text = _text(row.get("turn_text")).strip()
            if not text:
                continue

            start_time = _number(row.get("start_time"), 0.0)
            end_time = _number(row.get("end_time"), 0.0)
            duration = _number(row.get("duration"), 0.0)
            if end_time <= start_time:
                continue

            extra = None
            if extra_cols:
                extra = {c: row.get(c) for c in extra_cols}

            try:
                turn = Turn(
                    speaker=speaker,
                    text=text,
                    start_time=start_time,
                    end_time=end_time,
                    duration=duration,
                    turn_count=int(_number(row.get("turn_count"), 0)),
                    mfcc1_sma3_mean=row.get("mfcc1_sma3_mean"),
                    mfcc2_sma3_mean=row.get("mfcc2_sma3_mean"),
                    mfcc3_sma3_mean=row.get("mfcc3_sma3_mean"),
                    mfcc4_sma3_mean=row.get("mfcc4_sma3_mean"),
                    f0_semitone_from_27_5hz_sma3nz_mean=row.get(
                        "f0_semitone_from_27_5hz_sma3nz_mean"
                    ),
                    f1_frequency_sma3nz_mean=row.get("f1_frequency_sma3nz_mean"),
                    mfcc1_sma3_stdev=row.get("mfcc1_sma3_stdev"),
                    mfcc2_sma3_stdev=row.get("mfcc2_sma3_stdev"),
                    mfcc3_sma3_stdev=row.get("mfcc3_sma3_stdev"),
                    mfcc4_sma3_stdev=row.get("mfcc4_sma3_stdev"),
                    f0_semitone_from_27_5hz_sma3nz_stdev=row.get(
                        "f0_semitone_from_27_5hz_sma3nz_stdev"
                    ),
                    f1_frequency_sma3nz_stdev=row.get("f1_frequency_sma3nz_stdev"),
                    inferred_speaker_role=_text(row.get("inferred_speaker_role")) or None,
                    inferred_speaker_name=_text(row.get("inferred_speaker_name")) or None,
                    # token_count since the rename; word_count is the
                    # same column under its old, misleading name in
                    # layouts built before it. Both mean aligned tokens
                    # -- turns/text never held a word count.
                    stored_token_count=row.get(
                        "token_count", row.get("word_count")),
                    speakers_recomputed=row.get("speakers_recomputed"),
                    dominant_speaker=_text(row.get("dominant_speaker")) or None,
                    # From the episode, not the row: 1.1 dropped mp3_url
                    # from the turn files, where it repeated identically
                    # on every row of an episode. Reading it from the row
                    # leaves every Turn.mp3_url None.
                    mp3_url=episode.mp3_url,
                    person_id=_text(row.get("person_id")) or None,
                    extra=extra,
                )
                turns.append(turn)
            except (ValueError, TypeError) as e:
                logger.debug("Skipping invalid turn: %s", e)
                continue

        turns.sort(key=lambda t: t.start_time)
        episode._turns = turns
        episode._turns_loaded = True

    # ------------------------------------------------------------------
    # Lazy loaders for precomputed indexes
    # ------------------------------------------------------------------
    def _ensure_speaker_index(self) -> None:
        """Load speaker_name_index.parquet on first speaker search."""
        self._ensure_catalog_df("_speaker_index_df", "speaker_name_index")

    def _ensure_host_index(self) -> None:
        """Load host_index.parquet (podcast-grained hosts) on first use."""
        self._ensure_catalog_df("_host_index_df", "host_index")

    def _ensure_host_episode_index(self) -> None:
        """Load host_episode_index.parquet (episode-grained hosts) on first use."""
        self._ensure_catalog_df("_host_episode_index_df", "host_episode_index")

    def get_podcasts_by_host(self, name: str, *, exact: bool = False) -> List[str]:
        """
        Podcast ids whose predicted host names include *name*.

        Reads ``metadata/host_index.parquet``, so it needs only the catalog
        metadata -- no part files. ``exact`` requires a full (case-insensitive)
        name match; otherwise the match is a substring.
        """
        self._ensure_host_index()
        df = self._host_index_df
        key = name.lower().strip()
        if exact:
            mask = df["name_normalized"] == key
        else:
            mask = df["name_normalized"].str.contains(key, na=False, regex=False)
        return df.loc[mask, "podcast_id"].unique().tolist()

    def search_by_host(
        self, name: str, *, exact: bool = False, limit: int = 100
    ) -> List[Dict[str, Any]]:
        """
        Episodes whose predicted host names include *name*.

        Reads ``metadata/host_episode_index.parquet`` (host name -> episode),
        so it answers from the catalog metadata alone. Unlike
        :meth:`search_by_speaker_name`, this covers hosts only; host names carry
        none of the guest-mention artefact that method warns about.

        Returns dicts with ``episode_id``, ``podcast_id``, ``name_original``.
        """
        self._ensure_host_episode_index()
        df = self._host_episode_index_df
        key = name.lower().strip()
        if exact:
            mask = df["name_normalized"] == key
        else:
            mask = df["name_normalized"].str.contains(key, na=False, regex=False)
        result = df[mask].head(limit)
        return result[["episode_id", "podcast_id", "name_original"]].to_dict(
            orient="records"
        )

    def _ensure_guest_index(self) -> None:
        """Load guest_index.parquet (podcast-grained diarized guests)."""
        self._ensure_catalog_df("_guest_index_df", "guest_index")

    def _ensure_guest_episode_index(self) -> None:
        """Load guest_episode_index.parquet (episode-grained diarized guests)."""
        self._ensure_catalog_df("_guest_episode_index_df",
                                "guest_episode_index")

    def get_podcasts_by_guest(self, name: str, *, exact: bool = False) -> List[str]:
        """
        Podcast ids where *name* was diarized as a guest.

        Reads ``metadata/guest_index.parquet``, built from
        ``guest_speaker_labels`` -- so unlike ``guest_predicted_names``, a hit
        here means the person actually spoke, not that they were mentioned.
        ``exact`` requires a full case-insensitive match; otherwise substring.
        """
        self._ensure_guest_index()
        df = self._guest_index_df
        key = name.lower().strip()
        if exact:
            mask = df["name_normalized"] == key
        else:
            mask = df["name_normalized"].str.contains(key, na=False, regex=False)
        return df.loc[mask, "podcast_id"].unique().tolist()

    def search_by_guest(
        self, name: str, *, exact: bool = False, limit: int = 100
    ) -> List[Dict[str, Any]]:
        """
        Episodes where *name* was diarized as a guest.

        Reads ``metadata/guest_episode_index.parquet`` (guest name -> episode).
        Because it is built from the diarization labels rather than
        ``guest_predicted_names``, it does not carry the mention artefact that
        :meth:`search_by_speaker_name` warns about: every hit is an appearance.

        Returns dicts with ``episode_id``, ``podcast_id``, ``name_original``.
        """
        self._ensure_guest_episode_index()
        df = self._guest_episode_index_df
        key = name.lower().strip()
        if exact:
            mask = df["name_normalized"] == key
        else:
            mask = df["name_normalized"].str.contains(key, na=False, regex=False)
        result = df[mask].head(limit)
        return result[["episode_id", "podcast_id", "name_original"]].to_dict(
            orient="records"
        )

    def diarized_guest_podcasts(self) -> Dict[str, set]:
        """
        Every diarized guest mapped to the podcasts they appeared on.

        A bulk read of ``guest_index.parquet`` for callers that need the whole
        mapping rather than one lookup -- the tutorial subset builder uses it to
        avoid scanning ``guest_speaker_labels`` across every episode part.
        """
        self._ensure_guest_index()
        df = self._guest_index_df
        out: Dict[str, set] = {}
        for name, pid in zip(df["name_normalized"], df["podcast_id"]):
            out.setdefault(name, set()).add(pid)
        return out

    def _ensure_episode_metrics_df(self) -> None:
        """Load episode_metrics.parquet on first metrics query."""
        self._ensure_catalog_df("_episode_metrics_df", "episode_metrics")

    def has_search_db(self) -> bool:
        """Whether the DuckDB full-text index is available."""
        if self._search_db_con is not None:
            return True
        return os.path.exists(os.path.join(self._meta_dir, "turns_search.duckdb"))

    def local_turn_podcast_ids(self) -> List[str]:
        """
        Podcast ids whose turn text is on disk right now.

        Deliberately does not fetch: this is the scope a scan can cover.
        """
        sm = self.shard_map
        # One existence check per part file rather than per podcast: a part
        # holds on the order of a thousand podcasts, so this is ~127 stat calls
        # instead of ~197,000.
        local = {p for p in sm.parts("turns_text")
                 if self._source.exists_locally(sm.relpath("turns_text", p))}
        if not local:
            return []
        return sorted(pid for pid, loc in sm.items("turns_text")
                      if loc.part in local)

    #: What a scan hit carries. Everything else in the tree is never read.
    _SCAN_COLUMNS = ("episode_id", "podcast_id", "turn_count", "turn_text",
                     "start_time", "end_time", "duration",
                     "inferred_speaker_role", "inferred_speaker_name")

    def _scan_batches(self, podcast_id: Optional[str], filt):
        """
        Record batches of the local turn parts, projected to the scan columns.

        A whole-corpus scan goes through ``pyarrow.dataset`` so parts are read
        and decoded on several threads; one podcast is one row-group read.
        """
        import pyarrow.dataset as pads

        sm = self.shard_map
        if podcast_id is not None:
            loc = sm.locate("turns_text", podcast_id)
            if loc is None:
                return
            rel = sm.relpath("turns_text", loc.part)
            if not self._source.exists_locally(rel):
                return
            pf = self._open_parquet(os.path.join(self._source.root, rel))
            names = set(pf.schema_arrow.names)
            cols = [c for c in self._SCAN_COLUMNS if c in names]
            table = self._podcast_slice(
                pf.read_row_group(loc.row_group, columns=cols), loc)
            if filt is not None:
                table = table.filter(filt)
            yield from table.to_batches()
            return

        paths = []
        for part in sm.parts("turns_text"):
            rel = sm.relpath("turns_text", part)
            if self._source.exists_locally(rel):
                paths.append(os.path.join(self._source.root, rel))
        if not paths:
            return
        dataset = pads.dataset(paths, format="parquet")
        names = set(dataset.schema.names)
        cols = [c for c in self._SCAN_COLUMNS if c in names]
        yield from dataset.to_batches(columns=cols, filter=filt,
                                      batch_size=1 << 17, use_threads=True)

    def _scan_turns(
        self,
        query: str,
        *,
        mode: str = "fts",
        podcast_id: Optional[str] = None,
        episode_id: Optional[str] = None,
        speaker_role: Optional[str] = None,
        stop_after: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """
        Search turn text by scanning local partitions, with no index.

        Covers only what is on disk, which is the whole dataset for a subset
        but a fraction of it for a partially-fetched corpus. Callers are
        responsible for telling the user which case they are in.

        Ranking in "fts" mode is term frequency, not the BM25 the index gives.
        "exact" and "regex" hits are unranked and come back in corpus order,
        so with ``stop_after`` the scan ends once it has that many; "fts" has
        to see every hit to rank them and ignores it.
        """
        import pyarrow.compute as pc
        import pyarrow.dataset as pads

        if episode_id is not None and podcast_id is None:
            # An episode lives in one row group; find it rather than scan.
            pids = self.podcast_ids_for_episodes([episode_id])
            if not pids:
                return []
            podcast_id = pids[0]

        filt = None
        if episode_id is not None:
            filt = pads.field("episode_id") == episode_id
        if speaker_role is not None:
            e = pads.field("inferred_speaker_role") == speaker_role
            filt = e if filt is None else (filt & e)

        if podcast_id is None and mode in ("exact", "regex"):
            hits = self._scan_turns_duckdb(query, mode, speaker_role,
                                           stop_after)
            if hits is not None:
                return hits

        terms = [t for t in query.lower().split() if t] or [query.lower()]
        if mode == "fts" or stop_after is None:
            stop_after = None
        results: List[Dict[str, Any]] = []

        for batch in self._scan_batches(podcast_id, filt):
            if batch.num_rows == 0:
                continue
            text = batch.column("turn_text")
            if mode == "regex":
                mask = pc.match_substring_regex(text, query)
            elif mode == "exact":
                mask = pc.match_substring(text, query, ignore_case=True)
            else:  # "fts": every term must appear
                mask = None
                for term in terms:
                    m = pc.match_substring(text, term, ignore_case=True)
                    mask = m if mask is None else pc.and_(mask, m)
            hits = batch.filter(pc.fill_null(mask, False))
            if hits.num_rows == 0:
                continue

            if mode == "fts":
                # Term frequency, counted on the hits only.
                htext = hits.column("turn_text")
                counts = None
                for term in terms:
                    c = pc.count_substring(htext, term, ignore_case=True)
                    counts = c if counts is None else pc.add(counts, c)
                scores = counts.to_pylist()
            else:
                scores = None

            for i, row in enumerate(hits.to_pylist()):
                results.append(self._hit_dict(
                    row, float(scores[i]) if scores is not None else 1.0))
            if stop_after is not None and len(results) >= stop_after:
                break

        results.sort(key=lambda r: r["score"], reverse=True)
        return results

    @staticmethod
    def _hit_dict(row: Dict[str, Any], score: float) -> Dict[str, Any]:
        turn_text = row.get("turn_text") or ""
        return {
            "episode_id": row.get("episode_id"),
            "podcast_id": row.get("podcast_id"),
            "turn_count": row.get("turn_count"),
            "turn_text": turn_text,
            "start_time": row.get("start_time"),
            "end_time": row.get("end_time"),
            "duration": row.get("duration"),
            "speaker_role": row.get("inferred_speaker_role"),
            "speaker_name": row.get("inferred_speaker_name"),
            "word_count": len(turn_text.split()),
            "score": score,
        }

    def _scan_turns_duckdb(self, query: str, mode: str,
                           speaker_role: Optional[str],
                           stop_after: Optional[int]
                           ) -> Optional[List[Dict[str, Any]]]:
        """
        A corpus-wide ``exact`` or ``regex`` scan run by DuckDB, or None when
        DuckDB is not installed.

        The same matching as the Arrow scan (RE2 regexes, case-insensitive
        substrings), but DuckDB decodes the part files on several threads
        whatever ``OMP_NUM_THREADS`` says, where Arrow follows it and on a
        shared host often gets one. Hits come back in file order, so a limit
        keeps the first ones, as the Arrow scan does.
        """
        try:
            import duckdb
        except ImportError:
            return None
        sm = self.shard_map
        paths = []
        for part in sm.parts("turns_text"):
            rel = sm.relpath("turns_text", part)
            if self._source.exists_locally(rel):
                paths.append(os.path.join(self._source.root, rel))
        if not paths:
            return []
        names = set(self._open_parquet(paths[0]).schema_arrow.names)
        cols = [c for c in self._SCAN_COLUMNS if c in names]
        if speaker_role is not None and "inferred_speaker_role" not in names:
            return []

        files = ", ".join("'" + p.replace("'", "''") + "'" for p in paths)
        pred = ("regexp_matches(turn_text, ?)" if mode == "regex"
                else "contains(lower(turn_text), lower(?))")
        params: List[Any] = [query]
        if speaker_role is not None:
            pred += " AND inferred_speaker_role = ?"
            params.append(speaker_role)
        sql = (f"SELECT {', '.join(cols)} FROM read_parquet([{files}]) "
               f"WHERE {pred}")
        if stop_after is not None:
            sql += f" LIMIT {int(stop_after)}"
        con = duckdb.connect()
        try:
            con.execute(f"SET threads = {min(8, os.cpu_count() or 1)}")
            con.execute("SET enable_progress_bar = false")
            table = con.execute(sql, params).fetch_arrow_table()
        finally:
            con.close()
        return [self._hit_dict(row, 1.0) for row in table.to_pylist()]

    def _warn_scanning(self, n_pods: int) -> None:
        """Say what a scan actually covered, once."""
        if getattr(self, "_scan_warned", False):
            return
        self._scan_warned = True
        logger.warning(
            "No full-text index present, so searching by scanning the %d "
            "podcast(s) with turn data on disk. Results cover only local data, "
            "and 'fts' ranking is term frequency rather than BM25. For the full "
            "corpus, load with SPORCDataset(include_search_db=True).",
            n_pods,
        )

    def _ensure_search_db(self) -> None:
        """
        Open turns_search.duckdb on first text search, with the text if present.

        The index and the turn text ship as two files. ``turns_search.duckdb``
        holds the inverted index and enough columns to identify a hit; it does
        not hold the text, which would nearly triple it. ``turns_text.duckdb``
        holds the text and is optional, so it is attached when it happens to be
        there and simply left out when it is not.

        Sets ``_has_text_db``, which decides whether a search can return the
        matched text from SQL or has to fall back to the Parquet scan.
        """
        if self._search_db_con is not None:
            return
        try:
            import duckdb
        except ImportError:
            raise ImportError(
                "DuckDB is required for full-text search. "
                "Install it with: pip install duckdb"
            )
        path = os.path.join(self._meta_dir, "turns_search.duckdb")
        if not os.path.exists(path):
            raise IndexNotBuiltError(
                f"DuckDB search database not found at {path}. It is excluded "
                "from the default download because of its size (~14 GB); "
                "fetch it with SPORCDataset(include_search_db=True). To build "
                "it from local Parquet instead: python scripts/build_indexes.py "
                f"--data-dir {self.data_dir} --phase 3"
            )
        logger.info("Opening DuckDB search database at %s", path)
        con = duckdb.connect(path, read_only=True)
        con.execute("LOAD fts")

        text_path = os.path.join(self._meta_dir, "turns_text.duckdb")
        self._has_text_db = os.path.exists(text_path)
        if self._has_text_db:
            con.execute(f"ATTACH '{text_path}' AS txt (READ_ONLY)")
            logger.info("Attached turn text database at %s", text_path)
        else:
            logger.info(
                "turns_text.duckdb is not present, so ranked search will return "
                "turn identifiers without the text, and substring/regex search "
                "will scan local Parquet instead. Fetch it with "
                "SPORCDataset(include_search_db=True, include_turn_text=True)."
            )
        self._search_db_con = con

    # ------------------------------------------------------------------
    # Full-text transcript search
    # ------------------------------------------------------------------
    def search_turns(
        self,
        query: str,
        *,
        mode: str = "fts",
        podcast_id: Optional[str] = None,
        episode_id: Optional[str] = None,
        speaker_role: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """
        Search turn text across the corpus.

        Args:
            query: Search query string.
            mode: "fts" (BM25 ranked), "exact" (case-insensitive substring)
                or "regex". A regex is case-sensitive, as in DuckDB and
                Python; start it with ``(?i)`` to ignore case.
            podcast_id: Filter to a specific podcast.
            episode_id: Filter to a specific episode.
            speaker_role: Filter by speaker role ("host", "guest", etc.).
            limit: Maximum results to return.
            offset: Number of results to skip.

        Returns:
            List of dicts with episode_id, podcast_id, turn_count,
            turn_text, start_time, end_time, speaker_role, score.

        Uses the DuckDB full-text index when present. Without it, falls back to
        scanning the turn partitions on disk, which is the intended path for a
        subset of the corpus: scanning ~400 podcasts takes about a second,
        where the index costs 14 GB.
        """
        if not self.has_search_db():
            pods = [podcast_id] if podcast_id else self.local_turn_podcast_ids()
            self._warn_scanning(len(pods))
            rows = self._scan_turns(
                query, mode=mode, podcast_id=podcast_id,
                episode_id=episode_id, speaker_role=speaker_role,
                stop_after=offset + limit,
            )
            return rows[offset:offset + limit]

        self._ensure_search_db()
        con = self._search_db_con

        # "exact" and "regex" match against the text itself, which the index
        # database does not carry. With the optional text database attached they
        # run in SQL; without it there is nothing to match against, so they fall
        # back to scanning local Parquet. "fts" needs no text to rank, only to
        # display, so it always runs here.
        if mode in ("exact", "regex") and not self._has_text_db:
            pods = [podcast_id] if podcast_id else self.local_turn_podcast_ids()
            self._warn_scanning(len(pods))
            rows = self._scan_turns(
                query, mode=mode, podcast_id=podcast_id,
                episode_id=episode_id, speaker_role=speaker_role,
                stop_after=offset + limit,
            )
            return rows[offset:offset + limit]

        where_clauses = []
        params = []

        if podcast_id:
            where_clauses.append("t.podcast_id = ?")
            params.append(podcast_id)
        if episode_id:
            where_clauses.append("t.episode_id = ?")
            params.append(episode_id)
        if speaker_role:
            where_clauses.append("t.speaker_role = ?")
            params.append(speaker_role)

        where_sql = ""
        if where_clauses:
            where_sql = "WHERE " + " AND ".join(where_clauses)

        # Text comes from the attached database when it is there. Selecting it
        # is what makes the difference between returning a snippet and returning
        # a pointer, so the column list is built once and reused.
        text_col = "x.turn_text" if self._has_text_db else "NULL AS turn_text"
        text_join = ("JOIN txt.turn_text x USING (episode_id, turn_count)"
                     if self._has_text_db else "")

        if mode == "fts":
            # Rank first, then attach text to the handful of rows that survive.
            # Joining before the LIMIT joins all 185M scored rows to get twenty,
            # which measured about 20 seconds of pure waste per query.
            inner_where = " AND ".join(c.replace("t.", "") for c in where_clauses)
            sql = f"""
                WITH top AS (
                    SELECT episode_id, podcast_id, turn_count, start_time,
                           end_time, duration, speaker_role, speaker_name,
                           word_count, score
                    FROM (
                        SELECT *, fts_main_turns.match_bm25(row_id, ?) AS score
                        FROM turns
                    )
                    WHERE score IS NOT NULL
                    {"AND " + inner_where if inner_where else ""}
                    ORDER BY score DESC
                    LIMIT ? OFFSET ?
                )
                SELECT top.episode_id, top.podcast_id, top.turn_count,
                       {text_col}, top.start_time, top.end_time, top.duration,
                       top.speaker_role, top.speaker_name, top.word_count,
                       top.score
                FROM top {text_join.replace("USING (episode_id, turn_count)",
                                            "ON x.episode_id = top.episode_id "
                                            "AND x.turn_count = top.turn_count")}
                ORDER BY top.score DESC
            """
            result = con.execute(sql, [query, limit, offset] + params)
        elif mode in ("exact", "regex"):
            # Both match on the text, so they drive from the text table and pick
            # the metadata up afterwards. Reaching this point means the text
            # database is attached; without it these modes scanned Parquet above.
            predicate = ("x.turn_text ILIKE ?" if mode == "exact"
                         else "regexp_matches(x.turn_text, ?)")
            pattern = f"%{query}%" if mode == "exact" else query
            sql = f"""
                SELECT t.episode_id, t.podcast_id, t.turn_count, x.turn_text,
                       t.start_time, t.end_time, t.duration, t.speaker_role,
                       t.speaker_name, t.word_count, 1.0 AS score
                FROM txt.turn_text x
                JOIN turns t ON t.episode_id = x.episode_id
                            AND t.turn_count = x.turn_count
                WHERE {predicate}
                {"AND " + " AND ".join(where_clauses) if where_clauses else ""}
                LIMIT ? OFFSET ?
            """
            result = con.execute(sql, [pattern] + params + [limit, offset])
        else:
            raise ValueError(f"Invalid search mode: {mode!r}. Use 'fts', 'exact', or 'regex'.")

        columns = [desc[0] for desc in result.description]
        rows = result.fetchall()
        return [dict(zip(columns, row)) for row in rows]

    def search_episodes_by_text(
        self,
        query: str,
        *,
        mode: str = "fts",
        limit: int = 100,
    ) -> List[Dict[str, Any]]:
        """
        Find episodes containing matching text.

        Args:
            query: Search query string.
            mode: "fts" (BM25 ranked), "exact" (ILIKE), or "regex".
            limit: Maximum number of episodes to return.

        Returns:
            List of dicts with episode_id, podcast_id, match_count, best_score.

        Falls back to scanning local partitions when the full-text index is
        absent; see :meth:`search_turns`.
        """
        if not self.has_search_db():
            self._warn_scanning(len(self.local_turn_podcast_ids()))
            agg: Dict[tuple, Dict[str, Any]] = {}
            for r in self._scan_turns(query, mode=mode):
                key = (r["episode_id"], r["podcast_id"])
                cur = agg.get(key)
                if cur is None:
                    agg[key] = {
                        "episode_id": r["episode_id"],
                        "podcast_id": r["podcast_id"],
                        "match_count": 1,
                        "best_score": r["score"],
                    }
                else:
                    cur["match_count"] += 1
                    cur["best_score"] = max(cur["best_score"], r["score"])
            out = sorted(agg.values(), key=lambda d: d["best_score"], reverse=True)
            return out[:limit]

        self._ensure_search_db()
        con = self._search_db_con

        if mode == "fts":
            sql = """
                WITH scored AS (
                    SELECT *, fts_main_turns.match_bm25(row_id, ?) AS score
                    FROM turns
                    WHERE score IS NOT NULL
                )
                SELECT episode_id, podcast_id,
                       COUNT(*) AS match_count,
                       MAX(score) AS best_score
                FROM scored
                GROUP BY episode_id, podcast_id
                ORDER BY best_score DESC
                LIMIT ?
            """
            result = con.execute(sql, [query, limit])
        elif mode == "exact":
            sql = """
                SELECT episode_id, podcast_id,
                       COUNT(*) AS match_count,
                       1.0 AS best_score
                FROM turns
                WHERE turn_text ILIKE ?
                GROUP BY episode_id, podcast_id
                ORDER BY match_count DESC
                LIMIT ?
            """
            result = con.execute(sql, [f"%{query}%", limit])
        elif mode == "regex":
            sql = """
                SELECT episode_id, podcast_id,
                       COUNT(*) AS match_count,
                       1.0 AS best_score
                FROM turns
                WHERE regexp_matches(turn_text, ?)
                GROUP BY episode_id, podcast_id
                ORDER BY match_count DESC
                LIMIT ?
            """
            result = con.execute(sql, [query, limit])
        else:
            raise ValueError(f"Invalid search mode: {mode!r}.")

        columns = [desc[0] for desc in result.description]
        rows = result.fetchall()
        return [dict(zip(columns, row)) for row in rows]

    # ------------------------------------------------------------------
    # Speaker name search
    # ------------------------------------------------------------------
    def search_by_speaker_name(
        self,
        name: str,
        *,
        role: Optional[str] = None,
        exact: bool = False,
        limit: int = 100,
    ) -> List[Dict[str, Any]]:
        """
        Find episodes where a name was predicted as host or guest.

        .. warning::
            ``role="guest"`` finds episodes where the name was **predicted** as a
            guest, which is not the same as episodes the person appeared on. The
            underlying ``guest_predicted_names`` is extracted from text and
            cannot distinguish "we're joined by X" from "let's talk about X", so
            people who were merely discussed are returned as guests.

            The effect is large, not marginal. Validating every cross-podcast
            guest in SPoRC against ``guest_speaker_labels`` (i.e. requiring that
            the person was actually diarized) leaves **940 of 37,275 names —
            2.5%**. George Floyd is listed as a guest on 237 podcasts in
            May–June 2020 and appeared on none of them.

            To keep only real appearances, check that the name is a key of the
            episode's ``guest_speaker_labels``::

                hits = sporc.search_by_speaker_name("Jane Smith", role="guest")
                for h in hits:
                    ep = sporc._parquet_backend.build_episode_object(
                        h["podcast_id"], h["episode_id"])
                    if "jane smith" in {k.lower() for k in ep.guest_speaker_labels}:
                        ...   # she actually spoke

            That check removes ~98% of the artefact but not all of it: name
            attribution occasionally pins a mentioned name onto a real speaker.

        Args:
            name: Speaker name to search for.
            role: Filter by role ("host", "guest", "neither", or None for any).
            exact: If True, require exact name match; otherwise substring.
            limit: Maximum results.

        Returns:
            List of dicts with episode_id, podcast_id, name_original, role.
        """
        self._ensure_speaker_index()
        df = self._speaker_index_df

        if role and role.lower() == "guest":
            warnings.warn(
                "search_by_speaker_name(role='guest') returns episodes where a "
                "name was predicted as a guest, including people who were only "
                "mentioned. Corpus-wide, only ~2.5% of cross-podcast 'guests' "
                "were actually diarized. Validate hits against the episode's "
                "guest_speaker_labels before treating them as appearances.",
                UserWarning,
                stacklevel=3,
            )

        name_lower = name.lower().strip()

        if exact:
            mask = df["name_normalized"] == name_lower
        else:
            mask = df["name_normalized"].str.contains(name_lower, na=False)

        if role:
            mask = mask & (df["role"] == role.lower())

        result = df[mask].head(limit)
        return result[["episode_id", "podcast_id", "name_original", "role"]].to_dict(
            orient="records"
        )

    # ------------------------------------------------------------------
    # Concordance / KWIC
    # ------------------------------------------------------------------
    def concordance(
        self,
        word: str,
        *,
        context_words: int = 10,
        speaker_role: Optional[str] = None,
        podcast_id: Optional[str] = None,
        limit: int = 100,
    ) -> List[Dict[str, Any]]:
        """
        Key Word In Context search.

        Args:
            word: Word or phrase to find.
            context_words: Number of context words on each side.
            speaker_role: Filter by speaker role.
            podcast_id: Filter to a specific podcast.
            limit: Maximum results.

        Returns:
            List of dicts with left_context, keyword, right_context,
            episode_id, podcast_id, speaker_role, speaker_name,
            start_time, end_time.

        Needs ``turns_text.duckdb``, not just the index: KWIC matches on the
        text. Falls back to scanning local partitions when the text is not
        queryable; see :meth:`search_turns`.

        Note:
            Substring matching cannot use the full-text index -- ``ILIKE`` has
            to look at every row -- so an unfiltered call reads the whole
            30 GB text database: about 110 seconds on the full corpus cold,
            considerably less once the file is in the page cache. Pass
            ``podcast_id`` to bound it.
        """
        # KWIC matches on the text, which the index database stopped carrying in
        # dataset 1.1 -- it lives in the optional turns_text.duckdb now. So this
        # needs the text database, not merely the search one, and falls back to
        # the Parquet scan whenever the text is not queryable.
        if self.has_search_db():
            self._ensure_search_db()
        if not (self.has_search_db() and self._has_text_db):
            pods = [podcast_id] if podcast_id else self.local_turn_podcast_ids()
            self._warn_scanning(len(pods))
            row_dicts = self._scan_turns(
                word, mode="exact", podcast_id=podcast_id,
                speaker_role=speaker_role, stop_after=limit,
            )[:limit]
        else:
            con = self._search_db_con

            where_clauses = ["x.turn_text ILIKE ?"]
            params = [f"%{word}%"]

            if speaker_role:
                where_clauses.append("t.speaker_role = ?")
                params.append(speaker_role)
            if podcast_id:
                where_clauses.append("t.podcast_id = ?")
                params.append(podcast_id)

            where_sql = " AND ".join(where_clauses)

            # Driven from the text table, like search_turns' exact mode: the
            # predicate is on the text, so matching first and picking the
            # metadata up afterwards avoids scanning all 185M index rows.
            sql = f"""
                SELECT t.episode_id, t.podcast_id, x.turn_text, t.speaker_role,
                       t.speaker_name, t.start_time, t.end_time
                FROM txt.turn_text x
                JOIN turns t ON t.episode_id = x.episode_id
                            AND t.turn_count = x.turn_count
                WHERE {where_sql}
                LIMIT ?
            """
            result = con.execute(sql, params + [limit])
            columns = [desc[0] for desc in result.description]
            row_dicts = [dict(zip(columns, row)) for row in result.fetchall()]

        kwic_results = []
        word_pattern = re.compile(re.escape(word), re.IGNORECASE)

        for row_dict in row_dicts:
            text = row_dict["turn_text"]
            match = word_pattern.search(text)
            if not match:
                continue

            # Split into words preserving positions
            words = text.split()
            # Find the word index of the match. The tokens fully before the
            # match give its index; only when the match starts inside a token
            # (e.g. searching "ike" in "like") does that last partial token
            # need discounting.
            char_pos = match.start()
            prefix = text[:char_pos]
            word_idx = len(prefix.split())
            if prefix and not prefix[-1].isspace():
                word_idx -= 1
            if word_idx < 0:
                word_idx = 0

            # Count how many words the keyword spans
            kw_word_count = len(word.split())

            left_start = max(0, word_idx - context_words)
            right_end = min(len(words), word_idx + kw_word_count + context_words)

            left_ctx = " ".join(words[left_start:word_idx])
            keyword = " ".join(words[word_idx : word_idx + kw_word_count])
            right_ctx = " ".join(words[word_idx + kw_word_count : right_end])

            kwic_results.append(
                {
                    "left_context": left_ctx,
                    "keyword": keyword,
                    "right_context": right_ctx,
                    "episode_id": row_dict["episode_id"],
                    "podcast_id": row_dict["podcast_id"],
                    "speaker_role": row_dict["speaker_role"],
                    "speaker_name": row_dict["speaker_name"],
                    "start_time": row_dict["start_time"],
                    "end_time": row_dict["end_time"],
                }
            )

        return kwic_results

    # ------------------------------------------------------------------
    # Episode & Turn Metrics
    # ------------------------------------------------------------------
    def get_episode_metrics(self, episode_id: str) -> Optional[Dict[str, Any]]:
        """
        Get precomputed metrics for an episode.

        Args:
            episode_id: The episode to look up.

        Returns:
            Dict of metrics or None if not found.
        """
        self._ensure_episode_metrics_df()
        df = self._episode_metrics_df
        match = df[df["episode_id"] == episode_id]
        if match.empty:
            return None
        return match.iloc[0].to_dict()

    def filter_episodes_by_metrics(
        self,
        *,
        min_word_count: Optional[int] = None,
        max_word_count: Optional[int] = None,
        min_turn_count: Optional[int] = None,
        max_turn_count: Optional[int] = None,
        min_speaking_rate: Optional[float] = None,
        max_speaking_rate: Optional[float] = None,
        min_discourse_marker_rate: Optional[float] = None,
        max_discourse_marker_rate: Optional[float] = None,
        min_host_proportion: Optional[float] = None,
        max_host_proportion: Optional[float] = None,
        min_avg_gap: Optional[float] = None,
        max_avg_gap: Optional[float] = None,
        limit: int = 10000,
    ) -> List[Dict[str, Any]]:
        """
        Filter episodes by precomputed metrics.

        Args:
            min_word_count / max_word_count: Word count range.
            min_turn_count / max_turn_count: Turn count range.
            min_speaking_rate / max_speaking_rate: Words per second range.
            min_discourse_marker_rate / max_discourse_marker_rate: Markers per 1000 words.
            min_host_proportion / max_host_proportion: Host word proportion range.
            min_avg_gap / max_avg_gap: Average gap duration range.
            limit: Maximum results.

        Returns:
            List of episode metric dicts.
        """
        self._ensure_episode_metrics_df()
        df = self._episode_metrics_df

        if min_word_count is not None:
            df = df[df["total_word_count"] >= min_word_count]
        if max_word_count is not None:
            df = df[df["total_word_count"] <= max_word_count]
        if min_turn_count is not None:
            df = df[df["total_turn_count"] >= min_turn_count]
        if max_turn_count is not None:
            df = df[df["total_turn_count"] <= max_turn_count]
        if min_speaking_rate is not None:
            df = df[df["avg_words_per_second"] >= min_speaking_rate]
        if max_speaking_rate is not None:
            df = df[df["avg_words_per_second"] <= max_speaking_rate]
        if min_discourse_marker_rate is not None:
            df = df[df["discourse_marker_rate"] >= min_discourse_marker_rate]
        if max_discourse_marker_rate is not None:
            df = df[df["discourse_marker_rate"] <= max_discourse_marker_rate]
        if min_host_proportion is not None:
            df = df[df["host_word_proportion"] >= min_host_proportion]
        if max_host_proportion is not None:
            df = df[df["host_word_proportion"] <= max_host_proportion]
        if min_avg_gap is not None:
            df = df[df["avg_gap_duration"] >= min_avg_gap]
        if max_avg_gap is not None:
            df = df[df["avg_gap_duration"] <= max_avg_gap]

        return df.head(limit).to_dict(orient="records")

    def get_turn_metrics(
        self, podcast_id: str, episode_id: str
    ) -> List[Dict[str, Any]]:
        """
        Get precomputed turn-level metrics for an episode.

        Args:
            podcast_id: The podcast partition key.
            episode_id: The episode to look up.

        Returns:
            List of turn metric dicts sorted by turn_count.
        """
        table = self._read_tree("turns_metrics", podcast_id)
        if table is None:
            raise IndexNotBuiltError(
                f"Turn metrics not found for podcast_id={podcast_id}. "
                "Build them with: python scripts/build_indexes.py --data-dir "
                f"{self.data_dir} --phase 2"
            )

        import pyarrow.compute as pc

        mask = pc.equal(table.column("episode_id"), episode_id)
        table = table.filter(mask)

        if table.num_rows == 0:
            return []

        sort_indices = pc.sort_indices(table, sort_keys=[("turn_count", "ascending")])
        table = table.take(sort_indices)

        cols = table.to_pydict()
        n = table.num_rows
        return [{k: cols[k][i] for k in cols} for i in range(n)]

    # ------------------------------------------------------------------
    # Audio word estimation
    # ------------------------------------------------------------------
    def estimate_word_audio(
        self,
        podcast_id: str,
        episode_id: str,
        word: str,
        occurrence: int = 0,
    ) -> Optional[Dict[str, Any]]:
        """
        Estimate the audio time range of a word by interpolating its character
        offset within the turn.

        .. deprecated:: 1.1
            This is a text heuristic, not acoustic alignment. It assumes every
            character takes equally long to say, so its error grows with turn
            length -- in a 60-second turn it can be seconds out, which is orders
            of magnitude more than a word lasts. ``confidence`` is a function of
            turn duration alone (``10 / turn_duration``) and reflects no
            property of the audio. Use :func:`sporc.phonetics.align_turn` for
            real, audio-derived word timings.

            It remains useful for rough navigation ("roughly where in this
            episode is this word said?"), which needs no audio and no model.

        Args:
            podcast_id: The podcast partition key.
            episode_id: The episode to search in.
            word: The word to locate.
            occurrence: Which occurrence (0-indexed) to return.

        Returns:
            Dict with mp3_url, estimated_start, estimated_end,
            turn_start, turn_end, turn_text, confidence.
            None if the word is not found.
        """
        warnings.warn(
            "estimate_word_audio() interpolates word timing from character "
            "offsets and is not acoustic alignment; its error grows with turn "
            "length and its 'confidence' is derived from turn duration alone. "
            "For real word timings use sporc.phonetics.align_turn(). This "
            "method remains valid only for rough navigation.",
            DeprecationWarning,
            stacklevel=2,
        )
        turns = self.get_turns_for_episode(podcast_id, episode_id)
        if not turns:
            return None

        # The turn rows no longer carry it; the episode row does.
        erow = self.get_episode_by_id(episode_id) or {}
        episode_mp3_url = str(erow.get("mp3_url", "")) or ""

        word_lower = word.lower()
        found_count = 0

        for turn in turns:
            text = str(turn.get("turn_text", ""))
            text_lower = text.lower()

            # Find all occurrences of the word in this turn
            start_search = 0
            while True:
                idx = text_lower.find(word_lower, start_search)
                if idx == -1:
                    break

                if found_count == occurrence:
                    # Estimate timing based on character position
                    turn_start = float(turn.get("start_time", 0))
                    turn_end = float(turn.get("end_time", 0))
                    turn_duration = turn_end - turn_start

                    if turn_duration <= 0 or len(text) == 0:
                        return None

                    # Linear interpolation based on character offset
                    char_ratio_start = idx / len(text)
                    char_ratio_end = (idx + len(word)) / len(text)

                    est_start = turn_start + char_ratio_start * turn_duration
                    est_end = turn_start + char_ratio_end * turn_duration

                    # Confidence: lower for longer turns (less precise)
                    confidence = min(1.0, 10.0 / max(turn_duration, 1.0))

                    return {
                        "mp3_url": turn.get("mp3_url") or episode_mp3_url,
                        "estimated_start": round(est_start, 2),
                        "estimated_end": round(est_end, 2),
                        "turn_start": turn_start,
                        "turn_end": turn_end,
                        "turn_text": text,
                        "confidence": round(confidence, 3),
                    }

                found_count += 1
                start_search = idx + 1

        return None

    # ------------------------------------------------------------------
    # Counts
    # ------------------------------------------------------------------
    @property
    def num_podcasts(self) -> int:
        return self._num_podcasts

    @property
    def num_episodes(self) -> int:
        return self._num_episodes

    @property
    def manifest(self) -> Dict[str, Any]:
        return dict(self._manifest)
