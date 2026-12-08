"""
The episode and podcast catalogs, held as memory-mapped Arrow tables.

Up to 1.2 the backend read ``episode_catalog.parquet`` into a pandas DataFrame
at startup and built a Python dict from every episode id to its row. That is
fine at 1.1 million episodes and does not survive ten million: the DataFrame
alone runs to several gigabytes once list and string columns become Python
objects, and the dict adds about a gigabyte more before anything has been asked.

This module keeps the catalogs as Arrow instead. On first load each catalog is
copied, a batch at a time, into an uncompressed Arrow IPC file next to the
Parquet, and every later load memory-maps that file. Opening it costs
milliseconds whatever its size, and memory use follows what is actually read
rather than how big the catalog is.

Lookups use numpy arrays derived once and cached beside the IPC file:

- ``codes``: for every episode row, the row of its podcast in the podcast
  catalog (``-1`` when the podcast is not in the catalog).
- ``rows_by_podcast`` and ``offsets``: episode rows grouped by podcast, so one
  podcast's episodes are a slice rather than a scan.
- ``sorted_ids`` and ``id_order``: episode ids sorted as fixed-width bytes, so
  finding an id is a binary search (``np.searchsorted``) and finding ten
  thousand is one vectorised call.
- ``dates.<column>``: a date column parsed to epoch milliseconds, written the
  first time a date filter reads it.

When the catalog's directory is read-only (a shared snapshot, say) the cache
goes under ``$XDG_CACHE_HOME/sporc/catalogs`` instead; ``SPORC_CACHE_DIR``
overrides both. When no location can be written, the catalog is read into
memory as before, which still works.
"""

import hashlib
import logging
import os
import re
from typing import Dict, Iterable, List, Optional

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.ipc as ipc
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

#: Bumped whenever the files written here change shape, so an old cache is
#: rebuilt rather than misread.
CACHE_FORMAT = 1

#: Rows per batch when copying Parquet into the IPC cache. Peak memory during
#: the copy is one batch, not the catalog.
_COPY_BATCH_ROWS = 65_536

#: Episode ids longer than this are looked up through a dict instead of the
#: fixed-width array, which would otherwise pad every id to the longest one.
_MAX_FIXED_ID_BYTES = 64


# ---------------------------------------------------------------------------
# Where caches go
# ---------------------------------------------------------------------------

def _user_cache_root() -> str:
    base = os.environ.get("XDG_CACHE_HOME") or os.path.join(
        os.path.expanduser("~"), ".cache")
    return os.path.join(base, "sporc", "catalogs")


def as_pylist(column) -> list:
    """
    An Arrow column as a Python list.

    String columns go through numpy, which is about ten times faster than
    ``to_pylist()``; other types keep ``to_pylist()`` so nulls stay ``None``
    rather than becoming NaN.
    """
    t = column.type
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return column.to_numpy(zero_copy_only=False).tolist()
    return column.to_pylist()


def resolve_cache_dir(meta_dir: str) -> Optional[str]:
    """
    Directory to write derived catalog caches into, or None if none is usable.

    ``meta_dir`` itself when it is writable, which keeps the cache next to the
    data it describes. Otherwise a per-dataset directory under the user cache,
    named by a hash of the dataset's real path so two snapshots never share one.

    Setting ``SPORC_CACHE_DIR`` sends every cache there (again one directory
    per dataset), which keeps a shared or released dataset directory free of
    files only one user's machine needs.
    """
    forced = os.environ.get("SPORC_CACHE_DIR")
    if not forced and os.access(meta_dir, os.W_OK):
        return meta_dir
    real = os.path.realpath(meta_dir)
    digest = hashlib.sha1(real.encode()).hexdigest()[:16]
    fallback = os.path.join(forced or _user_cache_root(), digest)
    try:
        os.makedirs(fallback, exist_ok=True)
    except OSError as e:
        logger.warning("No writable cache directory for %s (%s); catalogs "
                       "will be read into memory on every load.", meta_dir, e)
        return None
    if not os.access(fallback, os.W_OK):
        return None
    if forced:
        logger.info("SPORC_CACHE_DIR is set; caching catalogs in %s", fallback)
    else:
        logger.info("%s is read-only; caching catalogs in %s", meta_dir,
                    fallback)
    return fallback


def file_signature(path: str) -> str:
    """
    Size and modification time of *path*, as a cache validity stamp.

    Not content-based, unlike the pickled index cache: these caches are never
    shipped, only built on the machine that reads them. A download that rewrites
    mtimes costs one rebuild here, which is cheap next to hashing gigabytes on
    every load.
    """
    st = os.stat(path)
    return f"{st.st_size}:{st.st_mtime_ns}"


def _read_sig(path: str) -> Optional[str]:
    try:
        with open(path) as f:
            return f.read().strip()
    except OSError:
        return None


def _write_sig(path: str, sig: str) -> None:
    with open(path, "w") as f:
        f.write(sig)


# ---------------------------------------------------------------------------
# Memory-mapped tables
# ---------------------------------------------------------------------------

def open_mapped(path: str) -> pa.Table:
    """Memory-map an Arrow IPC file written by :func:`mapped_table`."""
    source = pa.memory_map(path, "r")
    return ipc.open_file(source).read_all()


def mapped_table(parquet_path: str, cache_dir: Optional[str], name: str
                 ) -> pa.Table:
    """
    *parquet_path* as an Arrow table, memory-mapped from a cache when possible.

    The first call copies the Parquet into ``<cache_dir>/_<name>.arrow`` a
    batch at a time and maps the copy; later calls map it directly, provided the
    Parquet has not changed since. Falls back to an in-memory read when there is
    no cache directory or the copy fails.
    """
    if cache_dir is None:
        return pq.read_table(parquet_path)

    target = os.path.join(cache_dir, f"_{name}.arrow")
    sig_path = target + ".sig"
    want = f"{CACHE_FORMAT}:{file_signature(parquet_path)}"
    if os.path.exists(target) and _read_sig(sig_path) == want:
        try:
            return open_mapped(target)
        except (OSError, pa.ArrowInvalid) as e:
            logger.warning("Could not map %s (%s); rebuilding it", target, e)

    tmp = f"{target}.tmp.{os.getpid()}"
    try:
        pf = pq.ParquetFile(parquet_path)
        with pa.OSFile(tmp, "wb") as sink:
            with ipc.new_file(sink, pf.schema_arrow) as writer:
                for batch in pf.iter_batches(batch_size=_COPY_BATCH_ROWS):
                    writer.write_batch(batch)
        os.replace(tmp, target)
        _write_sig(sig_path, want)
        logger.info("Cached %s as %s", os.path.basename(parquet_path), target)
        return open_mapped(target)
    except (OSError, pa.ArrowException) as e:
        logger.warning("Could not cache %s (%s); reading it into memory",
                       parquet_path, e)
        try:
            os.remove(tmp)
        except OSError:
            pass
        return pq.read_table(parquet_path)


# ---------------------------------------------------------------------------
# Sorted-key lookup
# ---------------------------------------------------------------------------

def _bool(mask) -> np.ndarray:
    return pc.fill_null(mask, False).to_numpy(zero_copy_only=False)


def _as_numpy_bytes(values: List[str], width: int) -> np.ndarray:
    return np.array([v.encode("utf-8") for v in values], dtype=f"S{width}")


class KeyIndex:
    """
    Find the rows holding given string keys, without a Python dict per row.

    Keys are sorted once as fixed-width bytes, so a lookup is a binary search
    and a batch of lookups is one ``np.searchsorted``. Duplicate keys resolve
    to their first row; :meth:`rows_for` returns all of them.

    Falls back to a dict when keys are too long for the fixed-width array to be
    a saving, or are null.
    """

    def __init__(self, sorted_keys: Optional[np.ndarray],
                 order: Optional[np.ndarray],
                 fallback: Optional[Dict[str, List[int]]] = None) -> None:
        self._sorted = sorted_keys
        self._order = order
        self._fallback = fallback

    @classmethod
    def build(cls, column) -> "KeyIndex":
        """
        Build from an Arrow string column (chunked or not).

        Null keys are left out, so a column that is mostly null -- an
        attribution column, say -- costs only its non-null rows.
        """
        if isinstance(column, pa.ChunkedArray):
            column = column.combine_chunks() if column.num_chunks != 1 \
                else column.chunk(0)
        if not pa.types.is_string(column.type) and \
                not pa.types.is_large_string(column.type):
            column = column.cast(pa.string())
        valid = np.flatnonzero(_bool(pc.is_valid(column)))
        if len(valid) == 0:
            return cls(np.array([], dtype="S1"), np.array([], dtype=np.int64))
        present = column.take(pa.array(valid)) if len(valid) < len(column) \
            else column
        width = pc.max(pc.binary_length(present.cast(pa.binary()))).as_py() or 1
        if width > _MAX_FIXED_ID_BYTES:
            fallback: Dict[str, List[int]] = {}
            for i, key in zip(valid.tolist(), as_pylist(present)):
                fallback.setdefault(key, []).append(i)
            return cls(None, None, fallback)
        local = pc.sort_indices(present).to_numpy().astype(np.int64)
        sorted_keys = _as_numpy_bytes(
            as_pylist(present.take(pa.array(local))), width)
        return cls(sorted_keys, valid[local].astype(np.int64))

    # -- persistence -------------------------------------------------------

    def save(self, prefix: str) -> bool:
        """Write the arrays as ``<prefix>.keys.npy`` / ``.order.npy``."""
        if self._sorted is None:
            return False
        np.save(prefix + ".keys.npy", self._sorted)
        np.save(prefix + ".order.npy", self._order)
        return True

    @classmethod
    def load(cls, prefix: str) -> Optional["KeyIndex"]:
        try:
            keys = np.load(prefix + ".keys.npy", mmap_mode="r")
            order = np.load(prefix + ".order.npy", mmap_mode="r")
        except (OSError, ValueError):
            return None
        return cls(keys, order)

    # -- lookups -----------------------------------------------------------

    def _encode(self, keys: List[str]):
        """Keys as the stored fixed-width dtype, plus which were too long."""
        width = self._sorted.dtype.itemsize
        raw = [str(k).encode("utf-8") for k in keys]
        # A key longer than every stored key cannot match. Truncating it to
        # fit would make it match a stored prefix, so it is flagged instead.
        too_long = np.fromiter((len(b) > width for b in raw), dtype=bool,
                               count=len(raw))
        fixed = np.array([b"" if long_ else b
                          for b, long_ in zip(raw, too_long)],
                         dtype=self._sorted.dtype)
        return fixed, too_long

    def get(self, key: str) -> Optional[int]:
        """Row of *key*, or None."""
        r = int(self.get_many([key])[0])
        return None if r < 0 else r

    def get_many(self, keys: Iterable[str]) -> np.ndarray:
        """Row of each key in order, ``-1`` where absent."""
        keys = list(keys)
        if self._fallback is not None:
            return np.array([self._fallback.get(k, [-1])[0] for k in keys],
                            dtype=np.int64)
        if not len(self._sorted) or not keys:
            return np.full(len(keys), -1, dtype=np.int64)
        self._maybe_load_for(len(keys))
        enc, too_long = self._encode(keys)
        pos = np.searchsorted(self._sorted, enc, side="left")
        pos = np.minimum(pos, len(self._sorted) - 1)
        hit = (self._sorted[pos] == enc) & ~too_long
        return np.where(hit, np.asarray(self._order)[pos], -1).astype(np.int64)

    def _maybe_load_for(self, n_keys: int) -> None:
        """
        Read the arrays into memory when a lookup would fault in much of them.

        Each key's binary search touches about 20 pages of the memory map at
        random. On local disk that is cheap; on NFS, where the cache usually
        lives, a thousand keys cost seconds of page faults where reading the
        whole array once costs a fraction of one. Small lookups keep the map.
        """
        if not isinstance(self._sorted, np.memmap):
            return
        if n_keys * 20 * 4096 < self._sorted.nbytes // 4:
            return
        self._sorted = np.array(self._sorted)
        self._order = np.array(self._order)

    def rows_for(self, key: str) -> np.ndarray:
        """Every row holding *key*, in row order."""
        if self._fallback is not None:
            return np.array(self._fallback.get(key, []), dtype=np.int64)
        b = str(key).encode("utf-8")
        if len(b) > self._sorted.dtype.itemsize or not len(self._sorted):
            return np.array([], dtype=np.int64)
        probe = np.array([b], dtype=self._sorted.dtype)
        lo = int(np.searchsorted(self._sorted, probe, side="left")[0])
        hi = int(np.searchsorted(self._sorted, probe, side="right")[0])
        return np.sort(np.asarray(self._order[lo:hi]))

    def __len__(self) -> int:
        if self._fallback is not None:
            return sum(len(v) for v in self._fallback.values())
        return len(self._sorted)


def cached_key_index(column, cache_dir: Optional[str], name: str,
                     stamp: str) -> KeyIndex:
    """
    A :class:`KeyIndex` over *column*, persisted in *cache_dir* under *name*.

    Rebuilt when *stamp* changes. Sorting tens of millions of keys takes
    seconds, so the result is worth keeping between sessions.
    """
    if cache_dir is None:
        return KeyIndex.build(column)
    prefix = os.path.join(cache_dir, f"_{name}")
    want = f"{CACHE_FORMAT}:{stamp}"
    if _read_sig(prefix + ".sig") == want:
        loaded = KeyIndex.load(prefix)
        if loaded is not None:
            return loaded
    index = KeyIndex.build(column)
    try:
        if index.save(prefix):
            _write_sig(prefix + ".sig", want)
    except OSError as e:
        logger.warning("Could not cache %s: %s", name, e)
    return index


def group_rows(codes: np.ndarray, n_groups: int):
    """
    Rows grouped by integer code: ``(rows, offsets)``.

    ``rows[offsets[g]:offsets[g + 1]]`` are the rows with code ``g``, in their
    original order. Rows coded ``-1`` are left out.
    """
    codes = np.asarray(codes)
    order = np.argsort(codes, kind="stable")
    valid = codes[order] >= 0
    order = order[valid]
    counts = np.bincount(codes[codes >= 0], minlength=n_groups)
    offsets = np.zeros(n_groups + 1, dtype=np.int64)
    np.cumsum(counts, out=offsets[1:])
    return order.astype(np.int64), offsets


# ---------------------------------------------------------------------------
# The episode catalog
# ---------------------------------------------------------------------------

class EpisodeCatalog:
    """
    The episode catalog plus the indexes the backend looks episodes up with.

    Args:
        table: The catalog, normally memory-mapped.
        podcast_ids: Podcast ids in podcast-catalog order. ``codes`` refer to
            positions in this array.
        cache_dir: Where to persist the derived arrays, or None.
        stamp: Validity stamp for the derived arrays; they are rebuilt when it
            changes.
    """

    def __init__(self, table: pa.Table, podcast_ids: List[str],
                 cache_dir: Optional[str] = None, stamp: str = "") -> None:
        self.table = table
        self.num_rows = table.num_rows
        self._podcast_ids = podcast_ids
        self._cache_dir = cache_dir
        self._stamp = f"{CACHE_FORMAT}:{stamp}"
        self._codes: Optional[np.ndarray] = None
        self._rows_by_podcast: Optional[np.ndarray] = None
        self._offsets: Optional[np.ndarray] = None
        self._id_index: Optional[KeyIndex] = None
        self._date_cache: Dict[str, np.ndarray] = {}
        self._derived_checked = False

    # -- derived-array persistence -----------------------------------------

    def _derived_prefix(self) -> Optional[str]:
        if self._cache_dir is None:
            return None
        return os.path.join(self._cache_dir, "_episode_index")

    def _derived_valid(self) -> bool:
        prefix = self._derived_prefix()
        if prefix is None:
            return False
        return _read_sig(prefix + ".sig") == self._stamp

    def _load_derived(self) -> None:
        if self._derived_checked:
            return
        self._derived_checked = True
        prefix = self._derived_prefix()
        if prefix is None or not self._derived_valid():
            return
        try:
            self._codes = np.load(prefix + ".codes.npy", mmap_mode="r")
            self._rows_by_podcast = np.load(prefix + ".rows.npy", mmap_mode="r")
            self._offsets = np.load(prefix + ".offsets.npy", mmap_mode="r")
        except (OSError, ValueError):
            self._codes = self._rows_by_podcast = self._offsets = None
            return
        self._id_index = KeyIndex.load(prefix + ".ids")
        if (len(self._codes) != self.num_rows
                or len(self._offsets) != len(self._podcast_ids) + 1):
            self._codes = self._rows_by_podcast = self._offsets = None
            self._id_index = None

    def _save_derived(self) -> None:
        prefix = self._derived_prefix()
        if prefix is None:
            return
        try:
            np.save(prefix + ".codes.npy", np.asarray(self._codes))
            np.save(prefix + ".rows.npy", np.asarray(self._rows_by_podcast))
            np.save(prefix + ".offsets.npy", np.asarray(self._offsets))
            if self._id_index is not None:
                self._id_index.save(prefix + ".ids")
            _write_sig(prefix + ".sig", self._stamp)
        except OSError as e:
            logger.warning("Could not cache the episode index: %s", e)

    def build_indexes(self) -> None:
        """Compute every derived array now and persist them."""
        if self._derived_prefix() is None:
            self._ensure_grouping()
            self._ensure_id_index()
            return
        self._load_derived()
        if (self._codes is None or self._offsets is None
                or self._id_index is None):
            self._persist()

    # -- podcast grouping ---------------------------------------------------

    def _ensure_grouping(self) -> None:
        self._load_derived()
        if self._codes is not None and self._offsets is not None:
            return
        self._build_grouping()
        self._persist()

    def _build_grouping(self) -> None:
        pids = self.table.column("podcast_id")
        value_set = pa.array(self._podcast_ids, type=pa.string())
        idx = pc.index_in(pids, value_set=value_set)
        codes = idx.fill_null(-1).to_numpy().astype(np.int32)
        self._codes = codes
        self._rows_by_podcast, self._offsets = group_rows(
            codes, len(self._podcast_ids))

    def _persist(self) -> None:
        """
        Write the grouping and the id index, building whichever is missing.

        They share one stamp, so they are saved together. Whichever a session
        happens to need first triggers this; before, building the id index
        first left both unsaved and every process rebuilt it, which at five
        million episodes is half a minute.
        """
        if self._derived_prefix() is None:
            return
        if self._codes is None or self._offsets is None:
            self._build_grouping()
        if self._id_index is None:
            self._id_index = KeyIndex.build(self.table.column("episode_id"))
        self._save_derived()

    @property
    def codes(self) -> np.ndarray:
        """Podcast-catalog row of every episode row (``-1`` if unknown)."""
        self._ensure_grouping()
        return self._codes

    def rows_for_podcast(self, podcast_idx: int) -> np.ndarray:
        """Episode rows of the podcast at *podcast_idx*, in catalog order."""
        self._ensure_grouping()
        lo = int(self._offsets[podcast_idx])
        hi = int(self._offsets[podcast_idx + 1])
        return np.asarray(self._rows_by_podcast[lo:hi])

    def episode_counts(self) -> np.ndarray:
        """Episodes per podcast, in podcast-catalog order."""
        self._ensure_grouping()
        return np.diff(np.asarray(self._offsets))

    def mask_for_podcasts(self, podcast_idxs: Iterable[int]) -> np.ndarray:
        """Boolean mask over episode rows belonging to *podcast_idxs*."""
        self._ensure_grouping()
        wanted = np.zeros(len(self._podcast_ids) + 1, dtype=bool)
        idxs = np.fromiter(podcast_idxs, dtype=np.int64)
        if len(idxs):
            wanted[idxs] = True
        # codes of -1 index the trailing slot, which stays False.
        return wanted[np.asarray(self._codes)]

    # -- id lookup ----------------------------------------------------------

    def _ensure_id_index(self) -> KeyIndex:
        if self._id_index is None:
            self._load_derived()
        if self._id_index is None:
            self._id_index = KeyIndex.build(self.table.column("episode_id"))
            self._persist()
        return self._id_index

    def row_of(self, episode_id: str) -> Optional[int]:
        """Row of *episode_id*, or None."""
        return self._ensure_id_index().get(episode_id)

    def rows_of(self, episode_ids: Iterable[str]) -> np.ndarray:
        """Rows of *episode_ids* (``-1`` where absent), in the order given."""
        return self._ensure_id_index().get_many(episode_ids)

    # -- rows ---------------------------------------------------------------

    def row(self, idx: int) -> Dict:
        """One row as a dict of Python values."""
        return self.table.slice(int(idx), 1).to_pylist()[0]

    def take(self, rows, columns: Optional[List[str]] = None) -> pa.Table:
        """Rows *rows* (positions), optionally projected."""
        table = self.table if columns is None else self.table.select(columns)
        return table.take(pa.array(np.asarray(rows, dtype=np.int64)))

    # -- dates --------------------------------------------------------------

    def date_ms(self, column: str) -> np.ndarray:
        """
        *column* as float64 milliseconds since the epoch (NaN where unparseable).

        Accepts the formats seen in practice: a string holding a millisecond
        epoch (SPoRC's ``episode_date``), an ISO-8601 string, an integer epoch in
        seconds or milliseconds, or an Arrow timestamp. Cached per column.
        """
        cached = self._date_cache.get(column)
        if cached is not None:
            return cached
        # Parsing ten million date strings takes seconds, so the result is
        # kept on disk next to the other derived arrays, under the same stamp.
        prefix = self._derived_prefix()
        path = sig = None
        if prefix is not None and re.match(r"^[A-Za-z0-9_]+$", column):
            path = f"{prefix}.dates.{column}.npy"
            sig = path[:-len(".npy")] + ".sig"
            if _read_sig(sig) == self._stamp:
                try:
                    cached = np.load(path, mmap_mode="r")
                    if len(cached) != self.num_rows:
                        cached = None
                except (OSError, ValueError):
                    cached = None
        if cached is None:
            cached = parse_dates_ms(self.table.column(column))
            if path is not None:
                try:
                    np.save(path, cached)
                    _write_sig(sig, self._stamp)
                except OSError as e:
                    logger.debug("Could not cache dates for %s: %s", column, e)
        self._date_cache[column] = cached
        return cached

    def podcast_ids_at(self, rows) -> List[Optional[str]]:
        """The podcast id of each episode row in *rows*, without a take."""
        codes = np.asarray(self.codes)[np.asarray(rows, dtype=np.int64)]
        return self.podcast_ids_at_codes(codes)

    def podcast_ids_at_codes(self, codes) -> List[Optional[str]]:
        """Podcast ids for podcast-catalog positions; None for ``-1``."""
        pids = self._podcast_ids
        return [pids[c] if c >= 0 else None for c in np.asarray(codes).tolist()]


def parse_dates_ms(column) -> np.ndarray:
    """Any date-like Arrow column as float64 epoch milliseconds."""
    if isinstance(column, pa.ChunkedArray):
        column = column.combine_chunks() if column.num_chunks != 1 \
            else (column.chunk(0) if column.num_chunks else
                  pa.array([], type=column.type))
    t = column.type
    if pa.types.is_timestamp(t) or pa.types.is_date(t):
        target = pa.timestamp("ms", tz=t.tz) if pa.types.is_timestamp(t) \
            else pa.timestamp("ms")
        ms = pc.cast(pc.cast(column, target), pa.int64())
        return ms.to_numpy(zero_copy_only=False).astype("float64")
    if pa.types.is_integer(t) or pa.types.is_floating(t):
        vals = column.to_numpy(zero_copy_only=False).astype("float64")
        return _seconds_or_ms(vals)
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        # Digits only: an epoch held as text. Otherwise try ISO-8601.
        digits = pc.match_substring_regex(column, r"^\s*-?\d+(\.\d+)?\s*$")
        numeric = pc.if_else(digits, column, pa.scalar(None, column.type))
        nums = pc.cast(pc.utf8_trim_whitespace(numeric), pa.float64(),
                       safe=False).to_numpy(zero_copy_only=False)
        out = _seconds_or_ms(nums.astype("float64"))
        iso_mask = pc.and_(pc.invert(pc.fill_null(digits, False)),
                           pc.is_valid(column)).to_numpy(zero_copy_only=False)
        if iso_mask.any():
            iso = column.filter(pa.array(iso_mask))
            out[iso_mask] = _parse_iso_ms(iso)
        return out
    raise TypeError(f"Cannot interpret a {t} column as dates")


def _seconds_or_ms(vals: np.ndarray) -> np.ndarray:
    """Scale an epoch array to milliseconds, guessing its unit from magnitude."""
    finite = vals[np.isfinite(vals)]
    if finite.size and np.nanmedian(np.abs(finite)) < 1e11:
        # 1e11 seconds is the year 5138; 1e11 milliseconds is March 1973. A
        # median below it is seconds for any plausible podcast date.
        return vals * 1000.0
    return vals


def _parse_iso_ms(column: pa.Array) -> np.ndarray:
    """ISO-8601 strings to epoch ms; NaN where a value will not parse."""
    out = np.full(len(column), np.nan)
    try:
        ts = pc.cast(column, pa.timestamp("ms", tz="UTC"))
        return pc.cast(ts, pa.int64()).to_numpy(
            zero_copy_only=False).astype("float64")
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
        pass
    # Mixed or unusual formats: fall back to pandas, which tolerates more.
    import pandas as pd

    parsed = pd.to_datetime(pd.Series(column.to_pylist()), errors="coerce",
                            utc=True, format="mixed")
    good = parsed.notna().to_numpy()
    epoch = pd.Timestamp(0, tz="UTC")
    out[good] = ((parsed[good] - epoch) // pd.Timedelta(milliseconds=1)
                 ).to_numpy(dtype="float64")
    return out
