"""
Getting a table out of the corpus.

The object model answers questions about one episode well. Above that level it
is the wrong shape: walking it costs a Parquet footer parse per podcast, so
building twelve-turn conversation windows across a genre slice takes minutes
through ``Episode.sliding_window`` and about a second through a DataFrame. This
module is the second route -- the same files, read columnar.

Everything here is a free function taking a :class:`~sporc.parquet_backend.
ParquetBackend`; :class:`~sporc.dataset.SPORCDataset` exposes them as methods.

Three things worth knowing before you use it:

- **Frames are never cached.** Notebooks mutate what they get back
  (``turns["win"] = ...``), so handing two cells the same object would make the
  second cell's result depend on whether the first ran. Every call re-reads, and
  the catalog accessors copy. Re-reading a genre slice costs about a second.
- **``columns=`` is the argument that matters.** The full turns table is 710
  bytes a row; the three columns most analyses start from are 85. On the whole
  corpus that is the difference between 131 GB and 16 GB, which is why an
  unbounded request is refused rather than attempted.
- **``turns_frame`` sorts by ``(episode_id, start_time, turn_count)``**, which
  is the order ``Episode.turns`` uses. Sorting by ``turn_count`` instead --
  the obvious choice, since it is the join key -- disagrees on about 3.7% of
  episodes, because ``start_time`` is not monotone in it.
"""

import logging
from typing import (TYPE_CHECKING, Any, Iterable, Iterator, List, Optional,
                    Union)

from . import schema
from .exceptions import FrameTooLargeError

if TYPE_CHECKING:  # pragma: no cover
    import pandas as pd

    from .parquet_backend import ParquetBackend

logger = logging.getLogger(__name__)

#: Estimated in-memory size past which a frame request is only warned about.
FRAME_WARN_BYTES = 2 * 1024 ** 3

#: Estimated in-memory size past which a frame request is refused outright.
#: Refused rather than warned about because the failure being prevented is the
#: operating system killing a notebook kernel, which takes unsaved work with it
#: -- strictly worse than an exception you can read and act on.
FRAME_MAX_BYTES = 8 * 1024 ** 3

#: Columns the turns/metrics and acoustics trees join back on. Both, not just
#: ``turn_count``: that is unique only within an episode, so joining a whole
#: frame on it alone collapses almost every row.
_TURN_KEYS = ["episode_id", "turn_count"]

#: Columns :func:`add_speaker_columns` derives from.
_SPEAKER_SOURCES = ["speaker", "inferred_speaker_name", "inferred_speaker_role"]


def _require_pandas():
    """Import pandas, or explain why it is needed."""
    try:
        import pandas as pd
    except ImportError:  # pragma: no cover - exercised by hand, not in CI
        raise ImportError(
            "The frame API needs pandas. It is a dependency of sporc from "
            "version 1.2; an environment installed against 1.1.4 or earlier "
            "may not have it. Install it with: pip install pandas"
        )
    return pd


# ---------------------------------------------------------------------------
# Guards
# ---------------------------------------------------------------------------

def _check_size(table: str, columns: Optional[List[str]], rows: int,
                *, what: str, allow_large: bool) -> None:
    """
    Refuse a frame that would not fit in memory, before reading anything.

    The row count is exact (the shard map records it) and the width is estimated
    from the registry, so this costs no I/O and is wrong only about the width.
    """
    nbytes = schema.estimate_bytes(table, columns, rows)
    if nbytes < FRAME_WARN_BYTES or allow_large:
        return

    ncols = len(columns) if columns else len(schema.COLUMNS[
        schema.resolve_table(table)])
    size = schema.format_bytes(nbytes)
    summary = (f"{what} would materialize {rows:,} rows x {ncols} columns "
               f"~= {size} in memory (estimated)")

    if nbytes < FRAME_MAX_BYTES:
        logger.warning(
            "%s. Pass columns= to narrow it if the machine is tight.", summary)
        return

    widest = _widest_column(table, columns)
    raise FrameTooLargeError(
        f"{summary}."
        + (f" {widest} alone is {schema.COLUMNS[schema.resolve_table(table)][widest].nbytes}"
           " bytes/row." if widest else "")
        + "\nBound it with one of:"
        "\n  - podcast_ids=[...] or episode_ids=[...]   restrict to what you need"
        "\n  - SPORCDataset(subset=[...])               pins every frame to that slice"
        "\n  - columns=[...]                            most analyses need a handful"
        "\n  - iter_turns_frames(...)                   one DataFrame per part file"
        "\n  - allow_large=True                         if the machine can take it"
    )


def _widest_column(table: str, columns: Optional[List[str]]) -> Optional[str]:
    """The column contributing most to a request's size, for the error text."""
    known = schema.COLUMNS[schema.resolve_table(table)]
    names = list(known) if columns is None else [c for c in columns if c in known]
    if not names:
        return None
    return max(names, key=lambda c: known[c].nbytes)


def _with_keys(columns: Optional[List[str]], keys: Iterable[str]
               ) -> Optional[List[str]]:
    """
    Add *keys* to a projection that omits them.

    A join needs its keys, and silently dropping them afterwards would leave a
    frame nobody can join back to anything. Documented rather than hidden: the
    result may have columns you did not ask for.
    """
    if columns is None:
        return None
    out = list(columns)
    for key in keys:
        if key not in out:
            out.append(key)
    return out


# ---------------------------------------------------------------------------
# Catalogs
# ---------------------------------------------------------------------------

def list_catalogs() -> List[str]:
    """Every catalog readable with :func:`catalog_frame` / :func:`load_catalog`."""
    return schema.list_catalogs()


def list_tables() -> List[str]:
    """Every table the column registry describes."""
    return schema.list_tables()


def describe_columns(table: str) -> "pd.DataFrame":
    """
    What is in *table*: one row per column, with name, dtype and description.

    Answers from the static registry, so it needs no dataset, no network and no
    credentials. The acoustic feature names in particular
    (``f0_semitone_from_27_5hz_sma3nz_mean``) are long enough that people would
    rather look them up than type them from memory.
    """
    pd = _require_pandas()
    canonical = schema.resolve_table(table)
    cols = schema.COLUMNS[canonical]
    return pd.DataFrame(
        [{"name": name, "dtype": spec.dtype, "bytes_per_row": spec.nbytes,
          "description": spec.description}
         for name, spec in cols.items()]
    )


def catalog_frame(backend: "ParquetBackend", name: str,
                  columns: Optional[List[str]] = None) -> "pd.DataFrame":
    """
    Read a metadata catalog as a DataFrame.

    **Always corpus-wide.** Unlike :func:`episodes_frame` and its siblings, this
    ignores any ``subset=`` pinning: the catalogs describe all 228,099 podcasts
    and being able to reach past a slice is the reason to have them. A
    cross-genre guest network, for instance, needs the whole guest index while
    the loaded dataset is one genre.

    They are also the cheapest thing in the corpus -- the guest index is about a
    megabyte -- and arrive with any Hub-backed load.
    """
    _require_pandas()
    return backend.read_catalog(name, columns=columns).to_pandas()


def load_catalog(name: str, columns: Optional[List[str]] = None, *,
                 parquet_dir: Optional[str] = None,
                 cache_dir: Optional[str] = None,
                 use_auth_token: Optional[str] = None) -> "pd.DataFrame":
    """
    Read a catalog without constructing a dataset.

    Reading a one-megabyte index should not require loading a corpus, and
    should certainly not require knowing where HuggingFace keeps its cache::

        from sporc import load_catalog
        guests = load_catalog("guest_index")

    Fetches exactly the one file, through ``huggingface_hub``, so the cache
    layout stays that library's business.

    Args:
        name: Catalog name; see :func:`list_catalogs`. Aliases accepted.
        columns: Project to these columns.
        parquet_dir: Read from a local layout instead of the Hub.
        cache_dir: HuggingFace cache location.
        use_auth_token: HuggingFace token, for gated access.
    """
    import os

    import pyarrow.parquet as pq

    _require_pandas()
    canonical = schema.resolve_table(name)
    cols = schema.validate_columns(canonical, columns)
    rel = schema.catalog_file(canonical)

    if parquet_dir is not None:
        path = os.path.join(parquet_dir, rel)
        if not os.path.exists(path):
            from .exceptions import IndexNotBuiltError
            raise IndexNotBuiltError(
                f"{schema.catalog_label(canonical)} not found at {path}. "
                f"{schema.catalog_hint(canonical, parquet_dir)}"
            )
    else:
        from .dataset import SPORCDataset
        path = SPORCDataset._download_one(
            rel, token=use_auth_token, cache_dir=cache_dir)
        if path is None:
            from .exceptions import IndexNotBuiltError
            raise IndexNotBuiltError(
                f"{SPORCDataset.DATASET_ID} has no {rel}. "
                f"{schema.catalog_hint(canonical)}"
            )

    return pq.read_table(path, columns=cols).to_pandas()


# ---------------------------------------------------------------------------
# Derived columns
# ---------------------------------------------------------------------------

def add_speaker_columns(df: "pd.DataFrame", *, copy: bool = True
                        ) -> "pd.DataFrame":
    """
    Add the vectorised equivalents of the :class:`~sporc.turn.Turn` speaker
    properties.

    Adds ``n_speakers``, ``is_overlapping``, ``primary_speaker``, ``is_host``,
    ``is_guest``, ``has_inferred_speaker`` and ``has_inferred_role``, skipping
    any whose source column is absent.

    This exists because both of the columns it reads are easy to get wrong:

    - ``speaker`` is a **list** per turn, which the column name does not say,
      and about 45% of turns have more than one entry. The single-speaker test
      is the precondition for any within-speaker comparison, and writing it as
      ``speaker.str.len() == 1`` by hand quietly discards nearly half the data.
    - ``inferred_speaker_name`` and ``inferred_speaker_role`` hold sentinels
      rather than nulls, so ``notna()`` keeps every unattributed turn.

    Works on any turns-shaped frame, including one built with
    ``pd.read_parquet``.
    """
    pd = _require_pandas()
    from .constants import GUEST_ROLES, HOST_ROLES, PLACEHOLDER_SPEAKERS

    out = df.copy() if copy else df

    if "speaker" in out.columns:
        # .str works on list cells too: len() is the list length and [0] the
        # first element, NaN where the list is empty -- which matches
        # Turn.primary_speaker returning None for a turn attributed to nobody.
        lengths = out["speaker"].str.len()
        out["n_speakers"] = lengths.fillna(0).astype("int64")
        out["is_overlapping"] = out["n_speakers"] > 1
        out["primary_speaker"] = out["speaker"].str[0]

    if "inferred_speaker_role" in out.columns:
        role = out["inferred_speaker_role"]
        out["is_host"] = role.isin(HOST_ROLES)
        out["is_guest"] = role.isin(GUEST_ROLES)
        out["has_inferred_role"] = role.notna() & ~role.isin(
            PLACEHOLDER_SPEAKERS) & (role != "")

    if "inferred_speaker_name" in out.columns:
        name = out["inferred_speaker_name"]
        out["has_inferred_speaker"] = name.notna() & ~name.isin(
            PLACEHOLDER_SPEAKERS) & (name != "")

    return out


def parse_episode_dates(df: "pd.DataFrame", column: str = "episode_date",
                        *, copy: bool = True) -> "pd.DataFrame":
    """
    Turn a date column into real timestamps.

    ``episode_catalog.episode_date`` is a **string** holding a millisecond Unix
    epoch, and so is ``episodes.episode_date_localized`` -- they are the same
    value despite the names. Passing either to ``pd.to_datetime`` directly
    yields dates in 1970 and raises nothing, which is the kind of wrong that
    survives review. Derived datasets often store ISO-8601 strings instead;
    those, integer epochs in seconds or milliseconds, and timestamps are all
    understood, by the same parser the ``start_date``/``end_date`` filters use.

    Replaces *column* with a UTC-aware ``datetime64`` and adds a ``day`` column.
    UTC rather than local time on purpose: rendering in whatever timezone the
    machine happens to be set to puts about 13.6% of episodes on a different
    calendar day depending on where the code runs.
    """
    pd = _require_pandas()
    out = df.copy() if copy else df
    if column not in out.columns:
        return out
    import numpy as np
    import pyarrow as pa

    from .catalog_store import parse_dates_ms

    values = out[column]
    if pd.api.types.is_datetime64_any_dtype(values):
        parsed = pd.to_datetime(values, utc=True)
    else:
        ms = parse_dates_ms(pa.array(values.astype(object).where(
            values.notna(), None).tolist()))
        valid = ~np.isnan(ms)
        ints = pd.array(np.where(valid, ms, 0).astype("int64"), dtype="Int64")
        ints[~valid] = pd.NA
        parsed = pd.to_datetime(ints, unit="ms", utc=True)
    out[column] = pd.Series(parsed, index=out.index)
    out["day"] = out[column].dt.date
    return out


# ---------------------------------------------------------------------------
# Readers
# ---------------------------------------------------------------------------

def _empty_frame(table: str, columns: Optional[List[str]]) -> "pd.DataFrame":
    """A correctly-shaped empty frame, so downstream code need not special-case."""
    pd = _require_pandas()
    known = schema.COLUMNS[schema.resolve_table(table)]
    names = list(known) if columns is None else list(columns)
    return pd.DataFrame({n: pd.Series(dtype="object") for n in names})


def _sort_turns(df: "pd.DataFrame") -> "pd.DataFrame":
    """
    Order turns the way ``Episode.turns`` does.

    By ``start_time`` within an episode, with ``turn_count`` breaking ties. Not
    by ``turn_count`` alone: it is the join key and it is unique within an
    episode, but ``start_time`` is non-monotone in it for about 3.7% of
    episodes, so the two orders genuinely differ. Matching the object model is
    what lets ``window_frame`` and ``Episode.sliding_window`` agree.
    """
    keys = [k for k in ("episode_id", "start_time", "turn_count")
            if k in df.columns]
    if not keys:
        return df
    return df.sort_values(keys, kind="stable").reset_index(drop=True)


def _join_turn_side(turns: "pd.DataFrame", side: "pd.DataFrame", what: str
                    ) -> "pd.DataFrame":
    """
    Left-join metrics or acoustics onto turns on ``(episode_id, turn_count)``.

    Left rather than inner. The request that prompted this API asked for inner,
    but coverage of both trees is partial, and an inner join silently deletes
    text turns wherever a metric is missing -- the same shape of quiet loss as
    testing a sentinel column for null. A left join keeps the turn and puts NaN
    in the metric, which is visible.
    """
    if side.empty:
        return turns
    # Dedupe on both keys. The per-episode path in the backend gets away with
    # turn_count alone because its frame is already one episode; across a frame
    # that key collapses nearly everything. 81,807 turns in the corpus are
    # stored more than once, duplicated verbatim in 1.0 and carried forward, so
    # without this a merge multiplies rows on both sides.
    side = side.drop_duplicates(subset=_TURN_KEYS)
    side = side.drop(columns=["podcast_id"], errors="ignore")

    before = len(turns)
    out = turns.merge(side, on=_TURN_KEYS, how="left", suffixes=("", f"_{what}"))
    if len(out) != before:  # pragma: no cover - guarded by the dedupe above
        logger.warning(
            "Joining %s changed the row count from %d to %d; the keys are not "
            "unique.", what, before, len(out))

    probe = next((c for c in side.columns if c not in _TURN_KEYS), None)
    if probe is not None and before:
        unmatched = out[probe].isna().sum() / before
        if unmatched > 0.01:
            logger.info(
                "%.1f%% of turns have no %s row; those columns are NaN there. "
                "Coverage of this tree is partial.", 100 * unmatched, what)
    return out


def _validate(backend: "ParquetBackend", table: str,
              columns: Optional[List[str]]) -> Optional[List[str]]:
    """Check *columns* against the registry plus what the dataset really has."""
    return schema.validate_columns(table, columns,
                                   extra=backend.available_columns(table))


def _resolve_episode_scope(backend: "ParquetBackend",
                           podcast_ids: Optional[Iterable[str]],
                           episode_ids: Optional[Iterable[str]],
                           episode_filter: Optional[dict]):
    """
    Turn the ways of naming episodes into ``(podcast_ids, episode_ids)``.

    ``episode_filter`` is a dict of :meth:`search_episodes` criteria, resolved
    against the catalog. When episodes are named and podcasts are not, the
    podcasts are derived from them, so the read touches only their row groups
    instead of every part in the view.
    """
    eids = None if episode_ids is None else list(dict.fromkeys(episode_ids))
    if episode_filter:
        matched = backend.episode_view(columns=["episode_id"], **episode_filter)
        found = matched.column("episode_id").to_pylist()
        if eids is None:
            eids = found
        else:
            keep = set(found)
            eids = [e for e in eids if e in keep]
    if eids is not None and podcast_ids is None:
        podcast_ids = backend.podcast_ids_for_episodes(eids)
    return podcast_ids, eids


def _scan_frame(backend: "ParquetBackend", tree: str, table: str, *,
                columns: Optional[List[str]], ids: List[str],
                episode_ids: Optional[List[str]],
                where: Optional[dict], parts: Optional[List[str]] = None):
    """
    Read *tree* for *ids* as Arrow, with episode and ``where`` filters applied.

    Filters that can be are pushed into the scan; the rest (list columns,
    substring matches) are applied to the Arrow table afterwards, before any
    pandas conversion. Columns read only to filter on are dropped again.
    """
    import pyarrow as pa
    import pyarrow.dataset as pads

    from . import filters

    available = backend.available_columns(table) or schema.table_columns(table)
    if where:
        filters.check_columns(where, available, f"the {table} table")

    read_cols = columns
    if read_cols is not None:
        read_cols = _with_keys(read_cols, filters.columns_needed(where))
        if episode_ids is not None:
            read_cols = _with_keys(read_cols, ["episode_id"])

    tree_schema = backend.tree_schema(tree)
    expr, rest = (filters.to_expression(where, tree_schema)
                  if tree_schema is not None else (None, dict(where or {})))
    if episode_ids is not None:
        e = pads.field("episode_id").isin(pa.array(episode_ids, pa.string()))
        expr = e if expr is None else (expr & e)

    filter_cols = list(filters.columns_needed(where))
    if episode_ids is not None:
        filter_cols.append("episode_id")
    result = backend.scan_tree(tree, podcast_ids=ids, columns=read_cols,
                               parts=parts, filter=expr,
                               filter_columns=filter_cols)
    if rest and result.num_rows:
        result = filters.filter_table(result, rest, f"the {table} table")
    if columns is not None and result.num_columns:
        keep = [c for c in result.column_names
                if c in columns or c not in filters.columns_needed(where)]
        if episode_ids is not None and "episode_id" not in columns:
            keep = [c for c in keep if c != "episode_id"] or keep
        result = result.select(keep)
    return result


def turns_frame(backend: "ParquetBackend", columns: Optional[List[str]] = None,
                *, metrics: bool = False, acoustics: bool = False,
                speakers: bool = False,
                podcast_ids: Optional[Iterable[str]] = None,
                episode_ids: Optional[Iterable[str]] = None,
                where: Optional[dict] = None,
                episode_filter: Optional[dict] = None,
                sort: bool = True,
                allow_large: bool = False) -> "pd.DataFrame":
    """
    Every turn in the current view, as a DataFrame.

    Args:
        columns: Project to these columns. **Read this argument first**: the
            full table is about 710 bytes a row, of which ``turn_text`` is 265;
            ``["episode_id", "turn_count", "start_time"]`` is 85. Join keys are
            added back if you leave them out.
        metrics: Left-join ``turns/metrics`` (word counts, gaps, speaking rate).
        acoustics: Left-join the twelve eGeMAPSv2 acoustic summaries.
        speakers: Add the derived speaker columns; see
            :func:`add_speaker_columns`.
        podcast_ids: Restrict to these podcasts. Intersected with any
            ``subset=`` pinning.
        episode_ids: Restrict to these episodes. When ``podcast_ids`` is not
            given, the podcasts are worked out from the episodes, so only
            their row groups are read.
        where: Filter on turn columns, e.g. ``{"block_kind": "content"}`` or
            ``{"inferred_speaker_role": ["host", "co_host"]}``; see
            :mod:`sporc.filters`. Pushed into the scan where possible.
        episode_filter: Keep only turns of episodes matching these catalog
            criteria -- the same keywords :meth:`search_episodes` takes, e.g.
            ``{"where": {"topic_type": "nutrition"}, "start_date": "2020-03-01"}``.
        sort: Order by ``(episode_id, start_time, turn_count)``. Turning this
            off is faster and gives file order.
        allow_large: Skip the size guard.

    Raises:
        FrameTooLargeError: if the request would not fit in memory. The message
            names the ways to bound it.

    Note:
        The result is a fresh object every call -- nothing here is cached -- so
        it is safe to add columns to it.

    Note:
        One row per turn **in the file**, which is not quite what the object
        model gives you. Building ``Episode.turns`` silently skips two kinds of
        row: turns with empty text (0.16%) and turns with ``end_time <=
        start_time`` (0.22%). Together that is 0.33% of turns, but they are
        spread across 23% of episodes, so turn counts from the two routes
        differ more often than the overall rate suggests.

        This frame keeps them, because they are in the data. To get the object
        model's answer instead::

            turns = turns[(turns.turn_text.str.strip() != "")
                          & (turns.end_time > turns.start_time)]
    """
    _require_pandas()

    cols = _validate(backend, "turns", columns)
    podcast_ids, eids = _resolve_episode_scope(backend, podcast_ids,
                                               episode_ids, episode_filter)
    ids = backend.resolve_podcast_ids(podcast_ids)
    rows = backend.tree_row_count("turns_text", ids)
    _check_size("turns", cols, rows, what="turns_frame()",
                allow_large=allow_large)

    read_cols = _with_keys(cols, _TURN_KEYS) if (metrics or acoustics) else cols
    if speakers:
        # The derived columns are computed from these; asking for them without
        # reading their sources would silently produce a frame missing most of
        # what was asked for.
        read_cols = _with_keys(read_cols, _SPEAKER_SOURCES)
    if sort and read_cols is not None and "start_time" not in read_cols:
        read_cols = read_cols + ["start_time"]

    table = _scan_frame(backend, "turns_text", "turns", columns=read_cols,
                        ids=ids, episode_ids=eids, where=where)
    if table.num_rows == 0:
        return _empty_frame("turns", cols)
    df = table.to_pandas()

    if metrics:
        df = _join_turn_side(
            df, backend.scan_tree("turns_metrics", podcast_ids=ids).to_pandas(),
            "metrics")
    if acoustics:
        df = _join_turn_side(
            df, backend.scan_tree("acoustics", podcast_ids=ids).to_pandas(),
            "acoustics")

    if sort:
        df = _sort_turns(df)
    if speakers:
        df = add_speaker_columns(df, copy=False)
    return df.reset_index(drop=True)


def iter_turns_frames(backend: "ParquetBackend",
                      columns: Optional[List[str]] = None, *,
                      metrics: bool = False, acoustics: bool = False,
                      speakers: bool = False,
                      podcast_ids: Optional[Iterable[str]] = None,
                      episode_ids: Optional[Iterable[str]] = None,
                      where: Optional[dict] = None,
                      episode_filter: Optional[dict] = None,
                      by: str = "part",
                      sort: bool = True) -> Iterator["pd.DataFrame"]:
    """
    The same turns, one DataFrame per part file (or per podcast).

    For work that genuinely spans the whole corpus. Each part holds on the order
    of a thousand podcasts, so memory is bounded by part size however large the
    dataset is -- which is why this needs no size guard and
    :func:`turns_frame` does.

    The frames concatenate back to what :func:`turns_frame` returns, except that
    sorting is within a part rather than across all of them::

        totals = Counter()
        for chunk in ds.iter_turns_frames(columns=["inferred_speaker_role"]):
            totals.update(chunk.inferred_speaker_role.value_counts().to_dict())

    Args:
        by: ``"part"`` yields one frame per part file. ``"podcast"`` splits
            each part's frame by podcast and yields those, for analyses that
            work a show at a time; the reads are the same either way.

    The other arguments are as for :func:`turns_frame`. Yields nothing if no
    part covers the requested podcasts.
    """
    _require_pandas()
    if by not in ("part", "podcast"):
        raise ValueError(f"by must be 'part' or 'podcast', not {by!r}")
    cols = _validate(backend, "turns", columns)
    podcast_ids, eids = _resolve_episode_scope(backend, podcast_ids,
                                               episode_ids, episode_filter)
    ids = backend.resolve_podcast_ids(podcast_ids)
    parts = backend.tree_parts("turns_text", ids)

    read_cols = _with_keys(cols, _TURN_KEYS) if (metrics or acoustics) else cols
    if speakers:
        read_cols = _with_keys(read_cols, _SPEAKER_SOURCES)
    if sort and read_cols is not None and "start_time" not in read_cols:
        read_cols = read_cols + ["start_time"]
    if by == "podcast" and read_cols is not None:
        read_cols = _with_keys(read_cols, ["podcast_id"])

    logger.info("Iterating %d part file(s) of turns", len(parts))
    for part in parts:
        table = _scan_frame(backend, "turns_text", "turns", columns=read_cols,
                            ids=ids, episode_ids=eids, where=where,
                            parts=[part])
        if table.num_rows == 0:
            continue
        df = table.to_pandas()

        # Join per part: the podcasts in one turns part sit in the same
        # metrics and acoustics part, so this stays bounded too.
        if metrics:
            df = _join_turn_side(
                df, _side_for_part(backend, "turns_metrics", ids, df),
                "metrics")
        if acoustics:
            df = _join_turn_side(
                df, _side_for_part(backend, "acoustics", ids, df), "acoustics")

        if sort:
            df = _sort_turns(df)
        if speakers:
            df = add_speaker_columns(df, copy=False)
        if by == "part":
            yield df.reset_index(drop=True)
        else:
            for _, chunk in df.groupby("podcast_id", sort=False):
                yield chunk.reset_index(drop=True)


def _side_for_part(backend: "ParquetBackend", tree: str, ids: List[str],
                   chunk: "pd.DataFrame") -> "pd.DataFrame":
    """
    The metrics/acoustics rows matching one chunk of turns.

    Narrowed to the podcasts actually present in the chunk, so iterating stays
    bounded instead of pulling the whole side tree for every part.
    """
    pd = _require_pandas()
    if "podcast_id" in chunk.columns:
        seen = set(chunk["podcast_id"])
        present = [p for p in ids if p in seen]
    else:
        present = ids
    if not present:
        return pd.DataFrame(columns=_TURN_KEYS)
    return backend.scan_tree(tree, podcast_ids=present).to_pandas()


def turns_dataset(backend: "ParquetBackend", *,
                  podcast_ids: Optional[Iterable[str]] = None):
    """
    A ``pyarrow.dataset.Dataset`` over the turn part files, for out-of-core work.

    Nothing is read until you scan it, so this is the way to run an aggregate
    over more turns than fit in memory::

        import pyarrow.compute as pc
        dset = ds.turns_dataset()
        table = dset.to_table(columns=["inferred_speaker_role"],
                              filter=pc.field("podcast_id") == pid)

    The dataset spans whole part files, so it sees every podcast in them, not
    only the ones requested -- filter on ``podcast_id`` yourself if that
    matters. :func:`turns_frame` and :func:`iter_turns_frames` do that for you.
    """
    import pyarrow.dataset as pads

    paths = backend.part_paths("turns_text", podcast_ids)
    if not paths:
        raise FileNotFoundError(
            "No turn part files are available for the requested podcasts.")
    return pads.dataset(paths, format="parquet")


def transcripts_frame(backend: "ParquetBackend",
                      columns: Optional[List[str]] = None, *,
                      podcast_ids: Optional[Iterable[str]] = None,
                      episode_ids: Optional[Iterable[str]] = None,
                      episode_filter: Optional[dict] = None,
                      where: Optional[dict] = None,
                      allow_large: bool = False) -> "pd.DataFrame":
    """
    Episode transcripts as a DataFrame, read straight from the episodes tree.

    One row per episode with ``episode_id``, ``podcast_id`` and ``transcript``
    by default. Ask for other episodes-tree columns with ``columns=``.

    The usual way to use it is with ``episode_filter``, which selects episodes
    by catalog criteria first and then reads only their podcasts' row groups::

        df = ds.transcripts_frame(episode_filter={
            "where": {"derived_category": "fringe_alternative"},
            "start_date": "2020-01-01"})

    Transcripts are the widest column in the corpus (about 30 KB an episode),
    so the size guard applies as for turns.
    """
    _require_pandas()
    if columns is None:
        columns = ["episode_id", "podcast_id", "transcript"]
    cols = _validate(backend, "episodes_full", columns)
    podcast_ids, eids = _resolve_episode_scope(backend, podcast_ids,
                                               episode_ids, episode_filter)
    ids = backend.resolve_podcast_ids(podcast_ids)
    rows = (len(eids) if eids is not None
            else backend.tree_row_count("episodes", ids))
    _check_size("episodes_full", cols, rows, what="transcripts_frame()",
                allow_large=allow_large)
    table = _scan_frame(backend, "episodes", "episodes_full", columns=cols,
                        ids=ids, episode_ids=eids, where=where)
    if table.num_rows == 0:
        return _empty_frame("episodes_full", cols)
    return table.to_pandas().reset_index(drop=True)


def words_frame(backend: "ParquetBackend",
                columns: Optional[List[str]] = None, *,
                podcast_ids: Optional[Iterable[str]] = None,
                episode_ids: Optional[Iterable[str]] = None,
                episode_filter: Optional[dict] = None,
                where: Optional[dict] = None,
                sort: bool = True,
                allow_large: bool = False) -> "pd.DataFrame":
    """
    Word-level timings as a DataFrame, for datasets with a ``turns/words`` tree.

    One row per word: ``episode_id``, ``turn_count``, ``word_index``, ``word``,
    ``start``, ``end``, ``score``, ``speaker``. A words tree is roughly fifteen
    times the turns tree in rows, so bound the request -- ``episode_ids`` or
    ``episode_filter`` -- or iterate.

    Raises:
        IndexNotBuiltError: when the dataset has no words tree, as in SPoRC.
    """
    _require_pandas()
    from .exceptions import IndexNotBuiltError

    if not backend.has_layer("words"):
        raise IndexNotBuiltError(
            "This dataset has no turns/words tree. SPoRC does not ship word "
            "timings; see docs/custom-datasets.md for the format, or "
            "sporc.phonetics.align_turn() to compute them from audio.")
    cols = _validate(backend, "words", columns)
    podcast_ids, eids = _resolve_episode_scope(backend, podcast_ids,
                                               episode_ids, episode_filter)
    ids = backend.resolve_podcast_ids(podcast_ids)
    rows = backend.tree_row_count("words", ids)
    _check_size("words", cols, rows, what="words_frame()",
                allow_large=allow_large)
    table = _scan_frame(backend, "words", "words", columns=cols, ids=ids,
                        episode_ids=eids, where=where)
    if table.num_rows == 0:
        return _empty_frame("words", cols)
    df = table.to_pandas()
    if sort:
        keys = [k for k in ("episode_id", "start", "word_index")
                if k in df.columns]
        if keys:
            df = df.sort_values(keys, kind="stable")
    return df.reset_index(drop=True)


def episodes_frame(backend: "ParquetBackend",
                   columns: Optional[List[str]] = None, *,
                   parse_dates: bool = True,
                   metrics: bool = False,
                   podcast_ids: Optional[Iterable[str]] = None,
                   **criteria: Any) -> "pd.DataFrame":
    """
    The episode catalog for the current view, as a DataFrame.

    Reads ``metadata/episode_catalog.parquet``, not the episodes tree: the
    catalog has everything below except the transcripts, and the transcripts are
    why that tree is 16 GB. For transcripts see :func:`transcripts_frame`.

    Args:
        columns: Project to these columns.
        parse_dates: Convert ``episode_date`` from its string millisecond epoch
            to a UTC timestamp and add a ``day`` column. On by default because
            the raw column is a trap -- see :func:`parse_episode_dates`.
        metrics: Left-join ``metadata/episode_metrics.parquet``.
        podcast_ids: Restrict to these podcasts.
        **criteria: Anything :meth:`search_episodes` accepts: ``where``,
            ``podcast_where``, ``start_date``/``end_date``, ``category``,
            ``host_name`` and the rest. Filtering happens on the memory-mapped
            catalog before anything becomes a DataFrame, so a filter that keeps
            a thousand rows costs a thousand rows of pandas.

    Note:
        Honours ``subset=`` pinning. Use ``catalog("episodes")`` for the
        corpus-wide catalog regardless of the loaded slice.
    """
    _require_pandas()
    cols = _validate(backend, "episodes", columns)
    if podcast_ids is not None:
        criteria["podcast_ids"] = list(backend.resolve_podcast_ids(podcast_ids))
    if parse_dates and cols is not None and "episode_date" not in cols:
        parse_dates = False
    df = backend.episode_view(columns=cols, **criteria).to_pandas()

    if parse_dates:
        df = parse_episode_dates(df, copy=False)

    if metrics:
        m = catalog_frame(backend, "episode_metrics")
        m = m.drop(columns=["podcast_id"], errors="ignore")
        df = df.merge(m, on="episode_id", how="left", suffixes=("", "_metrics"))

    return df.reset_index(drop=True)


def podcasts_frame(backend: "ParquetBackend",
                   columns: Optional[List[str]] = None, *,
                   podcast_ids: Optional[Iterable[str]] = None,
                   **criteria) -> "pd.DataFrame":
    """
    The podcast catalog for the current view, as a DataFrame.

    Takes the criteria :meth:`search_podcasts` does -- ``where`` over any
    podcast-catalog column, ``category``, ``host_name`` and so on.

    Note:
        Honours ``subset=`` pinning. ``pod_description`` is the wide column
        here; leave it out unless you need it.
    """
    _require_pandas()
    cols = _validate(backend, "podcasts", columns)
    if podcast_ids is not None:
        criteria["podcast_ids"] = list(podcast_ids)
    return backend.podcast_view(columns=cols, **criteria).to_pandas(
        ).reset_index(drop=True)


def episode_metrics_frame(backend: "ParquetBackend",
                          columns: Optional[List[str]] = None, *,
                          podcast_ids: Optional[Iterable[str]] = None
                          ) -> "pd.DataFrame":
    """
    Per-episode conversation metrics for the current view, as a DataFrame.

    One row per episode: word and turn counts, speaking rates, host/guest
    balance, gaps and overlap. Note that the host and guest figures count only
    turns whose role actually resolved, which is a minority -- so
    ``host_word_count + guest_word_count`` is well under ``total_word_count``.
    """
    _require_pandas()
    cols = schema.validate_columns("episode_metrics", columns)
    df = catalog_frame(backend, "episode_metrics", columns=cols)

    ids = backend.resolve_podcast_ids(podcast_ids)
    if "podcast_id" in df.columns and not backend.covers_whole_catalog(ids):
        df = df[df["podcast_id"].isin(set(ids))]
    return df.reset_index(drop=True)


def episode_quality_frame(backend: "ParquetBackend",
                          columns: Optional[List[str]] = None, *,
                          podcast_ids: Optional[Iterable[str]] = None
                          ) -> "pd.DataFrame":
    """
    Per-episode data-quality flags for the current view, as a DataFrame.

    One row per episode the turn rebuild processed: the transcript-to-
    diarization drift class and offsets, and the share of token times that
    had to be repaired. ``describe_columns("episode_quality")`` documents
    each column.
    """
    _require_pandas()
    cols = schema.validate_columns("episode_quality", columns)
    df = catalog_frame(backend, "episode_quality", columns=cols)

    ids = backend.resolve_podcast_ids(podcast_ids)
    if "podcast_id" in df.columns and not backend.covers_whole_catalog(ids):
        df = df[df["podcast_id"].isin(set(ids))]
    return df.reset_index(drop=True)


# ---------------------------------------------------------------------------
# Windowing
# ---------------------------------------------------------------------------

def _window_bounds(n, size: int, overlap: int, partial: bool):
    """
    Where every window starts and ends, for episodes of lengths *n*.

    The arithmetic that ``Episode.sliding_window`` does one episode at a time,
    done for all of them at once. Returns arrays over the flattened set of
    windows: which episode each belongs to, its index within that episode, and
    its start and end offsets into that episode's turns.

    Window count matches ``sliding_window`` exactly (episode.py:609-612): an
    episode with at most *size* turns yields one short window, and a longer one
    drops the trailing remainder rather than emitting a short window at the end.
    That asymmetry is odd, but reproducing it is what makes the two routes
    comparable; ``partial=True`` keeps the tail instead.
    """
    import numpy as np

    step = size - overlap
    if partial:
        # Every window that starts inside the episode, so the last one runs
        # short rather than being dropped.
        nwin = np.maximum(1, -(-np.maximum(n - size, 0) // step) + 1)
        nwin = np.where(n <= size, 1, nwin)
    else:
        nwin = np.where(n <= size, 1, (n - size) // step + 1)
    nwin = nwin.astype(np.int64)

    episode_of = np.repeat(np.arange(len(n)), nwin)
    # Index of each window within its own episode: a "group arange", i.e.
    # 0,1,2,0,1,0,1,2,3 for groups of 3,2,4.
    win_index = np.arange(nwin.sum()) - np.repeat(np.cumsum(nwin) - nwin, nwin)

    start = win_index * step
    end = np.minimum(start + size, n[episode_of])
    return episode_of, win_index, start, end


def window_frame_from_turns(turns: "pd.DataFrame", size: int = 12,
                            overlap: int = 0, *, group: str = "episode_id",
                            text: bool = True, separator: str = " ",
                            partial: bool = False,
                            columns: Optional[List[str]] = None,
                            sort: bool = True) -> "pd.DataFrame":
    """
    Build conversation windows from a turns frame.

    Split out from :func:`window_frame` so it works on any turns-shaped frame,
    including one you built yourself with ``pd.read_parquet``.

    With ``overlap=0`` this is what ``groupby(...).cumcount() // size`` does.
    With overlap it is not: a turn then belongs to up to ``ceil(size/step)``
    windows, so the operation is an expansion rather than a grouping, and the
    cumcount idiom silently produces non-overlapping windows instead. That is
    the case worth having in a library.

    Args:
        turns: One row per turn, with at least *group* and ``turn_count``.
        size: Turns per window.
        overlap: Turns shared with the previous window; must be < size.
        group: Column defining a conversation, normally ``episode_id``.
        text: Join ``turn_text`` per window into a ``text`` column.
        separator: What to join the text with.
        partial: Keep the trailing short window that ``sliding_window`` drops.
        columns: Extra numeric turn columns to average per window.
        sort: Sort the input first. Leave on unless it is already ordered by
            ``(episode_id, start_time, turn_count)``.

    Returns:
        One row per window: the group key, ``win``, ``n_turns``,
        ``start_index``, ``end_index``, timings, speaker counts, and the text.
    """
    pd = _require_pandas()
    import numpy as np

    if size <= 0:
        raise ValueError(f"size must be positive, got {size}")
    if overlap < 0:
        raise ValueError(f"overlap must not be negative, got {overlap}")
    if overlap >= size:
        raise ValueError(
            f"overlap ({overlap}) must be less than size ({size}); they would "
            "otherwise produce windows that never advance.")
    if group not in turns.columns:
        raise ValueError(f"turns frame has no {group!r} column")

    if turns.empty:
        return pd.DataFrame(columns=[group, "win", "n_turns", "start_index",
                                     "end_index", "start_time", "end_time",
                                     "duration"] + (["text"] if text else []))

    if sort:
        # Group first, then time within it. _sort_turns' keys are the common
        # case; a caller windowing by something other than episode_id (by
        # speaker, say) needs its own column leading, or the contiguity the
        # offset arithmetic depends on does not hold.
        keys = [group] + [k for k in ("start_time", "turn_count")
                          if k in turns.columns]
        df = turns.sort_values(keys, kind="stable").reset_index(drop=True)
    else:
        df = turns.reset_index(drop=True)

    # factorize keeps first-appearance order, and the frame is grouped by
    # episode after the sort, so each episode's rows are contiguous -- which the
    # offset arithmetic below depends on.
    codes, keys = pd.factorize(df[group], sort=False)
    n = np.bincount(codes, minlength=len(keys)).astype(np.int64)
    if not (np.diff(codes) >= 0).all():
        raise ValueError(
            f"rows for the same {group} are not contiguous; pass sort=True")
    episode_start = np.concatenate([[0], np.cumsum(n)[:-1]])

    episode_of, win_index, w_start, w_end = _window_bounds(
        n, size, overlap, partial)
    w_len = (w_end - w_start).astype(np.int64)

    # Expand to one row per (window, turn) pair, then aggregate. The positional
    # index into df is the episode's offset plus the window's offset plus the
    # turn's offset within the window.
    win_of_pair = np.repeat(np.arange(len(w_len)), w_len)
    within = np.arange(w_len.sum()) - np.repeat(np.cumsum(w_len) - w_len, w_len)
    positions = (episode_start[episode_of][win_of_pair]
                 + w_start[win_of_pair] + within)

    pairs = df.iloc[positions]
    grouped = pairs.groupby(win_of_pair, sort=True)

    out = pd.DataFrame({
        group: keys[episode_of],
        "win": win_index,
        "n_turns": w_len,
        "start_index": w_start,
        "end_index": w_end,
    })

    if "podcast_id" in df.columns:
        out.insert(1, "podcast_id", grouped["podcast_id"].first().to_numpy())
    if "start_time" in df.columns:
        out["start_time"] = grouped["start_time"].min().to_numpy()
    if "end_time" in df.columns:
        out["end_time"] = grouped["end_time"].max().to_numpy()
    if {"start_time", "end_time"} <= set(df.columns):
        # Wall-clock span of the window, matching TurnWindow.duration: the last
        # turn's end minus the first turn's start, so it includes the gaps
        # rather than summing turn durations.
        out["duration"] = out["end_time"] - out["start_time"]

    if "speaker" in df.columns:
        out["n_unique_speakers"] = grouped["speaker"].apply(
            lambda s: len({lbl for cell in s if cell is not None
                           for lbl in cell})).to_numpy()
    if "inferred_speaker_role" in df.columns:
        role = pairs["inferred_speaker_role"]
        out["n_host_turns"] = role.eq("host").groupby(win_of_pair).sum().to_numpy()
        out["n_guest_turns"] = role.eq("guest").groupby(win_of_pair).sum().to_numpy()

    for col in (columns or []):
        if col in df.columns and col not in out.columns:
            out[col] = grouped[col].mean().to_numpy()

    if text and "turn_text" in df.columns:
        # Empty turn texts are joined in rather than skipped, so the result is
        # the plain concatenation of the window's rows. 0.16% of turns have
        # empty text; dropping them here would make the text disagree with
        # n_turns and with what `" ".join` over the same rows produces.
        out["text"] = grouped["turn_text"].agg(
            lambda s: separator.join(s.fillna(""))).to_numpy()

    return out


def window_frame(backend: "ParquetBackend", size: int = 12, overlap: int = 0,
                 *, columns: Optional[List[str]] = None,
                 podcast_ids: Optional[Iterable[str]] = None,
                 episode_ids: Optional[Iterable[str]] = None,
                 text: bool = True, separator: str = " ",
                 partial: bool = False,
                 allow_large: bool = False) -> "pd.DataFrame":
    """
    Conversation windows over the current view, as a DataFrame.

    The columnar equivalent of :meth:`~sporc.episode.Episode.sliding_window`,
    producing the same windows -- so the two routes are comparable -- but built
    from one columnar read rather than a partition read per podcast.

    See :func:`window_frame_from_turns` for the arguments and for why overlap is
    the case worth having in the library.
    """
    _require_pandas()

    # Validate before estimating: the size estimate divides by the step, so bad
    # arguments would surface as a ZeroDivisionError rather than as the
    # explanation window_frame_from_turns already writes.
    if size <= 0:
        raise ValueError(f"size must be positive, got {size}")
    if overlap < 0:
        raise ValueError(f"overlap must not be negative, got {overlap}")
    if overlap >= size:
        raise ValueError(
            f"overlap ({overlap}) must be less than size ({size}); they would "
            "otherwise produce windows that never advance.")

    need = {"episode_id", "turn_count", "start_time", "end_time", "podcast_id"}
    if text:
        need.add("turn_text")
    need.update(["speaker", "inferred_speaker_role"])
    if columns:
        need.update(columns)
    read = [c for c in schema.table_columns("turns") if c in need]

    # The expansion multiplies rows by roughly size/step, so the guard has to
    # run on the windows rather than on the turns.
    step = size - overlap
    rows = backend.tree_row_count("turns_text", podcast_ids)
    _check_size("turns", read, int(rows * (size / step)),
                what=f"window_frame(size={size}, overlap={overlap})",
                allow_large=allow_large)

    turns = turns_frame(backend, read, podcast_ids=podcast_ids,
                        episode_ids=episode_ids, sort=True, allow_large=True)
    return window_frame_from_turns(
        turns, size=size, overlap=overlap, text=text, separator=separator,
        partial=partial, columns=columns, sort=False)


# ---------------------------------------------------------------------------
# People
# ---------------------------------------------------------------------------

def speakers_frame(backend: "ParquetBackend",
                   columns: Optional[List[str]] = None, *,
                   podcast_ids: Optional[Iterable[str]] = None,
                   episode_ids: Optional[Iterable[str]] = None,
                   person_ids: Optional[Iterable[str]] = None,
                   where: Optional[dict] = None) -> "pd.DataFrame":
    """
    The speaker table: one row per diarized voice per episode.

    Only for datasets that ship ``metadata/speakers.parquet``, which SPoRC lacks.
    Honours ``subset=`` pinning.
    """
    _require_pandas()
    return backend.speakers_view(
        columns=columns, podcast_ids=podcast_ids, episode_ids=episode_ids,
        person_ids=person_ids, where=where).to_pandas()


def appearances_frame(backend: "ParquetBackend",
                      columns: Optional[List[str]] = None, *,
                      podcast_ids: Optional[Iterable[str]] = None,
                      episode_ids: Optional[Iterable[str]] = None,
                      person_ids: Optional[Iterable[str]] = None,
                      where: Optional[dict] = None) -> "pd.DataFrame":
    """
    One row per person per episode, with their role there.

    From ``metadata/appearances.parquet``, or derived from the speaker table
    when the dataset has no appearances file. Honours ``subset=`` pinning.
    """
    _require_pandas()
    return backend.appearances_view(
        columns=columns, podcast_ids=podcast_ids, episode_ids=episode_ids,
        person_ids=person_ids, where=where).to_pandas()


def persons_frame(backend: "ParquetBackend",
                  columns: Optional[List[str]] = None, *,
                  person_ids: Optional[Iterable[str]] = None,
                  where: Optional[dict] = None) -> "pd.DataFrame":
    """The person table, one row per ``person_id``."""
    _require_pandas()
    return backend.persons_view(columns=columns, person_ids=person_ids,
                                where=where).to_pandas()


def person_turns(backend: "ParquetBackend",
                 person_ids: Union[str, Iterable[str]],
                 columns: Optional[List[str]] = None, *,
                 where: Optional[dict] = None,
                 sort: bool = True,
                 allow_large: bool = False) -> "pd.DataFrame":
    """
    Every turn spoken by the given people, across episodes and podcasts.

    Reads only the row groups of the podcasts they appear on. When the turns
    carry a ``person_id`` column it is used directly; that column is typically
    set only where the attribution was trusted, so this is the conservative
    answer. Otherwise a turn is theirs when its first speaker label is a label
    the speaker table attributes to them in that episode.

    Adds a ``person_id`` column either way.

    Args:
        person_ids: One id or several.
        columns: Turn columns to return; ``person_id`` and the keys are added.
        where: Further filters on turn columns, e.g.
            ``{"block_kind": "content"}`` to leave out adverts.
    """
    pd = _require_pandas()
    if isinstance(person_ids, str):
        person_ids = [person_ids]
    person_ids = list(dict.fromkeys(person_ids))
    targets = backend.person_turn_targets(person_ids).to_pandas()
    cols = _validate(backend, "turns", columns)
    if targets.empty:
        return _empty_frame("turns", (cols or schema.table_columns("turns"))
                            + ["person_id"])

    pids = list(dict.fromkeys(targets["podcast_id"]))
    eids = list(dict.fromkeys(targets["episode_id"]))
    turn_schema = backend.tree_schema("turns_text")
    has_column = turn_schema is not None and "person_id" in turn_schema.names

    if has_column:
        w = dict(where or {})
        w["person_id"] = person_ids
        read = _with_keys(cols, ["person_id"]) if cols else cols
        return turns_frame(backend, read, podcast_ids=pids, episode_ids=eids,
                           where=w, sort=sort, allow_large=allow_large)

    read = _with_keys(cols, ["episode_id", "speaker"]) if cols else cols
    df = turns_frame(backend, read, podcast_ids=pids, episode_ids=eids,
                     where=where, sort=sort, allow_large=allow_large)
    if df.empty:
        df["person_id"] = pd.Series(dtype="object")
        return df
    df["_label"] = df["speaker"].str[0]
    labels = targets[["episode_id", "label", "person_id"]].drop_duplicates(
        subset=["episode_id", "label"])
    out = df.merge(labels, left_on=["episode_id", "_label"],
                   right_on=["episode_id", "label"], how="inner")
    out = out.drop(columns=["_label", "label"])
    if cols is not None and "speaker" not in cols:
        out = out.drop(columns=["speaker"])
    return out.reset_index(drop=True)


def _scope_filter(backend: "ParquetBackend", df: "pd.DataFrame",
                  include_show_scoped: bool, require_corroborated: bool
                  ) -> "pd.DataFrame":
    from .persons import CORROBORATED_SCOPES

    if require_corroborated:
        keep = backend.person_ids_with_scope(CORROBORATED_SCOPES)
        return df[df["person_id"].isin(keep)]
    if not include_show_scoped:
        drop = backend.show_scoped_person_ids()
        if drop:
            return df[~df["person_id"].isin(drop)]
    return df


def person_network(backend: "ParquetBackend", kind: str = "host_guest", *,
                   roles: Optional[Iterable[str]] = None,
                   podcast_ids: Optional[Iterable[str]] = None,
                   min_episodes: int = 1,
                   include_show_scoped: bool = False,
                   require_corroborated: bool = False) -> "pd.DataFrame":
    """
    Networks of people and podcasts, as an edge list.

    Built from the appearances table, so one edge counts episodes in which
    both ends actually spoke.

    Kinds:
        ``"host_guest"``: host (or co-host) to guest, per episode. Columns
            ``host``, ``guest``, ``n_episodes``, ``n_podcasts``.
        ``"cooccurrence"``: people who spoke in the same episode, unordered.
            ``person_a``, ``person_b``, ``n_episodes``.
        ``"person_podcast"``: the bipartite graph of people and the podcasts
            they spoke on. ``person_id``, ``podcast_id``, ``n_episodes``,
            ``roles``.
        ``"shared_person"``: podcasts linked by people who spoke on both.
            ``podcast_a``, ``podcast_b``, ``n_persons``. This is the guest
            circulation network; pass ``roles=["guest"]`` to count guests only.

    Args:
        roles: Keep only appearances in these roles (``host_guest`` uses its
            own role split and ignores this).
        podcast_ids: Restrict to appearances on these podcasts.
        min_episodes: Drop edges seen in fewer episodes (``n_persons`` for
            ``shared_person``).
        include_show_scoped: People with ``scope == "show"`` are only known to
            be one person within one podcast, so the kinds that link podcasts
            (``person_podcast``, ``shared_person``) leave them out unless this
            is set. People scoped ``"name"`` -- one full name treated as one
            person -- stay in.
        require_corroborated: Keep only people whose cross-show identity was
            corroborated (scope ``cross_show`` or ``cross_show_text``).
    """
    pd = _require_pandas()
    import numpy as np

    from .constants import GUEST_ROLES, HOST_ROLES

    cols = ["episode_id", "podcast_id", "person_id", "role"]
    apps = backend.appearances_view(columns=cols,
                                    podcast_ids=podcast_ids).to_pandas()
    apps = apps[apps["person_id"].notna()]
    links_podcasts = kind in ("person_podcast", "shared_person")
    if links_podcasts or require_corroborated:
        apps = _scope_filter(backend, apps, include_show_scoped or
                             not links_podcasts, require_corroborated)
    if roles is not None and kind != "host_guest":
        apps = apps[apps["role"].isin(list(roles))]

    if kind == "host_guest":
        hosts = apps[apps["role"].isin(HOST_ROLES)][
            ["episode_id", "podcast_id", "person_id"]]
        guests = apps[apps["role"].isin(GUEST_ROLES)][
            ["episode_id", "person_id"]]
        pairs = hosts.merge(guests, on="episode_id", suffixes=("_h", "_g"))
        pairs = pairs[pairs["person_id_h"] != pairs["person_id_g"]]
        out = pairs.groupby(["person_id_h", "person_id_g"]).agg(
            n_episodes=("episode_id", "nunique"),
            n_podcasts=("podcast_id", "nunique")).reset_index()
        out = out.rename(columns={"person_id_h": "host", "person_id_g": "guest"})
        out = out[out["n_episodes"] >= min_episodes]
    elif kind == "cooccurrence":
        # Integer codes before the self-join: at millions of appearances the
        # pairs table is the large object, and strings would make it several
        # times larger.
        ep_codes, _ = pd.factorize(apps["episode_id"])
        p_codes, people = pd.factorize(apps["person_id"])
        slim = pd.DataFrame({"e": ep_codes.astype(np.int32),
                             "p": p_codes.astype(np.int32)}).drop_duplicates()
        pairs = slim.merge(slim, on="e")
        pairs = pairs[pairs["p_x"] < pairs["p_y"]]
        out = pairs.groupby(["p_x", "p_y"]).size().reset_index(
            name="n_episodes")
        out = out[out["n_episodes"] >= min_episodes]
        out = pd.DataFrame({"person_a": people[out["p_x"].to_numpy()],
                            "person_b": people[out["p_y"].to_numpy()],
                            "n_episodes": out["n_episodes"].to_numpy()})
    elif kind == "person_podcast":
        out = apps.groupby(["person_id", "podcast_id"]).agg(
            n_episodes=("episode_id", "nunique"),
            roles=("role", lambda r: sorted(set(r.dropna())))).reset_index()
        out = out[out["n_episodes"] >= min_episodes]
    elif kind == "shared_person":
        bip = apps[["person_id", "podcast_id"]].drop_duplicates()
        multi = bip.groupby("person_id")["podcast_id"].transform("size") > 1
        bip = bip[multi]
        p_codes, shows = pd.factorize(bip["podcast_id"])
        slim = pd.DataFrame({"person": bip["person_id"].to_numpy(),
                             "s": p_codes.astype(np.int32)})
        pairs = slim.merge(slim, on="person")
        pairs = pairs[pairs["s_x"] < pairs["s_y"]]
        out = pairs.groupby(["s_x", "s_y"]).size().reset_index(name="n_persons")
        out = out[out["n_persons"] >= min_episodes]
        out = pd.DataFrame({"podcast_a": shows[out["s_x"].to_numpy()],
                            "podcast_b": shows[out["s_y"].to_numpy()],
                            "n_persons": out["n_persons"].to_numpy()})
    else:
        raise ValueError(
            f"kind must be one of host_guest, cooccurrence, person_podcast, "
            f"shared_person; got {kind!r}")
    return out.reset_index(drop=True)


def speaker_embeddings(backend: "ParquetBackend", *,
                       person_ids: Optional[Iterable[str]] = None,
                       episode_ids: Optional[Iterable[str]] = None,
                       podcast_ids: Optional[Iterable[str]] = None,
                       normalize: bool = False):
    """``(keys, matrix)`` of voice embeddings; see the backend method."""
    _require_pandas()
    if isinstance(person_ids, str):
        person_ids = [person_ids]
    return backend.speaker_embeddings(person_ids=person_ids,
                                      episode_ids=episode_ids,
                                      podcast_ids=podcast_ids,
                                      normalize=normalize)
