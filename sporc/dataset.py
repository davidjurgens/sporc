"""
Main dataset class for working with the SPORC dataset.
"""

import contextlib
import json
import logging
import os
import random
import re
from typing import (
    TYPE_CHECKING, Any, Dict, Iterable, Iterator, List, Optional,
)

if TYPE_CHECKING:  # pragma: no cover
    from pandas import DataFrame

from .podcast import Podcast
from .episode import Episode
from .exceptions import (
    SPORCError,
    DatasetAccessError,
    AuthenticationError,
    IndexNotBuiltError,
    NotFoundError
)

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Ids are fixed-width md5 prefixes (see the dataset manifest), which lets a bare
# list of strings be sorted into ids and titles without the caller labelling it.
_PODCAST_ID_RE = re.compile(r"^[0-9a-f]{12}$")
_EPISODE_ID_RE = re.compile(r"^[0-9a-f]{16}$")

# Concurrent downloads used by prefetch(). The Hub allows a few thousand
# requests per five-minute window across everything a token is doing, and each
# download costs about two of them. Since 1.1 a prefetch resolves to a few large
# part files rather than thousands of small ones, so there is nothing to gain
# from a wide pool: bandwidth, not latency, is the limit now.
_PREFETCH_WORKERS = 4


def _normalize_subset(subset: Any) -> Dict[str, List[str]]:
    """
    Turn a subset spec into ``{podcast_ids, podcast_titles, episode_ids}``.

    Accepts a dict with any of those keys, a list of ids/titles, a single
    string, or a path to a ``.json`` or newline-delimited text file holding
    either. Bare strings are classified by shape: 12 hex chars is a podcast id,
    16 hex chars an episode id, anything else a podcast title.
    """
    if isinstance(subset, (str, os.PathLike)) and os.path.exists(subset):
        with open(subset) as f:
            text = f.read()
        if str(subset).endswith(".json"):
            subset = json.loads(text)
        else:
            subset = [
                line.strip() for line in text.splitlines()
                if line.strip() and not line.startswith("#")
            ]

    if isinstance(subset, str):
        subset = [subset]

    empty: Dict[str, List[str]] = {
        "podcast_ids": [], "podcast_titles": [], "episode_ids": [],
    }

    if isinstance(subset, dict):
        unknown = set(subset) - set(empty)
        if unknown:
            raise ValueError(
                f"Unknown subset keys: {sorted(unknown)}. "
                f"Expected any of {sorted(empty)}."
            )
        return {k: [str(v) for v in subset.get(k, [])] for k in empty}

    if isinstance(subset, (list, tuple, set)):
        out = dict(empty)
        for item in subset:
            s = str(item).strip()
            if not s:
                continue
            if _PODCAST_ID_RE.match(s):
                out["podcast_ids"].append(s)
            elif _EPISODE_ID_RE.match(s):
                out["episode_ids"].append(s)
            else:
                out["podcast_titles"].append(s)
        return out

    raise ValueError(
        f"Unsupported subset spec of type {type(subset).__name__}. Pass a dict, "
        "a list of ids/titles, or a path to a .json or .txt file."
    )


class SPORCDataset:
    """
    Main class for working with the SPORC (Structured Podcast Open Research Corpus) dataset.

    This class provides access to the SPORC dataset hosted on Hugging Face and offers
    various search and filtering capabilities for podcasts and episodes.

    All operations use the Parquet backend for fast O(1) lookups. If no local
    ``parquet_dir`` is given, data comes from HuggingFace: the metadata catalogs
    are downloaded up front (~195 MB) and each podcast's partitions are fetched
    the first time they are touched, so only the data actually used is
    transferred. See ``__init__`` for pinning a run to a fixed subset or
    disabling downloads entirely.

    Example:
        >>> sporc = SPORCDataset(subset=["The NPR Politics Podcast"])
        >>> podcast = sporc.search_podcast("The NPR Politics Podcast")
    """

    DATASET_ID = "blitt/SPoRC"

    # Pre-1.0 jsonlines exports. Still hosted on HuggingFace (~23 GB) but never
    # read by this package, which is Parquet-only.
    _LEGACY_PATTERNS = ["*.jsonl.gz"]

    # Full-text search index (~14 GB). Only needed by search_turns(),
    # search_episodes_by_text() and concordance(), so it is opt-in.
    _SEARCH_DB_PATTERN = "metadata/turns_search.duckdb"

    # The turn text the search index deliberately omits (~19 GB). Ranked search
    # works without it, returning turn identifiers; substring and regex search
    # need it, and fall back to scanning local Parquet when it is absent.
    _TEXT_DB_PATTERN = "metadata/turns_text.duckdb"

    # Catalogs needed before anything can be looked up. Listed explicitly rather
    # than globbed: snapshot_download(allow_patterns=...) enumerates every file
    # in the repo to match them, whereas fetching known names directly costs one
    # request each.
    _CORE_METADATA = [
        "manifest.json",
        "metadata/podcast_catalog.parquet",
        "metadata/episode_catalog.parquet",
        "metadata/category_index.parquet",
        "metadata/hostname_index.parquet",
    ]

    # Required from dataset 1.1: without one no podcast can be located inside
    # the part files. Format 2 datasets (packed row groups) ship the second
    # name instead of the first; whichever exists is fetched.
    _SHARD_MAP_CANDIDATES = [
        "metadata/shard_map_v2.parquet",
        "metadata/shard_map.parquet",
    ]

    # Built by scripts/build_indexes.py. Absent from older revisions of the
    # dataset, in which case the features that need them raise on use.
    #
    # The host indexes are small (~14 MB together) and answer host lookups
    # straight from the catalog metadata, so fetching them here means
    # get_podcasts_by_host()/search_by_host() work out of the box -- and
    # offline, under allow_downloads=False -- instead of each call reaching back
    # to the Hub for a file that was never downloaded.
    _OPTIONAL_METADATA = [
        "metadata/speaker_name_index.parquet",
        "metadata/episode_metrics.parquet",
        "metadata/episode_quality.parquet",
        "metadata/host_index.parquet",
        "metadata/host_episode_index.parquet",
        "metadata/guest_index.parquet",
        "metadata/guest_episode_index.parquet",
    ]

    @classmethod
    def _download_one(cls, rel: str, token: Optional[str] = None,
                      cache_dir: Optional[str] = None) -> Optional[str]:
        """
        Fetch one file from the dataset repo, or None if the repo has no such
        file.

        ``huggingface_hub`` owns the cache layout, so resolving a path means
        asking it rather than reconstructing
        ``datasets--blitt--SPoRC/snapshots/...`` by hand -- a convention that is
        not ours to depend on.
        """
        from huggingface_hub import hf_hub_download
        from huggingface_hub.errors import EntryNotFoundError

        try:
            return hf_hub_download(
                repo_id=cls.DATASET_ID, repo_type="dataset", filename=rel,
                token=token, cache_dir=cache_dir,
            )
        except EntryNotFoundError:
            return None

    @classmethod
    def _download_metadata(cls, token: Optional[str], cache_dir: Optional[str],
                           include_search_db: bool,
                           include_turn_text: bool = False) -> str:
        """
        Fetch the metadata catalogs and return the snapshot directory holding
        them.

        Returns:
            Local snapshot root that repo-relative paths resolve against.

        Raises:
            DatasetAccessError: if a catalog the package cannot work without is
                missing from the dataset.
        """
        wanted = list(cls._CORE_METADATA) + list(cls._OPTIONAL_METADATA)
        if include_search_db:
            wanted.append(cls._SEARCH_DB_PATTERN)
        if include_turn_text:
            wanted.append(cls._TEXT_DB_PATTERN)

        root = None
        for rel in wanted:
            path = cls._download_one(rel, token=token, cache_dir=cache_dir)
            if path is None:
                if rel in cls._CORE_METADATA:
                    raise DatasetAccessError(
                        f"{cls.DATASET_ID} is missing required metadata file "
                        f"{rel!r}. The dataset layout may have changed."
                    )
                logger.warning(
                    "Optional index %s is not in the dataset; features that "
                    "need it will raise IndexNotBuiltError.", rel,
                )
                continue
            if rel == "manifest.json":
                root = os.path.dirname(path)

        if root is None:
            raise DatasetAccessError(
                f"Could not locate manifest.json in {cls.DATASET_ID}."
            )
        if not any(cls._download_one(rel, token=token, cache_dir=cache_dir)
                   for rel in cls._SHARD_MAP_CANDIDATES):
            raise DatasetAccessError(
                f"{cls.DATASET_ID} has no shard map (looked for "
                f"{', '.join(cls._SHARD_MAP_CANDIDATES)}). The dataset layout "
                "may have changed.")
        return root

    def __init__(self, parquet_dir: Optional[str] = None,
                 use_auth_token: Optional[str] = None,
                 cache_dir: Optional[str] = None,
                 lazy: bool = True,
                 subset: Optional[Any] = None,
                 allow_downloads: bool = True,
                 include_search_db: bool = False,
                 include_turn_text: bool = False,
                 load_audio_features: bool = False,
                 ignore_patterns: Optional[List[str]] = None):
        """
        Initialize the SPORC dataset.

        By default only the metadata catalogs are downloaded (~195 MB) and
        per-podcast data is fetched as it is touched. The layout is partitioned
        by podcast, so working with a handful of podcasts costs a handful of
        small files rather than the whole ~57 GB corpus.

        Args:
            parquet_dir: Directory containing the partitioned Parquet layout.
                         If given, nothing is ever downloaded.
                         If None, data comes from HuggingFace.
            use_auth_token: Hugging Face token. If None, uses cached credentials.
            cache_dir: HuggingFace cache location. If None, uses the default.
            lazy: Fetch per-podcast partitions on demand (default). Set False to
                  download the whole corpus up front (~43 GB across ~540 files).
            subset: Data to fetch up front, so that later access needs no
                    network. Accepts a list of podcast ids or titles, a dict
                    with ``podcast_ids`` / ``podcast_titles`` / ``episode_ids``
                    keys, or a path to a JSON or newline-delimited text file
                    holding either. The dataset is then pinned to this slice:
                    iterating, counting and searching see only these podcasts,
                    so a run stays inside the data on disk. Direct lookups by id
                    still reach the whole catalog.
            load_audio_features: Join acoustic features onto every turn.
                          Off by default: the acoustics are a separate 14.5 GB
                          tree, and reading a podcast's turns would pull its
                          acoustics part too even when nothing reads an MFCC --
                          the difference between 27 GB and 40 GB of downloads
                          for the tutorial workload. Until you set this True,
                          Turn's audio fields are all None and
                          get_audio_features() returns {}.
            allow_downloads: When False, never fetch anything beyond what is
                             already local; requests for absent data raise
                             ``DataNotLocalError``. Combine with ``subset`` to
                             pin a run to an exact slice of the corpus.
            include_search_db: Download the ~14 GB full-text search database,
                               needed by search_turns(),
                               search_episodes_by_text() and concordance().
            include_turn_text: Also download the ~19 GB turn-text database.
                               Ranked search works without it but returns turn
                               identifiers rather than the matching text;
                               substring and regex search need it and otherwise
                               scan whatever Parquet is local.
            ignore_patterns: Override download exclusions for the non-lazy path.
                             Passed through to ``snapshot_download``.

        Raises:
            ValueError: if ``subset`` is given without any resolvable entries.
        """
        source = None

        if parquet_dir is None:
            if lazy:
                logger.info("Downloading SPORC metadata catalogs (~195 MB)...")
                parquet_dir = self._download_metadata(
                    token=use_auth_token, cache_dir=cache_dir,
                    include_search_db=include_search_db,
                    include_turn_text=include_turn_text,
                )
                from .source import HubDataSource
                source = HubDataSource(
                    repo_id=self.DATASET_ID,
                    root=parquet_dir,
                    token=use_auth_token,
                    cache_dir=cache_dir,
                    allow_downloads=allow_downloads,
                )
            else:
                from huggingface_hub import snapshot_download

                if ignore_patterns is None:
                    ignore_patterns = list(self._LEGACY_PATTERNS)
                    if not include_search_db:
                        ignore_patterns.append(self._SEARCH_DB_PATTERN)
                    if not include_turn_text:
                        ignore_patterns.append(self._TEXT_DB_PATTERN)
                logger.info(
                    "Downloading the full SPORC corpus from HuggingFace "
                    "(this is large and may take a while; excluding: %s)",
                    ", ".join(ignore_patterns) or "nothing",
                )
                parquet_dir = snapshot_download(
                    repo_id=self.DATASET_ID,
                    repo_type="dataset",
                    token=use_auth_token,
                    cache_dir=cache_dir,
                    ignore_patterns=ignore_patterns,
                )

        from .parquet_backend import ParquetBackend
        logger.info("Initializing Parquet backend from %s", parquet_dir)
        self._parquet_backend = ParquetBackend(
            parquet_dir, source=source,
            load_audio_features=load_audio_features)
        self._loaded = True
        self._duckdb_con = None

        if subset is not None:
            info = self.prefetch(subset)
            # Pin the dataset to the fetched slice: without this the backend
            # still reports the whole catalog, so iterate_episodes() and friends
            # walk out of the subset -- raising DataNotLocalError with downloads
            # off, or quietly pulling the rest of the corpus with them on.
            self._parquet_backend.restrict_to_podcasts(info["podcast_ids"])

    # ------------------------------------------------------------------
    # Prefetching
    # ------------------------------------------------------------------

    def prefetch(self, subset: Any) -> Dict[str, Any]:
        """
        Download the data for a subset of the corpus up front.

        Resolves the subset to podcasts and fetches their partitions, so later
        access to them needs no network. Runs even when the dataset was created
        with ``allow_downloads=False``: pinning a run to a slice of the corpus
        means fetching that slice and nothing else.

        Args:
            subset: A list of podcast ids/titles or episode ids, a dict with
                    ``podcast_ids`` / ``podcast_titles`` / ``episode_ids``, or a
                    path to a JSON or newline-delimited file holding either.

        Returns:
            Dict with ``podcasts`` (count resolved), ``files`` (count now
            available locally), ``podcast_ids`` (the resolved ids) and
            ``unresolved`` (entries not found).

            ``files`` is not a download count: it counts partitions present
            afterwards, so already-cached files and a local ``parquet_dir``
            both report nonzero without fetching anything.

            Note that ``prefetch()`` only downloads; it does not narrow the
            dataset's view of the corpus. Pass ``subset=`` to the constructor
            to both fetch a slice and pin the dataset to it.

        Raises:
            ValueError: if the subset resolves to no podcasts at all.
        """
        spec = _normalize_subset(subset)
        backend = self._parquet_backend

        pids: List[str] = []
        unresolved: List[str] = []

        # Checked against the catalog rather than trusted: a subset file is
        # hand-written, and a typo'd id should be reported, not silently fetched
        # as a 404.
        for pid in spec["podcast_ids"]:
            if backend.has_podcast(pid):
                pids.append(pid)
            else:
                unresolved.append(pid)

        for title in spec["podcast_titles"]:
            # A list entry is sorted into ids and titles by its shape, and not
            # every dataset's ids have SPoRC's shape (a derived build may use
            # "pi<number>" for a feed with no URL). An exact id wins.
            if backend.has_podcast(title):
                pids.append(title)
                continue
            row = backend.get_episode_by_id(title)
            if row is not None:
                pids.append(str(row["podcast_id"]))
                continue
            try:
                pids.append(backend.get_podcast_by_name(title)["podcast_id"])
            except NotFoundError:
                unresolved.append(title)

        for eid in spec["episode_ids"]:
            row = backend.get_episode_by_id(eid)
            if row is None:
                unresolved.append(eid)
            else:
                pids.append(str(row["podcast_id"]))

        # Preserve caller order but drop repeats (several episodes often share
        # a podcast, and its partitions only need fetching once).
        pids = list(dict.fromkeys(pids))

        if not pids:
            raise ValueError(
                "subset resolved to no podcasts. Unresolved entries: "
                f"{unresolved[:10]}"
            )

        if unresolved:
            logger.warning(
                "subset: %d entries could not be resolved and were skipped "
                "(first few: %s)", len(unresolved), unresolved[:5],
            )

        from .source import HubDataSource

        # Prefetching a local directory downloads nothing, but still reports a
        # nonzero "files" (which counts partitions now *available*, not ones
        # fetched), so the return value alone looks like a successful fetch.
        if not isinstance(getattr(backend, "_source", None), HubDataSource):
            logger.warning(
                "prefetch() has nothing to fetch: this dataset reads a local "
                "directory (parquet_dir=...), which never downloads. Data "
                "absent from it stays absent. Omit parquet_dir to fetch from "
                "HuggingFace."
            )

        logger.info("Prefetching data for %d podcast(s)...", len(pids))

        # Resolve the podcasts to the distinct part files that hold them, and
        # fetch each file once. Podcasts share parts -- about a thousand to a
        # file, and neighbours in the category ordering land together -- so a
        # few hundred podcasts from one category usually come down as a handful
        # of files. Fetching per podcast instead would request the same part
        # hundreds of times, which is what made prefetching a subset hit the
        # Hub's rate limit and fail with HTTP 429.
        smap = backend.shard_map
        rels = []
        for tree in ("episodes", "turns_text", "acoustics", "turns_metrics"):
            for part in smap.parts_for(tree, pids):
                rels.append(smap.relpath(tree, part))
        rels = list(dict.fromkeys(rels))

        logger.info("%d podcast(s) resolve to %d part file(s)",
                    len(pids), len(rels))

        # Modest concurrency: these are ~100 MB files, so a handful in flight
        # saturates the link, and the Hub counts every request against a
        # five-minute window shared with the rest of the session.
        files = 0
        source = getattr(backend, "_source", None)
        with (source.downloads_enabled() if source is not None
              else contextlib.nullcontext()):
            if len(rels) > 1 and _PREFETCH_WORKERS > 1:
                from concurrent.futures import ThreadPoolExecutor
                with ThreadPoolExecutor(max_workers=_PREFETCH_WORKERS) as pool:
                    for got in pool.map(
                            lambda r: source.path(r) is not None, rels):
                        files += bool(got)
            else:
                for rel in rels:
                    files += bool(source.path(rel) is not None)

        logger.info("Prefetch complete: %d podcast(s), %d file(s)",
                    len(pids), files)
        return {"podcasts": len(pids), "files": files,
                "podcast_ids": pids, "unresolved": unresolved}

    # ------------------------------------------------------------------
    # Public search / retrieval API
    # ------------------------------------------------------------------

    def search_podcast(self, name: str) -> Podcast:
        """
        Search for a podcast by name.

        Args:
            name: Name of the podcast to search for

        Returns:
            Podcast object if found

        Raises:
            NotFoundError: If the podcast is not found
        """
        pinfo = self._parquet_backend.get_podcast_by_name(name)
        return self._parquet_backend.build_podcast_object(pinfo["podcast_id"])

    def get_podcast(self, podcast_id: str) -> Podcast:
        """
        The podcast with this ``podcast_id``.

        Raises:
            NotFoundError: if no podcast in the loaded view has that id.
        """
        if not self._parquet_backend.in_view(podcast_id):
            raise NotFoundError(f"No podcast with id {podcast_id!r}")
        return self._parquet_backend.build_podcast_object(podcast_id)

    def get_episode(self, episode_id: str) -> Episode:
        """
        The episode with this ``episode_id``.

        A lookup in the catalog's id index, then one row-group read.

        Raises:
            NotFoundError: if no episode in the loaded view has that id.
        """
        backend = self._parquet_backend
        pids = backend.podcast_ids_for_episodes([episode_id])
        if not pids or not backend.in_view(pids[0]):
            raise NotFoundError(f"No episode with id {episode_id!r}")
        return backend.build_episode_object(pids[0], episode_id)

    def search_episodes(self, max_episodes: Optional[int] = None,
                        sampling_mode: str = "first", **criteria) -> List[Episode]:
        """
        Search for episodes based on various criteria.

        Args:
            max_episodes: Maximum number of episodes to return (None for all)
            sampling_mode: How to sample episodes ("first" or "random")
            **criteria (Any): Search criteria including:
                - where: Filter on any episode-catalog column, e.g.
                  ``{"topic_type": "nutrition"}``. See :mod:`sporc.filters`.
                - podcast_where: The same, on podcast-catalog columns.
                - start_date, end_date: Inclusive date bounds. A bare end
                  date covers that whole day.
                - date_column: The column the date bounds apply to
                  (default ``episode_date``).
                - podcast_ids, episode_ids: Restrict to these.
                - min_duration: Minimum duration in seconds
                - max_duration: Maximum duration in seconds
                - min_speakers: Minimum number of speakers
                - max_speakers: Maximum number of speakers
                - host_name: Host name to search for
                - guest_name: Guest name to search for
                - category: Category to search for
                - subcategory: Subcategory to search for

        Returns:
            List of episodes matching the criteria

        Note:
            Matching happens in the metadata catalog, but building each Episode
            reads that podcast's partition. Pass ``max_episodes`` to bound the
            work: a bare category search matches tens of thousands of episodes
            across thousands of podcasts.
        """
        # The cap and sampling are pushed into the backend, which applies them
        # to the DataFrame before converting to dicts -- so a bounded search
        # neither materializes the whole match set nor builds (and, on a lazy
        # source, downloads) more partitions than asked for.
        keys = list(self._parquet_backend.iter_episode_keys(
            max_results=max_episodes, sampling_mode=sampling_mode, **criteria))

        # An unbounded search can match most of the corpus; building each row
        # reads a partition, so warn before doing it in bulk -- the same guard
        # get_all_episodes() and get_all_podcasts() carry.
        if max_episodes is None:
            self._warn_if_whole_corpus(
                len(keys), "search_episodes()", "max_episodes=N")

        return self._build_episodes(keys, "search")

    def search_podcasts(self, max_podcasts: Optional[int] = None,
                        sampling_mode: str = "first",
                        **criteria) -> List[Podcast]:
        """
        Podcasts matching *criteria*, as Podcast objects.

        Criteria: ``where`` over any podcast-catalog column (``{"centrality":
        "core"}``), ``category``, ``subcategory``, ``host_name``,
        ``guest_name``, ``podcast_name``, ``language``, ``podcast_ids``.
        Building each Podcast reads its episodes, so bound it with
        ``max_podcasts``, or use :meth:`podcasts_frame` for a table.
        """
        rows = self._parquet_backend.search_podcasts(
            max_results=max_podcasts, sampling_mode=sampling_mode,
            columns=["podcast_id"], **criteria)
        if max_podcasts is None:
            self._warn_if_whole_corpus(len(rows), "search_podcasts()",
                                       "max_podcasts=N or podcasts_frame()")
        podcasts = []
        for row in rows:
            try:
                podcasts.append(
                    self._parquet_backend.build_podcast_object(row["podcast_id"]))
            except Exception as e:
                logger.debug("Skipping podcast during search: %s", e)
        return podcasts

    def search_episodes_by_subcategory(self, subcategory: str,
                                       **additional_criteria) -> List[Episode]:
        """
        Search for episodes in a specific subcategory.

        Args:
            subcategory: Subcategory to search for
            **additional_criteria (Any): Additional search criteria (same as search_episodes)

        Returns:
            List of episodes in the specified subcategory
        """
        criteria = {'subcategory': subcategory}
        criteria.update(additional_criteria)
        return self.search_episodes(**criteria)

    def search_podcasts_by_subcategory(self, subcategory: str) -> List[Podcast]:
        """
        Search for podcasts that have episodes in a specific subcategory.

        Args:
            subcategory: Subcategory to search for

        Returns:
            List of podcasts with episodes in the specified subcategory
        """
        pids = self._parquet_backend.get_podcasts_by_category(subcategory)
        self._warn_if_whole_corpus(
            len(pids), f"search_podcasts_by_subcategory({subcategory!r})",
            "the backend's get_podcasts_by_category(), which returns ids, "
            "and build only the ones you need")
        podcasts = []
        for pid in pids:
            try:
                podcasts.append(self._parquet_backend.build_podcast_object(pid))
            except Exception as e:
                logger.debug("Skipping podcast during subcategory search: %s", e)
        return podcasts

    def _warn_if_whole_corpus(self, n: int, what: str, instead: str) -> None:
        """
        Warn before materializing the entire corpus.

        Building an object reads that podcast's row group, so these two methods
        cost one read per podcast. On the full dataset that is 228,099 reads
        covering the whole 15 GB episodes tree, and on a lazy Hub source every
        one of them is a download. Both used to do that in silence, which on a
        metered connection is an unpleasant way to find out.
        """
        if n < self._WHOLE_CORPUS_WARN_AT:
            return
        logger.warning(
            "%s is about to build %s objects, one partition read each. "
            "On a lazy source that downloads most of the corpus. Use %s "
            "to bound the work.", what, f"{n:,}", instead)

    # Roughly the point where this stops being a subset and starts being a
    # download. A tutorial subset (403 podcasts) should say nothing.
    _WHOLE_CORPUS_WARN_AT = 5000

    def get_all_podcasts(self) -> List[Podcast]:
        """
        Get all podcasts in the dataset.

        Returns:
            List of all Podcast objects

        Note:
            Costs one partition read per podcast. Prefer
            ``iterate_podcasts(max_podcasts=N)`` on the full corpus.
        """
        podcast_ids = self._parquet_backend.get_all_podcast_ids()
        self._warn_if_whole_corpus(len(podcast_ids), "get_all_podcasts()",
                                   "iterate_podcasts(max_podcasts=N)")
        podcasts = []
        for pid in podcast_ids:
            try:
                podcasts.append(self._parquet_backend.build_podcast_object(pid))
            except Exception as e:
                logger.debug("Skipping podcast: %s", e)
        return podcasts

    def get_all_episodes(self) -> List[Episode]:
        """
        Get all episodes in the dataset.

        Returns:
            List of all Episode objects

        Note:
            Costs one partition read per episode's podcast. Prefer
            ``iterate_episodes(max_episodes=N)`` on the full corpus.
        """
        keys = list(self._parquet_backend.iter_episode_keys())
        self._warn_if_whole_corpus(len(keys), "get_all_episodes()",
                                   "iterate_episodes(max_episodes=N)")
        return self._build_episodes(keys, "get_all_episodes")

    def _build_episodes(self, keys, what: str) -> List[Episode]:
        """
        Episode objects for ``(podcast_id, episode_id)`` keys, in key order.

        Built in file order and then put back. A podcast's episodes come from
        one row group, and a part file's footer is parsed once per handle, so
        building in the order the keys arrive (catalog order, or random) would
        re-read row groups and re-open parts that file order reads once.
        """
        backend = self._parquet_backend
        built: Dict[int, Episode] = {}
        for i in backend.reading_order(keys):
            pid, eid = keys[i]
            try:
                built[i] = backend.build_episode_object(pid, eid)
            except Exception as e:
                logger.debug("Skipping episode during %s: %s", what, e)
        return [built[i] for i in range(len(keys)) if i in built]

    def iterate_episodes(self, max_episodes: Optional[int] = None,
                         sampling_mode: str = "first",
                         **criteria) -> Iterator[Episode]:
        """
        Iterate over episodes, optionally only those matching *criteria*.

        Args:
            max_episodes: Maximum number of episodes to yield (None for all)
            sampling_mode: How to sample episodes ("first" or "random")
            **criteria (Any): Anything :meth:`search_episodes` accepts.

        Only the two id columns are read from the catalog, a batch at a time,
        so starting an iteration over ten million episodes costs the same as
        over ten.
        """
        for pid, eid in self._parquet_backend.iter_episode_keys(
                max_results=max_episodes, sampling_mode=sampling_mode,
                **criteria):
            try:
                yield self._parquet_backend.build_episode_object(pid, eid)
            except Exception as e:
                logger.debug("Skipping episode during iteration: %s", e)

    def iterate_podcasts(self, max_podcasts: Optional[int] = None,
                         sampling_mode: str = "first") -> Iterator[Podcast]:
        """
        Iterate over all podcasts in the dataset.

        Args:
            max_podcasts: Maximum number of podcasts to yield (None for all)
            sampling_mode: How to sample podcasts ("first" or "random")
        """
        podcast_ids = self._parquet_backend.get_all_podcast_ids()
        if max_podcasts and len(podcast_ids) > max_podcasts:
            if sampling_mode == "first":
                podcast_ids = podcast_ids[:max_podcasts]
            else:
                podcast_ids = random.sample(podcast_ids, max_podcasts)
        for pid in podcast_ids:
            try:
                yield self._parquet_backend.build_podcast_object(pid)
            except Exception as e:
                logger.debug("Skipping podcast during iteration: %s", e)

    @property
    def segment_typology(self) -> Optional[Dict[str, Any]]:
        """
        How this dataset's segment labels were made, from the ``segments``
        block of its manifest: the kinds and what each covers, the labeller,
        and parameters fitted to this corpus, such as a recurrence threshold.
        None when the manifest has no such block, as in SPoRC, which has no
        segment labels. See :mod:`sporc.segments`.
        """
        block = self._parquet_backend.manifest.get("segments")
        return dict(block) if isinstance(block, dict) else None

    def get_dataset_statistics(self) -> Dict[str, Any]:
        """
        Get comprehensive statistics about the dataset.

        Returns:
            Dictionary with dataset statistics
        """
        return self._parquet_backend.get_statistics()

    def load_turns_for_episode(self, episode: Episode) -> None:
        """
        Load turn data for a specific episode on-demand.

        Args:
            episode: Episode to load turns for
        """
        if episode._turns_loaded:
            return
        if episode._turn_loader is not None:
            episode._turn_loader()

    def load_turns_for_podcast(self, podcast: Podcast) -> None:
        """
        Load turn data for all episodes in a podcast on-demand.

        Args:
            podcast: Podcast to load turns for
        """
        for episode in podcast.episodes:
            self.load_turns_for_episode(episode)

    # ------------------------------------------------------------------
    # Search, retrieval & precomputed index methods
    # ------------------------------------------------------------------

    def search_turns(self, query: str, *, mode: str = "fts",
                     podcast_id: Optional[str] = None,
                     episode_id: Optional[str] = None,
                     speaker_role: Optional[str] = None,
                     limit: int = 100, offset: int = 0) -> List[Dict[str, Any]]:
        """
        Search turn text across the corpus using full-text search.

        Args:
            query: Search query string.
            mode: "fts" (BM25 ranked), "exact" (case-insensitive substring)
                or "regex". A regex is case-sensitive, as in DuckDB and
                Python; start it with ``(?i)`` to ignore case.
            podcast_id: Filter to a specific podcast.
            episode_id: Filter to a specific episode.
            speaker_role: Filter by speaker role.
            limit: Maximum results to return.
            offset: Number of results to skip.

        Returns:
            List of turn dicts with score.
        """
        return self._parquet_backend.search_turns(
            query, mode=mode, podcast_id=podcast_id,
            episode_id=episode_id, speaker_role=speaker_role,
            limit=limit, offset=offset,
        )

    def search_episodes_by_text(self, query: str, *, mode: str = "fts",
                                limit: int = 100) -> List[Dict[str, Any]]:
        """
        Find episodes containing matching text.

        Args:
            query: Search query string.
            mode: "fts" (BM25 ranked), "exact" (case-insensitive substring)
                or "regex". A regex is case-sensitive, as in DuckDB and
                Python; start it with ``(?i)`` to ignore case.
            limit: Maximum number of episodes.

        Returns:
            List of dicts with episode_id, podcast_id, match_count, best_score.
        """
        return self._parquet_backend.search_episodes_by_text(
            query, mode=mode, limit=limit,
        )

    def search_by_speaker_name(self, name: str, *, role: Optional[str] = None,
                               exact: bool = False,
                               limit: int = 100) -> List[Dict[str, Any]]:
        """
        Find episodes featuring a speaker by name.

        Args:
            name: Speaker name to search for.
            role: Filter by role ("host"/"guest"/None).
            exact: Require exact name match.
            limit: Maximum results.

        Returns:
            List of dicts with episode_id, podcast_id, name_original, role.
        """
        return self._parquet_backend.search_by_speaker_name(
            name, role=role, exact=exact, limit=limit,
        )

    def get_podcasts_by_host(self, name: str, *,
                             exact: bool = False) -> List[str]:
        """
        Podcast ids hosted by *name*, from the shipped host index.

        Answered from ``metadata/host_index.parquet`` alone (no part-file
        downloads). ``exact`` requires a full case-insensitive match; otherwise
        a substring matches.
        """
        return self._parquet_backend.get_podcasts_by_host(name, exact=exact)

    def search_by_host(self, name: str, *, exact: bool = False,
                       limit: int = 100) -> List[Dict[str, Any]]:
        """
        Find episodes hosted by *name*, from the shipped host episode index.

        Covers hosts only, so it avoids the guest-mention artefact that
        :meth:`search_by_speaker_name` warns about. Answered from
        ``metadata/host_episode_index.parquet`` alone.

        Returns:
            List of dicts with episode_id, podcast_id, name_original.
        """
        return self._parquet_backend.search_by_host(
            name, exact=exact, limit=limit,
        )

    def get_podcasts_by_guest(self, name: str, *,
                              exact: bool = False) -> List[str]:
        """
        Podcast ids where *name* was diarized as a guest, from the guest index.

        Built from ``guest_speaker_labels``, so a hit means the person actually
        spoke -- not merely that they were named. Answered from
        ``metadata/guest_index.parquet`` alone (no part-file downloads).
        """
        return self._parquet_backend.get_podcasts_by_guest(name, exact=exact)

    def search_by_guest(self, name: str, *, exact: bool = False,
                        limit: int = 100) -> List[Dict[str, Any]]:
        """
        Find episodes where *name* was diarized as a guest.

        Unlike :meth:`search_by_speaker_name` with ``role="guest"``, every hit
        is an appearance rather than a mention. Answered from
        ``metadata/guest_episode_index.parquet`` alone.

        Returns:
            List of dicts with episode_id, podcast_id, name_original.
        """
        return self._parquet_backend.search_by_guest(
            name, exact=exact, limit=limit,
        )

    def concordance(self, word: str, *, context_words: int = 10,
                    speaker_role: Optional[str] = None,
                    podcast_id: Optional[str] = None,
                    limit: int = 100) -> List[Dict[str, Any]]:
        """
        Key Word In Context search.

        Args:
            word: Word or phrase to find.
            context_words: Number of context words on each side.
            speaker_role: Filter by speaker role.
            podcast_id: Filter to a specific podcast.
            limit: Maximum results.

        Returns:
            List of KWIC dicts with left_context, keyword, right_context,
            and metadata.
        """
        return self._parquet_backend.concordance(
            word, context_words=context_words,
            speaker_role=speaker_role, podcast_id=podcast_id,
            limit=limit,
        )

    def get_episode_metrics(self, episode_id: str) -> Optional[Dict[str, Any]]:
        """
        Get precomputed metrics for an episode.

        Args:
            episode_id: The episode to look up.

        Returns:
            Dict of metrics or None if not found.
        """
        return self._parquet_backend.get_episode_metrics(episode_id)

    def filter_episodes_by_metrics(self, **kwargs) -> List[Dict[str, Any]]:
        """
        Filter episodes by precomputed metrics.

        Accepts ``min_``/``max_`` bounds on any of these metric keyword
        arguments: ``word_count``, ``turn_count``, ``speaking_rate``,
        ``discourse_marker_rate``, ``host_proportion``, and ``avg_gap``
        (e.g. ``min_word_count=5000``). Also accepts ``limit`` to cap the
        number of results returned.

        Returns:
            List of episode metric dicts.
        """
        return self._parquet_backend.filter_episodes_by_metrics(**kwargs)

    def get_turn_metrics(self, podcast_id: str,
                         episode_id: str) -> List[Dict[str, Any]]:
        """
        Get precomputed turn-level metrics for an episode.

        Args:
            podcast_id: The podcast partition key.
            episode_id: The episode to look up.

        Returns:
            List of turn metric dicts sorted by turn_count.
        """
        return self._parquet_backend.get_turn_metrics(podcast_id, episode_id)

    def estimate_word_audio(self, podcast_id: str, episode_id: str,
                            word: str,
                            occurrence: int = 0) -> Optional[Dict[str, Any]]:
        """
        Estimate audio time range for a word occurrence in an episode.

        Args:
            podcast_id: The podcast partition key.
            episode_id: The episode to search in.
            word: The word to locate.
            occurrence: Which occurrence (0-indexed).

        Returns:
            Dict with mp3_url, estimated_start, estimated_end,
            turn_start, turn_end, turn_text, confidence.
        """
        return self._parquet_backend.estimate_word_audio(
            podcast_id, episode_id, word, occurrence=occurrence,
        )

    # ------------------------------------------------------------------
    # DataFrame access
    #
    # The columnar route. Delegates to sporc/frames.py, which holds the reading
    # logic; see that module for why frames are never cached and why the size
    # guard refuses rather than warns.
    # ------------------------------------------------------------------

    def turns_frame(self, columns: Optional[List[str]] = None, *,
                    metrics: bool = False, acoustics: bool = False,
                    speakers: bool = False,
                    podcast_ids: Optional[Iterable[str]] = None,
                    episode_ids: Optional[Iterable[str]] = None,
                    where: Optional[Dict[str, Any]] = None,
                    episode_filter: Optional[Dict[str, Any]] = None,
                    sort: bool = True, allow_large: bool = False) -> "DataFrame":
        """
        Every turn in the loaded view, as a pandas DataFrame.

        The fast route for anything above the level of one episode: reading a
        genre slice takes about a second, where walking the object model to
        build the same table takes minutes.

        Start with ``columns=``. The full table is ~710 bytes a row, most of it
        ``turn_text``; the three columns most analyses begin from are 85::

            turns = ds.turns_frame(
                columns=["episode_id", "turn_count", "start_time", "speaker"])

        Args:
            columns: Project to these. Join keys are added back if omitted.
            metrics: Left-join per-turn metrics (word counts, gaps, rates).
            acoustics: Left-join the twelve eGeMAPSv2 acoustic summaries.
            speakers: Add ``is_overlapping``, ``primary_speaker``, ``is_host``,
                ``is_guest``, ``has_inferred_speaker``, ``has_inferred_role``.
            podcast_ids: Restrict to these podcasts.
            episode_ids: Restrict to these episodes. Only their podcasts' row
                groups are read.
            where: Filter on turn columns, e.g. ``{"block_kind": "content"}``.
                See :mod:`sporc.filters` for the forms a filter can take.
            episode_filter: Keep turns of episodes matching these catalog
                criteria -- whatever :meth:`search_episodes` accepts, e.g.
                ``{"where": {"topic_type": "nutrition"}}``.
            sort: Order by ``(episode_id, start_time, turn_count)``, matching
                ``Episode.turns``.
            allow_large: Skip the size guard.

        Returns:
            A fresh DataFrame. Nothing is cached, so adding columns to it is
            safe.

        Raises:
            FrameTooLargeError: if the request would not fit in memory.
        """
        from . import frames

        return frames.turns_frame(
            self._parquet_backend, columns, metrics=metrics,
            acoustics=acoustics, speakers=speakers, podcast_ids=podcast_ids,
            episode_ids=episode_ids, where=where,
            episode_filter=episode_filter, sort=sort, allow_large=allow_large)

    def iter_turns_frames(self, columns: Optional[List[str]] = None, *,
                          metrics: bool = False, acoustics: bool = False,
                          speakers: bool = False,
                          podcast_ids: Optional[Iterable[str]] = None,
                          episode_ids: Optional[Iterable[str]] = None,
                          where: Optional[Dict[str, Any]] = None,
                          episode_filter: Optional[Dict[str, Any]] = None,
                          by: str = "part",
                          sort: bool = True) -> Iterator["DataFrame"]:
        """
        The same turns, one DataFrame per part file.

        For work spanning more turns than fit in memory. Memory is bounded by
        part size however large the corpus is, so this needs no size guard::

            totals = Counter()
            for chunk in ds.iter_turns_frames(columns=["inferred_speaker_role"]):
                totals.update(chunk.inferred_speaker_role.value_counts())

        ``by="podcast"`` yields one frame per podcast instead. ``where``,
        ``episode_ids`` and ``episode_filter`` work as in :meth:`turns_frame`.
        """
        from . import frames

        return frames.iter_turns_frames(
            self._parquet_backend, columns, metrics=metrics,
            acoustics=acoustics, speakers=speakers, podcast_ids=podcast_ids,
            episode_ids=episode_ids, where=where,
            episode_filter=episode_filter, by=by, sort=sort)

    def turns_dataset(self, *,
                      podcast_ids: Optional[Iterable[str]] = None) -> Any:
        """
        A ``pyarrow.dataset.Dataset`` over the turn part files.

        Nothing is read until scanned, so this is the out-of-core escape hatch.
        Note it spans whole part files and so sees every podcast in them.
        """
        from . import frames

        return frames.turns_dataset(self._parquet_backend,
                                    podcast_ids=podcast_ids)

    def episodes_frame(self, columns: Optional[List[str]] = None, *,
                       parse_dates: bool = True, metrics: bool = False,
                       podcast_ids: Optional[Iterable[str]] = None,
                       **criteria: Any) -> "DataFrame":
        """
        The episode catalog for the loaded view, as a DataFrame.

        ``parse_dates=True`` converts ``episode_date`` -- a string holding a
        millisecond epoch -- into a UTC timestamp and adds a ``day`` column.
        Passing the raw column to ``pd.to_datetime`` yields dates in 1970 and
        raises nothing, so this is on by default.

        Takes the filters :meth:`search_episodes` does -- ``where`` over any
        catalog column, ``podcast_where``, ``start_date``/``end_date`` and the
        named criteria -- and applies them before building the DataFrame::

            ds.episodes_frame(["episode_id", "topic_type"],
                              where={"ep_subtopics": "nutrition"},
                              podcast_where={"centrality": "core"},
                              start_date="2020-03-01", end_date="2021-06-30")

        Honours ``subset=`` pinning; use :meth:`catalog` for the corpus-wide
        catalog.
        """
        from . import frames

        return frames.episodes_frame(
            self._parquet_backend, columns, parse_dates=parse_dates,
            metrics=metrics, podcast_ids=podcast_ids, **criteria)

    def podcasts_frame(self, columns: Optional[List[str]] = None, *,
                       podcast_ids: Optional[Iterable[str]] = None,
                       **criteria: Any) -> "DataFrame":
        """
        The podcast catalog for the loaded view, as a DataFrame.

        Takes the filters :meth:`search_podcasts` does, ``where`` included.
        Honours ``subset=`` pinning; use :meth:`catalog` for the corpus-wide
        catalog.
        """
        from . import frames

        return frames.podcasts_frame(self._parquet_backend, columns,
                                     podcast_ids=podcast_ids, **criteria)

    def transcripts_frame(self, columns: Optional[List[str]] = None, *,
                          podcast_ids: Optional[Iterable[str]] = None,
                          episode_ids: Optional[Iterable[str]] = None,
                          episode_filter: Optional[Dict[str, Any]] = None,
                          where: Optional[Dict[str, Any]] = None,
                          allow_large: bool = False) -> "DataFrame":
        """
        Transcripts as a DataFrame: ``episode_id``, ``podcast_id``,
        ``transcript`` by default.

        Select episodes with ``episode_filter`` (catalog criteria, as for
        :meth:`search_episodes`) or ``episode_ids``; only their podcasts' row
        groups are read. About a hundred times faster than reading
        ``Episode.transcript`` one object at a time.
        """
        from . import frames

        return frames.transcripts_frame(
            self._parquet_backend, columns, podcast_ids=podcast_ids,
            episode_ids=episode_ids, episode_filter=episode_filter,
            where=where, allow_large=allow_large)

    def words_frame(self, columns: Optional[List[str]] = None, *,
                    podcast_ids: Optional[Iterable[str]] = None,
                    episode_ids: Optional[Iterable[str]] = None,
                    episode_filter: Optional[Dict[str, Any]] = None,
                    where: Optional[Dict[str, Any]] = None,
                    sort: bool = True,
                    allow_large: bool = False) -> "DataFrame":
        """
        Word-level timings, for datasets with a ``turns/words`` tree.

        SPoRC has none; this raises ``IndexNotBuiltError`` there.
        """
        from . import frames

        return frames.words_frame(
            self._parquet_backend, columns, podcast_ids=podcast_ids,
            episode_ids=episode_ids, episode_filter=episode_filter,
            where=where, sort=sort, allow_large=allow_large)

    # ------------------------------------------------------------------
    # People
    #
    # For datasets with a speaker/person layer (metadata/speakers.parquet and
    # friends). SPoRC itself has none; there, identity is the inferred speaker
    # name -- use turns_frame(where={"inferred_speaker_name": ...}) and the
    # host/guest name indexes. See sporc/persons.py.
    # ------------------------------------------------------------------

    def get_person(self, person_id: str) -> Any:
        """Everything the person layer knows about *person_id*, as a Person."""
        return self._parquet_backend.get_person(person_id)

    def search_persons(self, name: str, *, exact: bool = False,
                       limit: Optional[int] = 100) -> List[Any]:
        """People whose name (or a recorded variant) matches *name*."""
        return self._parquet_backend.search_persons(name, exact=exact,
                                                    limit=limit)

    def speakers_frame(self, columns: Optional[List[str]] = None, *,
                       podcast_ids: Optional[Iterable[str]] = None,
                       episode_ids: Optional[Iterable[str]] = None,
                       person_ids: Optional[Iterable[str]] = None,
                       where: Optional[Dict[str, Any]] = None) -> "DataFrame":
        """One row per diarized voice per episode."""
        from . import frames

        return frames.speakers_frame(
            self._parquet_backend, columns, podcast_ids=podcast_ids,
            episode_ids=episode_ids, person_ids=person_ids, where=where)

    def appearances_frame(self, columns: Optional[List[str]] = None, *,
                          podcast_ids: Optional[Iterable[str]] = None,
                          episode_ids: Optional[Iterable[str]] = None,
                          person_ids: Optional[Iterable[str]] = None,
                          where: Optional[Dict[str, Any]] = None
                          ) -> "DataFrame":
        """One row per person per episode, with their role in it."""
        from . import frames

        return frames.appearances_frame(
            self._parquet_backend, columns, podcast_ids=podcast_ids,
            episode_ids=episode_ids, person_ids=person_ids, where=where)

    def persons_frame(self, columns: Optional[List[str]] = None, *,
                      person_ids: Optional[Iterable[str]] = None,
                      where: Optional[Dict[str, Any]] = None) -> "DataFrame":
        """The person table."""
        from . import frames

        return frames.persons_frame(self._parquet_backend, columns,
                                    person_ids=person_ids, where=where)

    def person_turns(self, person_ids: Any,
                     columns: Optional[List[str]] = None, *,
                     where: Optional[Dict[str, Any]] = None,
                     sort: bool = True,
                     allow_large: bool = False) -> "DataFrame":
        """
        Every turn the given people spoke, across episodes and podcasts.

        For comparing what one person says from appearance to appearance::

            turns = ds.person_turns("Dave Asprey", ["episode_id", "turn_text"],
                                    where={"block_kind": "content"})
        """
        from . import frames

        return frames.person_turns(self._parquet_backend, person_ids, columns,
                                   where=where, sort=sort,
                                   allow_large=allow_large)

    def person_network(self, kind: str = "host_guest", *,
                       roles: Optional[Iterable[str]] = None,
                       podcast_ids: Optional[Iterable[str]] = None,
                       min_episodes: int = 1,
                       include_show_scoped: bool = False,
                       require_corroborated: bool = False) -> "DataFrame":
        """
        An edge list: ``host_guest``, ``cooccurrence``, ``person_podcast`` or
        ``shared_person`` (podcasts linked by the people they share). See
        :func:`sporc.frames.person_network`.
        """
        from . import frames

        return frames.person_network(
            self._parquet_backend, kind, roles=roles, podcast_ids=podcast_ids,
            min_episodes=min_episodes,
            include_show_scoped=include_show_scoped,
            require_corroborated=require_corroborated)

    def speaker_embeddings(self, *, person_ids: Any = None,
                           episode_ids: Optional[Iterable[str]] = None,
                           podcast_ids: Optional[Iterable[str]] = None,
                           normalize: bool = False):
        """
        Voice embeddings as ``(keys, matrix)``: a DataFrame describing each row
        and a float32 numpy array, one embedding per row.
        """
        from . import frames

        return frames.speaker_embeddings(
            self._parquet_backend, person_ids=person_ids,
            episode_ids=episode_ids, podcast_ids=podcast_ids,
            normalize=normalize)

    # ------------------------------------------------------------------
    # SQL
    # ------------------------------------------------------------------

    def duckdb(self, *, download: bool = False, threads: Optional[int] = None,
               fresh: bool = False) -> Any:
        """
        A DuckDB connection with a view for every table in the dataset.

        ``episodes``, ``podcasts``, ``turns``, ``turn_metrics``,
        ``acoustics``, ``episode_text`` and ``words`` (when the dataset has
        them), and every ``metadata/*.parquet`` under its own name. The
        ``episodes``/``podcasts``/tree views honour ``subset=`` pinning. The
        connection is made once and reused; ``fresh=True`` makes a new one.
        See :mod:`sporc.sql`.
        """
        from . import sql

        if fresh or getattr(self, "_duckdb_con", None) is None:
            self._duckdb_con = sql.connect(self._parquet_backend,
                                           download=download, threads=threads)
        return self._duckdb_con

    def sql(self, query: str, params: Optional[List[Any]] = None
            ) -> "DataFrame":
        """Run *query* on :meth:`duckdb` and return a DataFrame."""
        con = self.duckdb()
        cur = con.execute(query, params) if params is not None \
            else con.execute(query)
        return cur.df()

    def episode_metrics_frame(self, columns: Optional[List[str]] = None, *,
                              podcast_ids: Optional[Iterable[str]] = None
                              ) -> "DataFrame":
        """
        Per-episode conversation metrics for the loaded view, as a DataFrame.

        Word and turn counts, speaking rates, host/guest balance, gaps and
        overlap -- one row per episode.
        """
        from . import frames

        return frames.episode_metrics_frame(self._parquet_backend, columns,
                                            podcast_ids=podcast_ids)

    def episode_quality_frame(self, columns: Optional[List[str]] = None, *,
                              podcast_ids: Optional[Iterable[str]] = None
                              ) -> "DataFrame":
        """
        Per-episode data-quality flags for the loaded view, as a DataFrame.

        Transcript-to-diarization drift and token-timing repairs, one row per
        episode with turns. Present from SPoRC 1.3 on. To keep only episodes
        whose speakers are known to line up with the words::

            q = ds.episode_quality_frame(["episode_id", "drift_class"])
            ok = set(q.loc[q.drift_class == "aligned", "episode_id"])
        """
        from . import frames

        return frames.episode_quality_frame(self._parquet_backend, columns,
                                            podcast_ids=podcast_ids)

    def window_frame(self, size: int = 12, overlap: int = 0, *,
                     columns: Optional[List[str]] = None,
                     podcast_ids: Optional[Iterable[str]] = None,
                     episode_ids: Optional[Iterable[str]] = None,
                     text: bool = True, separator: str = " ",
                     partial: bool = False,
                     allow_large: bool = False) -> "DataFrame":
        """
        Conversation windows over the loaded view, as a DataFrame.

        The columnar equivalent of :meth:`Episode.sliding_window`, and it
        produces the same windows -- including the trailing-partial behaviour --
        so results are comparable between the two routes.

        ``overlap`` is the part worth having in a library: with it, the
        ``cumcount() // size`` trick stops working, because a turn belongs to
        several windows rather than one.

        Args:
            size: Turns per window.
            overlap: Turns shared with the previous window; must be < size.
            columns: Extra turn columns to carry through, aggregated per window.
            text: Join the turn text per window. The expensive part; set False
                if you only want timings.
            partial: Also emit the trailing short window that
                ``sliding_window`` drops.
        """
        from . import frames

        return frames.window_frame(
            self._parquet_backend, size=size, overlap=overlap, columns=columns,
            podcast_ids=podcast_ids, episode_ids=episode_ids, text=text,
            separator=separator, partial=partial, allow_large=allow_large)

    def catalog(self, name: str,
                columns: Optional[List[str]] = None) -> "DataFrame":
        """
        Read a corpus-wide metadata catalog as a DataFrame.

        **Ignores ``subset=`` pinning, deliberately.** The catalogs describe all
        228,099 podcasts, and reaching past a loaded slice is the reason to have
        them -- a cross-genre guest network needs the whole guest index while
        the dataset in hand is one genre. The ``*_frame()`` methods do the
        opposite and stay inside the slice.

        They are also cheap: the guest index is about a megabyte, and they all
        arrive with any Hub-backed load.

        Args:
            name: See :meth:`catalogs`. Aliases such as ``"episode_catalog"``
                are accepted.
            columns: Project to these columns.
        """
        from . import frames

        return frames.catalog_frame(self._parquet_backend, name, columns)

    @staticmethod
    def catalogs() -> List[str]:
        """Names :meth:`catalog` accepts."""
        from . import frames

        return frames.list_catalogs()

    @staticmethod
    def columns(table: str) -> "DataFrame":
        """
        Describe a table's columns: name, dtype, bytes per row, description.

        Answers from a static registry, so it needs no data on disk::

            ds.columns("acoustics")

        Also available without a dataset as ``sporc.describe_columns(table)``
        and on the command line as ``sporc columns <table>``.
        """
        from . import frames

        return frames.describe_columns(table)

    def parquet_paths(self, tree: str, *,
                      podcast_ids: Optional[Iterable[str]] = None
                      ) -> List[str]:
        """
        Local paths of the part files backing *tree* for the loaded view.

        The honest primitive under the frame API, and the whole answer for
        anyone who would rather use DuckDB or ``pd.read_parquet`` directly::

            con.execute(f"SELECT ... FROM read_parquet({ds.parquet_paths('turns_text')})")

        Against the Hub this downloads the parts, since that is what having a
        path means.

        Args:
            tree: ``"episodes"``, ``"turns_text"``, ``"turns_metrics"``,
                ``"acoustics"``, or ``"words"`` where the dataset has it.
        """
        return self._parquet_backend.part_paths(tree, podcast_ids)

    # ------------------------------------------------------------------
    # Dunder methods
    # ------------------------------------------------------------------

    def __len__(self) -> int:
        """Get the number of episodes in the dataset."""
        return self._parquet_backend.num_episodes

    def __str__(self) -> str:
        """String representation of the dataset."""
        return (f"SPORCDataset(parquet, {self._parquet_backend.num_podcasts} podcasts, "
                f"{self._parquet_backend.num_episodes} episodes)")

    def __repr__(self) -> str:
        """Detailed string representation of the dataset."""
        return (f"SPORCDataset(parquet, podcasts={self._parquet_backend.num_podcasts}, "
                f"episodes={self._parquet_backend.num_episodes}, loaded=True)")
