"""
People across episodes: the optional speaker and person layer.

SPoRC identifies speakers by name: the ``inferred_speaker_name`` on a turn, and
the host and guest name indexes. A derived corpus can instead attribute each
diarized voice to a person and record that person once, in these files, all
under ``metadata/`` and all optional:

``speakers.parquet``
    One row per diarized voice per episode: ``episode_id``, ``podcast_id``,
    ``label``, ``person_id`` (null when the voice was not attributed) and
    ``role``. Everything else here is built on it.
``persons.parquet``
    One row per ``person_id``: ``name``, and optionally ``name_normalized``,
    ``scope`` and ``variants``.
``appearances.parquet``
    One row per person per episode, with their ``role`` there. Derived from
    the speaker table when absent.
``person_shows.parquet``
    One row per person per podcast.
``speaker_embeddings.parquet``
    A voice embedding per diarized speaker per episode.

The code relies on three properties of the data:

- ``person_id`` is opaque and belongs to one release. Nothing here parses it.
- Role belongs to an appearance, not a person. One person can host one show
  and be a guest on another.
- ``scope == "show"`` marks an identity established on one podcast only: two
  shows' guests both called "Sam" are not known to be the same person.
  Anything that links podcasts through people leaves those identities out
  unless asked not to.

The methods here are mixed into :class:`~sporc.parquet_backend.ParquetBackend`
and exposed on :class:`~sporc.dataset.SPORCDataset`.
"""

import logging
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from . import filters
from .catalog_store import cached_key_index, file_signature, mapped_table
from .exceptions import IndexNotBuiltError

logger = logging.getLogger(__name__)

#: Scope value for an identity that holds within one podcast only.
SHOW_SCOPE = "show"

#: Scopes whose cross-show identity was corroborated by evidence (voice, or
#: text) rather than resting on an exact name match. A dataset may also use
#: ``"name"``: one full name, treated as one person everywhere it occurs,
#: without independent corroboration.
CORROBORATED_SCOPES = frozenset({"cross_show", "cross_show_text"})


@dataclass
class Person:
    """
    One person, as the dataset's person layer records them.

    ``roles`` counts appearances by role, so a person who hosted 40 episodes of
    one show and guested on 3 of another reads ``{"host": 40, "guest": 3}``.
    """

    person_id: str
    name: str
    scope: Optional[str] = None
    variants: List[str] = field(default_factory=list)
    n_episodes: int = 0
    n_podcasts: int = 0
    seconds: Optional[float] = None
    roles: Dict[str, int] = field(default_factory=dict)
    podcast_ids: List[str] = field(default_factory=list)
    extra: Optional[Dict[str, Any]] = field(default=None, repr=False)

    @property
    def is_show_scoped(self) -> bool:
        """Whether this identity is only known to hold within one podcast."""
        return self.scope == SHOW_SCOPE

    @property
    def is_corroborated(self) -> bool:
        """Whether a cross-show identity rests on evidence beyond the name."""
        return self.scope in CORROBORATED_SCOPES

    def get(self, name: str, default: Any = None) -> Any:
        """A field or an extra column by name, or *default*."""
        if name in self.__dataclass_fields__:
            return getattr(self, name)
        return (self.extra or {}).get(name, default)


def _require(cond: bool, name: str, hint: str) -> None:
    if not cond:
        raise IndexNotBuiltError(f"This dataset has no {name}. {hint}")


class PersonMixin:
    """Speaker and person lookups. Mixed into ``ParquetBackend``."""

    # -- tables --------------------------------------------------------------

    def _layer_table(self, name: str) -> pa.Table:
        """Memory-mapped table for optional catalog *name*."""
        cache = self._person_tables
        table = cache.get(name)
        if table is None:
            from . import schema
            _require(self.has_layer(name), schema.catalog_file(name),
                     schema.catalog_hint(name))
            path = self.metadata_path(name)
            table = mapped_table(path, self._cache_dir, name)
            for col in _REQUIRED[name]:
                if col not in table.column_names:
                    raise ValueError(
                        f"{schema.catalog_file(name)} has no {col!r} column; "
                        f"it needs {', '.join(_REQUIRED[name])}. See "
                        "docs/custom-datasets.md.")
            cache[name] = table
        return table

    def _layer_index(self, name: str, column: str):
        """A KeyIndex over *column* of layer *name*, cached between sessions."""
        key = (name, column)
        index = self._person_indexes.get(key)
        if index is None:
            table = self._layer_table(name)
            stamp = file_signature(self.metadata_path(name))
            index = cached_key_index(table.column(column), self._cache_dir,
                                     f"{name}_{column}_index", stamp)
            self._person_indexes[key] = index
        return index

    def speakers_table(self) -> pa.Table:
        """The speaker table, memory-mapped."""
        return self._layer_table("speakers")

    def persons_table(self) -> Optional[pa.Table]:
        """The person table, or None if the dataset has none."""
        if not self.has_layer("persons"):
            return None
        return self._layer_table("persons")

    def appearances_table(self) -> pa.Table:
        """
        One row per person per episode.

        Read from ``appearances.parquet`` when the dataset has it; otherwise
        derived once from the speaker table by grouping on episode and person,
        summing ``sec`` and taking the commonest role.
        """
        if self.has_layer("appearances"):
            return self._layer_table("appearances")
        derived = self._person_tables.get("_derived_appearances")
        if derived is None:
            derived = _derive_appearances(self.speakers_table())
            self._person_tables["_derived_appearances"] = derived
        return derived

    # -- rows ----------------------------------------------------------------

    def speakers_for_episode(self, episode_id: str) -> List[Dict[str, Any]]:
        """The speaker rows of one episode, in label order."""
        rows = self._layer_index("speakers", "episode_id").rows_for(episode_id)
        if not len(rows):
            return []
        out = self.speakers_table().take(pa.array(rows)).to_pylist()
        return sorted(out, key=lambda r: str(r.get("label")))

    def speakers_view(self, *, columns: Optional[List[str]] = None,
                      podcast_ids: Optional[Iterable[str]] = None,
                      episode_ids: Optional[Iterable[str]] = None,
                      person_ids: Optional[Iterable[str]] = None,
                      where: Optional[Dict[str, Any]] = None) -> pa.Table:
        """Speaker rows matching the arguments, as Arrow."""
        return self._layer_view(self.speakers_table(), "speakers", columns,
                                podcast_ids, episode_ids, person_ids, where)

    def appearances_view(self, *, columns: Optional[List[str]] = None,
                         podcast_ids: Optional[Iterable[str]] = None,
                         episode_ids: Optional[Iterable[str]] = None,
                         person_ids: Optional[Iterable[str]] = None,
                         where: Optional[Dict[str, Any]] = None) -> pa.Table:
        """Appearance rows matching the arguments, as Arrow."""
        return self._layer_view(self.appearances_table(), "appearances",
                                columns, podcast_ids, episode_ids, person_ids,
                                where)

    def persons_view(self, *, columns: Optional[List[str]] = None,
                     person_ids: Optional[Iterable[str]] = None,
                     where: Optional[Dict[str, Any]] = None) -> pa.Table:
        """Person rows matching the arguments, as Arrow."""
        table = self.persons_table()
        _require(table is not None, "metadata/persons.parquet",
                 "See docs/custom-datasets.md for the format.")
        return self._layer_view(table, "persons", columns, None, None,
                                person_ids, where)

    def _layer_view(self, table: pa.Table, what: str, columns, podcast_ids,
                    episode_ids, person_ids, where) -> pa.Table:
        mask = np.ones(table.num_rows, dtype=bool)
        view_pids = None
        if self._restrict is not None and "podcast_id" in table.column_names:
            view_pids = set(self._restrict)
        if podcast_ids is not None:
            wanted = set(podcast_ids)
            view_pids = wanted if view_pids is None else view_pids & wanted
        if view_pids is not None:
            mask &= filters.column_mask(table.column("podcast_id"),
                                        list(view_pids))
        if episode_ids is not None:
            mask &= filters.column_mask(table.column("episode_id"),
                                        list(episode_ids))
        if person_ids is not None:
            mask &= filters.column_mask(table.column("person_id"),
                                        list(person_ids))
        if where:
            mask &= filters.table_mask(table, where, what)
        out = table.filter(pa.array(mask))
        if columns is not None:
            cols = list(dict.fromkeys(columns))
            filters.check_columns({c: None for c in cols}, out.column_names,
                                  what)
            out = out.select(cols)
        return out

    # -- people ---------------------------------------------------------------

    def get_person(self, person_id: str) -> Person:
        """
        Everything the person layer knows about *person_id*.

        Raises:
            NotFoundError: if no appearance or person row has that id.
        """
        from .exceptions import NotFoundError

        prow: Dict[str, Any] = {}
        persons = self.persons_table()
        if persons is not None:
            r = self._layer_index("persons", "person_id").get(person_id)
            if r is not None:
                prow = persons.slice(r, 1).to_pylist()[0]

        apps = self._appearances_of([person_id])
        if not prow and apps.num_rows == 0:
            raise NotFoundError(f"No person with id {person_id!r}")

        roles = Counter(r for r in apps.column("role").to_pylist()
                        if r is not None) if "role" in apps.column_names \
            else Counter()
        pids = list(dict.fromkeys(apps.column("podcast_id").to_pylist()))
        seconds = None
        if "sec" in apps.column_names and apps.num_rows:
            seconds = float(pc.sum(apps.column("sec")).as_py() or 0.0)

        name = prow.get("name") or self._name_from_speakers(person_id) \
            or person_id
        scope = prow.get("scope")
        if scope == SHOW_SCOPE and len(pids) > 1:
            logger.warning(
                "Person %r has scope 'show' but appears on %d podcasts. A "
                "show-scoped identity should be confined to one podcast; the "
                "dataset's person table and appearances disagree.",
                person_id, len(pids))
        known = {"person_id", "name", "scope", "variants"}
        extra = {k: v for k, v in prow.items() if k not in known} or None
        return Person(
            person_id=person_id, name=str(name), scope=scope,
            variants=list(prow.get("variants") or []),
            n_episodes=len(set(apps.column("episode_id").to_pylist())),
            n_podcasts=len(pids), seconds=seconds, roles=dict(roles),
            podcast_ids=pids, extra=extra)

    def _appearances_of(self, person_ids: List[str]) -> pa.Table:
        table = self.appearances_table()
        if self.has_layer("appearances"):
            index = self._layer_index("appearances", "person_id")
        else:
            index = self._derived_person_index()
        rows = np.concatenate([index.rows_for(p) for p in person_ids]) \
            if person_ids else np.array([], dtype=np.int64)
        return table.take(pa.array(np.sort(rows).astype(np.int64)))

    def _derived_person_index(self):
        index = self._person_indexes.get(("_derived", "person_id"))
        if index is None:
            from .catalog_store import KeyIndex
            index = KeyIndex.build(self.appearances_table().column("person_id"))
            self._person_indexes[("_derived", "person_id")] = index
        return index

    def _name_from_speakers(self, person_id: str) -> Optional[str]:
        table = self.speakers_table()
        if "name" not in table.column_names:
            return None
        rows = self._layer_index("speakers", "person_id").rows_for(person_id)
        names = [n for n in table.column("name").take(
            pa.array(rows[:200])).to_pylist() if n]
        return Counter(names).most_common(1)[0][0] if names else None

    def search_persons(self, name: str, *, exact: bool = False,
                       limit: Optional[int] = 100) -> List[Person]:
        """
        People whose name matches *name*.

        Matches ``name``, ``name_normalized`` and ``variants`` in the person
        table when there is one, otherwise the ``name`` column of the speaker
        table. Case-insensitive; a substring unless *exact*. Most episodes
        first.
        """
        key = name.lower().strip()
        persons = self.persons_table()
        if persons is not None:
            mask = np.zeros(persons.num_rows, dtype=bool)
            for col in ("name", "name_normalized"):
                if col in persons.column_names:
                    lowered = pc.utf8_lower(persons.column(col))
                    spec = key if exact else {"contains": key}
                    mask |= filters.column_mask(lowered, spec)
            if "variants" in persons.column_names:
                variants = persons.column("variants")
                if exact:
                    flat = pc.utf8_lower(pc.list_flatten(variants))
                    parents = pc.list_parent_indices(variants).to_numpy()
                    hit = filters.column_mask(flat, key)
                    mask[parents[hit]] = True
                else:
                    mask |= filters.column_mask(variants, {"contains": key})
            ids = persons.column("person_id").filter(pa.array(mask)).to_pylist()
        else:
            table = self.speakers_table()
            _require("name" in table.column_names,
                     "person names", "Neither metadata/persons.parquet nor a "
                     "name column in metadata/speakers.parquet is present.")
            lowered = pc.utf8_lower(table.column("name"))
            mask = filters.column_mask(lowered, key if exact
                                       else {"contains": key})
            mask &= filters.column_mask(table.column("person_id"),
                                        {"is_null": False})
            ids = list(dict.fromkeys(
                table.column("person_id").filter(pa.array(mask)).to_pylist()))
        people = [self.get_person(p) for p in dict.fromkeys(ids) if p]
        people.sort(key=lambda p: -p.n_episodes)
        return people if limit is None else people[:limit]

    def person_turn_targets(self, person_ids: Iterable[str]) -> pa.Table:
        """
        Where a set of people spoke: ``(podcast_id, episode_id, label,
        person_id)`` rows from the speaker table.
        """
        person_ids = list(dict.fromkeys(person_ids))
        index = self._layer_index("speakers", "person_id")
        rows = np.concatenate([index.rows_for(p) for p in person_ids]) \
            if person_ids else np.array([], dtype=np.int64)
        table = self.speakers_table().select(
            ["podcast_id", "episode_id", "label", "person_id"])
        return table.take(pa.array(np.sort(rows).astype(np.int64)))

    def show_scoped_person_ids(self) -> set:
        """Ids whose identity holds within one podcast only."""
        return self.person_ids_with_scope([SHOW_SCOPE])

    def person_ids_with_scope(self, scopes: Iterable[str]) -> set:
        """Ids whose ``scope`` is one of *scopes* (empty without a scope column)."""
        persons = self.persons_table()
        if persons is None or "scope" not in persons.column_names:
            return set()
        mask = filters.column_mask(persons.column("scope"), list(scopes))
        return set(persons.column("person_id").filter(
            pa.array(mask)).to_pylist())

    # -- embeddings -------------------------------------------------------------

    def speaker_embeddings(self, *, person_ids: Optional[Iterable[str]] = None,
                           episode_ids: Optional[Iterable[str]] = None,
                           podcast_ids: Optional[Iterable[str]] = None,
                           normalize: bool = False):
        """
        Voice embeddings as ``(keys, matrix)``.

        ``keys`` is a DataFrame with one row per embedding (episode, label,
        person and anything else the file carries); ``matrix`` is a float32
        numpy array with one row per key. The filters are pushed into the
        Parquet scan, so asking for one person's voices does not read every
        voice in the corpus.

        Args:
            normalize: Scale each row to unit length, for cosine similarity.
        """
        import pyarrow.dataset as pads
        from . import schema

        _require(self.has_layer("speaker_embeddings"),
                 schema.catalog_file("speaker_embeddings"),
                 schema.catalog_hint("speaker_embeddings"))
        path = self.metadata_path("speaker_embeddings")
        dset = pads.dataset(path, format="parquet")
        expr = None
        for col, values in (("person_id", person_ids),
                            ("episode_id", episode_ids),
                            ("podcast_id", podcast_ids)):
            if values is not None:
                e = pads.field(col).isin(pa.array(list(values), pa.string()))
                expr = e if expr is None else expr & e
        table = dset.to_table(filter=expr)
        return _split_embeddings(table, normalize)

    # -- validation -------------------------------------------------------------

    def person_layer_problems(self) -> List[str]:
        """
        Inconsistencies in the person layer, as sentences. Empty when clean.

        The same checks ``scripts/validate_layout.py`` runs, minus the ones
        that need the turns tree.
        """
        problems: List[str] = []
        persons = self.persons_table()
        known_ids = None
        if persons is not None:
            ids = persons.column("person_id")
            n_unique = pc.count_distinct(ids).as_py()
            if n_unique != persons.num_rows - ids.null_count:
                problems.append(
                    f"persons.parquet has {persons.num_rows - ids.null_count:,} "
                    f"person_ids but only {n_unique:,} distinct ones")
            known_ids = set(ids.to_pylist())
        for name in ("speakers", "appearances", "person_shows"):
            if not self.has_layer(name):
                continue
            table = self._layer_table(name)
            ids = set(table.column("person_id").drop_null().to_pylist())
            if known_ids is not None:
                missing = ids - known_ids
                if missing:
                    sample = ", ".join(repr(m) for m in sorted(missing)[:5])
                    problems.append(
                        f"{name}.parquet has {len(missing):,} person_id(s) not "
                        f"in persons.parquet, e.g. {sample}")
        if persons is not None and "scope" in persons.column_names:
            scoped = self.show_scoped_person_ids()
            apps = self.appearances_table()
            sub = apps.filter(pa.array(filters.column_mask(
                apps.column("person_id"), list(scoped)))) if scoped else None
            if sub is not None and sub.num_rows:
                per = sub.group_by("person_id").aggregate(
                    [("podcast_id", "count_distinct")])
                multi = per.filter(pc.greater(
                    per.column("podcast_id_count_distinct"), 1))
                if multi.num_rows:
                    sample = ", ".join(repr(x) for x in
                                       multi.column("person_id").to_pylist()[:5])
                    problems.append(
                        f"{multi.num_rows:,} person(s) with scope 'show' appear "
                        f"on more than one podcast, e.g. {sample}")
        return problems


#: Columns each optional catalog must have.
_REQUIRED = {
    "speakers": ("episode_id", "podcast_id", "label", "person_id", "role"),
    "persons": ("person_id", "name"),
    "appearances": ("episode_id", "podcast_id", "person_id", "role"),
    "person_shows": ("person_id", "podcast_id"),
    "speaker_embeddings": ("episode_id", "label", "embedding"),
}


def _derive_appearances(speakers: pa.Table) -> pa.Table:
    """One row per (episode, person) from the speaker table."""
    attributed = speakers.filter(pc.is_valid(speakers.column("person_id")))
    keys = ["episode_id", "podcast_id", "person_id"]
    aggs = [("label", "count")]
    if "sec" in attributed.column_names:
        aggs.append(("sec", "sum"))
    grouped = attributed.group_by(keys).aggregate(aggs)
    grouped = grouped.rename_columns(
        [{"label_count": "n_labels", "sec_sum": "sec"}.get(c, c)
         for c in grouped.column_names])

    # The role of an appearance is the role of its longest-speaking label, or
    # of its first label where seconds are not recorded.
    order_cols = [("episode_id", "ascending"), ("person_id", "ascending")]
    if "sec" in attributed.column_names:
        order_cols.append(("sec", "descending"))
    ordered = attributed.select(keys + ["role"]).take(
        pc.sort_indices(attributed, sort_keys=order_cols))
    first_role = ordered.group_by(keys, use_threads=False).aggregate(
        [("role", "first")]).rename_columns(keys + ["role"])
    return grouped.join(first_role, keys)


def _split_embeddings(table: pa.Table, normalize: bool):
    """Split an embeddings table into a keys DataFrame and a float32 matrix."""
    col = table.column("embedding")
    keys = table.drop_columns(["embedding"]).to_pandas()
    if table.num_rows == 0:
        return keys, np.zeros((0, 0), dtype=np.float32)
    arr = col.combine_chunks() if col.num_chunks != 1 else col.chunk(0)
    if pa.types.is_fixed_size_list(arr.type):
        dim = arr.type.list_size
        values = arr.flatten()
    else:
        lengths = pc.list_value_length(arr).to_numpy(zero_copy_only=False)
        if len(set(lengths.tolist())) != 1:
            raise ValueError(
                "speaker_embeddings.embedding rows differ in length "
                f"({sorted(set(lengths.tolist()))[:5]}); every embedding must "
                "have the same dimension.")
        dim = int(lengths[0])
        values = pc.list_flatten(arr)
    matrix = values.to_numpy(zero_copy_only=False).astype(
        np.float32, copy=False).reshape(-1, dim)
    if normalize:
        norms = np.linalg.norm(matrix, axis=1, keepdims=True)
        matrix = matrix / np.where(norms == 0, 1, norms)
    return keys, matrix
