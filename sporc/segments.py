"""
Segments of a transcript, and transcripts with some kinds of segment left out.

Some datasets label each turn with the kind of audio it comes from, in a
``block_kind`` column on ``turns/text``: the conversation itself, a show's
recorded intro, an advert, a stretch where the recogniser looped. SPoRC does
not. This module reads those labels; it does not produce them.

A segment is a run of consecutive turns by one speaker with one kind. That is
the unit the labels are assigned to, since a labeller types a diarized
speaker's stretch as a whole and every turn in it gets the stretch's kind.

Leaving segments out changes what later numbers mean. Dropping intros and
adverts shortens some speakers' airtime and removes others from an episode
altogether, when the only time they spoke was in an advert. So a
:class:`FilteredTranscript` keeps a record of what it dropped, and
:func:`filter_segments` puts the same record on a DataFrame's ``attrs``.

Turns can also be unlabelled: the dataset has no ``block_kind`` column, or the
labeller left the turn out. Unlabelled is not content. The ``unlabeled``
argument says what to do with such turns, and the record counts them
separately.
"""

from dataclasses import dataclass
from typing import (Any, Dict, Iterable, List, Optional, Sequence, Tuple,
                    Union)

from .constants import NON_CONTENT_BLOCK_KINDS, PLACEHOLDER_SPEAKERS
from .turn import Turn

#: The kinds the health-podcasts labeller writes, with what each covers. A
#: dataset may use other values; sporc keeps and filters them like these. A
#: dataset that ships labels can describe its own in the manifest's
#: ``segments`` block, which ``SPORCDataset.segment_typology`` returns.
SEGMENT_KINDS: Dict[str, str] = {
    "content": "the conversation itself",
    "show_intro": "material that recurs across a show's episodes, near the "
                  "start of this one: a recorded introduction",
    "show_outro": "recurring material near the end of the episode",
    "inserted_ad": "recurring material elsewhere in the episode: adverts, "
                   "and also interviews a show re-released",
    "ad_read": "advertising confirmed by a second signal; includes political "
               "and public-service announcements",
    "asr_loop": "the recogniser repeating a phrase it got stuck on",
}

#: The ways to treat an unlabelled turn: keep it, drop it, or raise.
UNLABELED_POLICIES = ("keep", "drop", "error")

KindSet = Union[str, Iterable[str], None]


def speaker_key(turn: Turn) -> Optional[str]:
    """
    Who a turn is attributed to, for counting airtime.

    The turn's ``person_id`` where the dataset has one, else its inferred
    speaker name where that names someone, else its diarization label: the
    dominant one where the dataset records it (SPoRC 1.3 on), otherwise the
    first listed. None for a turn with no speaker at all.
    """
    if turn.person_id:
        return turn.person_id
    if turn.has_inferred_speaker:
        return turn.inferred_speaker_name
    return turn.dominant_speaker or turn.primary_speaker


@dataclass(frozen=True)
class Segment:
    """
    A run of consecutive turns by one speaker with one kind.

    ``kind`` is None for unlabelled turns. ``speaker`` is
    :func:`speaker_key` of the turns.
    """

    kind: Optional[str]
    speaker: Optional[str]
    turns: Tuple[Turn, ...]

    @property
    def start_time(self) -> float:
        return self.turns[0].start_time

    @property
    def end_time(self) -> float:
        return self.turns[-1].end_time

    @property
    def duration(self) -> float:
        """Seconds spoken: the sum of the turns' durations."""
        return sum(t.duration for t in self.turns)

    @property
    def text(self) -> str:
        return " ".join(t.text for t in self.turns)

    def __repr__(self) -> str:
        return (f"Segment({self.kind!r}, {self.speaker!r}, "
                f"{self.start_time:.1f}-{self.end_time:.1f}s, "
                f"{len(self.turns)} turns)")


def _kind(turn: Turn) -> Optional[str]:
    return turn.block_kind


def segments_of(turns: Sequence[Turn]) -> List[Segment]:
    """Group *turns*, in the order given, into :class:`Segment` runs."""
    out: List[Segment] = []
    run: List[Turn] = []
    key = None
    for t in turns:
        k = (_kind(t), speaker_key(t))
        if run and k != key:
            out.append(Segment(key[0], key[1], tuple(run)))
            run = []
        run.append(t)
        key = k
    if run:
        out.append(Segment(key[0], key[1], tuple(run)))
    return out


def _as_set(kinds: KindSet, name: str) -> Optional[frozenset]:
    if kinds is None:
        return None
    if isinstance(kinds, str):
        return frozenset([kinds])
    out = frozenset(kinds)
    if None in out:
        raise ValueError(
            f"{name} cannot contain None; say what to do with unlabelled "
            "turns with unlabeled='keep', 'drop' or 'error'")
    return out


def _selection(include: KindSet, exclude: KindSet, unlabeled: str):
    if unlabeled not in UNLABELED_POLICIES:
        raise ValueError(f"unlabeled must be one of {UNLABELED_POLICIES}, "
                         f"not {unlabeled!r}")
    inc = _as_set(include, "include")
    exc = _as_set(exclude, "exclude")
    if inc is not None and exc is not None:
        raise ValueError("give include or exclude, not both")
    return inc, exc


def _keeps(kind: Optional[str], inc, exc, unlabeled: str) -> bool:
    if kind is None:
        return unlabeled == "keep"
    if inc is not None:
        return kind in inc
    return exc is None or kind not in exc


class FilteredTranscript:
    """
    An episode's turns with some kinds of segment left out, and a record of
    what was left out.

    Made by :meth:`sporc.Episode.filtered_transcript`. Everything that reads
    the kept part (:attr:`turns`, :attr:`segments`, :meth:`text`) sits next to
    what describes the cut (:attr:`dropped_seconds`, :attr:`by_kind`,
    :attr:`speakers_removed`, :attr:`speakers_shortened`), so a filtered
    transcript cannot pass for a complete one.
    """

    def __init__(self, episode_id: str, all_turns: Sequence[Turn],
                 include: Optional[frozenset], exclude: Optional[frozenset],
                 unlabeled: str, labeled: bool):
        self.episode_id = episode_id
        self.include = include
        self.exclude = exclude
        self.unlabeled = unlabeled
        #: Whether the dataset labels segments at all. False on SPoRC, where
        #: every turn is unlabelled and nothing can be told apart.
        self.labeled = labeled
        self.all_segments = segments_of(all_turns)
        self.segments = [s for s in self.all_segments
                         if _keeps(s.kind, include, exclude, unlabeled)]
        self.dropped_segments = [s for s in self.all_segments
                                 if not _keeps(s.kind, include, exclude,
                                               unlabeled)]

    @property
    def turns(self) -> List[Turn]:
        """The kept turns, in episode order."""
        return [t for s in self.segments for t in s.turns]

    @property
    def dropped_turns(self) -> List[Turn]:
        return [t for s in self.dropped_segments for t in s.turns]

    def text(self, separator: str = "\n") -> str:
        """The kept turns' text, one turn per line by default."""
        return separator.join(t.text for t in self.turns)

    @property
    def is_filtered(self) -> bool:
        """Whether anything was left out."""
        return bool(self.dropped_segments)

    @property
    def kept_seconds(self) -> float:
        return sum(s.duration for s in self.segments)

    @property
    def dropped_seconds(self) -> float:
        return sum(s.duration for s in self.dropped_segments)

    @property
    def unlabeled_seconds(self) -> float:
        """Seconds in unlabelled turns, kept or not."""
        return sum(s.duration for s in self.all_segments if s.kind is None)

    @property
    def by_kind(self) -> Dict[Optional[str], Dict[str, Any]]:
        """
        Per kind: ``turns``, ``seconds`` and whether it was ``kept``. The key
        None stands for unlabelled turns.
        """
        out: Dict[Optional[str], Dict[str, Any]] = {}
        for s in self.all_segments:
            row = out.setdefault(s.kind, {
                "turns": 0, "seconds": 0.0,
                "kept": _keeps(s.kind, self.include, self.exclude,
                               self.unlabeled)})
            row["turns"] += len(s.turns)
            row["seconds"] += s.duration
        return out

    def _airtime(self, segments) -> Dict[Optional[str], float]:
        out: Dict[Optional[str], float] = {}
        for s in segments:
            out[s.speaker] = out.get(s.speaker, 0.0) + s.duration
        return out

    @property
    def speakers_removed(self) -> List[str]:
        """Speakers who spoke only in segments that were left out."""
        kept = self._airtime(self.segments)
        return sorted(k for k in self._airtime(self.dropped_segments)
                      if k is not None and k not in kept)

    @property
    def speakers_shortened(self) -> Dict[str, Tuple[float, float]]:
        """
        Speakers who lost some airtime but not all of it, as ``{speaker:
        (seconds before, seconds after)}``.
        """
        kept = self._airtime(self.segments)
        before = self._airtime(self.all_segments)
        return {k: (before[k], kept[k])
                for k in self._airtime(self.dropped_segments)
                if k is not None and k in kept}

    def summary(self) -> Dict[str, Any]:
        """The record of the cut as a plain dict."""
        return {
            "episode_id": self.episode_id,
            "labeled": self.labeled,
            "include": sorted(self.include) if self.include is not None
            else None,
            "exclude": sorted(self.exclude) if self.exclude is not None
            else None,
            "unlabeled": self.unlabeled,
            "kept_seconds": self.kept_seconds,
            "dropped_seconds": self.dropped_seconds,
            "unlabeled_seconds": self.unlabeled_seconds,
            "by_kind": self.by_kind,
            "speakers_removed": self.speakers_removed,
            "speakers_shortened": self.speakers_shortened,
        }

    def __len__(self) -> int:
        return sum(len(s.turns) for s in self.segments)

    def __repr__(self) -> str:
        if not self.labeled:
            note = "dataset has no segment labels"
        else:
            note = (f"dropped {len(self.dropped_turns)} turns, "
                    f"{self.dropped_seconds:.0f}s")
            if self.speakers_removed:
                note += f", {len(self.speakers_removed)} speakers removed"
        return (f"FilteredTranscript({self.episode_id!r}: {len(self)} turns "
                f"kept, {note})")


def filtered_transcript(episode_id: str, turns: Sequence[Turn], *,
                        include: KindSet = None,
                        exclude: KindSet = NON_CONTENT_BLOCK_KINDS,
                        unlabeled: str = "keep") -> FilteredTranscript:
    """Build a :class:`FilteredTranscript`; see
    :meth:`sporc.Episode.filtered_transcript`."""
    if include is not None and exclude is NON_CONTENT_BLOCK_KINDS:
        exclude = None
    inc, exc = _selection(include, exclude, unlabeled)
    labeled = any("block_kind" in (t.extra or {}) for t in turns)
    if unlabeled == "error":
        missing = sum(1 for t in turns if _kind(t) is None)
        if missing:
            why = ("the dataset has no block_kind column" if not labeled
                   else f"{missing} of its {len(turns)} turns have no kind")
            raise ValueError(f"episode {episode_id}: {why}")
    return FilteredTranscript(episode_id, turns, inc, exc, unlabeled, labeled)


def _frame_speaker_key(df):
    import pandas as pd

    key = pd.Series([None] * len(df), index=df.index, dtype=object)
    if "speaker" in df.columns:
        key = df["speaker"].map(
            lambda s: s[0] if s is not None and len(s) else None)
    if "dominant_speaker" in df.columns:
        dom = df["dominant_speaker"]
        key = key.where(dom.isna(), dom)
    if "inferred_speaker_name" in df.columns:
        name = df["inferred_speaker_name"]
        ok = name.notna() & ~name.isin(PLACEHOLDER_SPEAKERS)
        key = key.where(~ok, name)
    if "person_id" in df.columns:
        pid = df["person_id"]
        key = key.where(pid.isna(), pid)
    if not {"speaker", "dominant_speaker", "inferred_speaker_name",
            "person_id"} & set(df.columns):
        return None
    return key


def filter_segments(df, *, include: KindSet = None,
                    exclude: KindSet = NON_CONTENT_BLOCK_KINDS,
                    unlabeled: str = "keep", column: str = "block_kind"):
    """
    Leave kinds of segment out of a turns DataFrame and record what went.

    Takes a frame from :meth:`SPORCDataset.turns_frame` or
    :func:`iter_turns_frames`; it needs *column* (``block_kind``), and
    ``duration`` and ``episode_id`` for the record. Ask for those in
    ``columns=``. ``include``, ``exclude`` and ``unlabeled`` work as in
    :meth:`sporc.Episode.filtered_transcript`.

    The returned frame's ``attrs["segment_filter"]`` holds the record:
    turns and seconds per kind, with ``None`` for unlabelled turns, and, when
    the frame has a speaker column (``person_id``, ``inferred_speaker_name``
    or ``speaker``), how many speaker appearances in an episode were removed
    entirely and how many shortened.

    pandas drops ``attrs`` in some operations, ``merge`` and ``concat``
    among them. Read the record right after filtering, or keep it apart.

    Raises:
        ValueError: if the frame has no *column*. Either it was left out of
            ``columns=``, or the dataset has no segment labels (SPoRC has
            none).
    """
    import pandas as pd

    if include is not None and exclude is NON_CONTENT_BLOCK_KINDS:
        exclude = None
    inc, exc = _selection(include, exclude, unlabeled)
    if column not in df.columns:
        raise ValueError(
            f"the frame has no {column!r} column: ask for it in columns=, "
            "or, if the dataset has no segment labels (SPoRC has none), "
            "there is nothing to filter on")
    kind = df[column].astype(object).where(df[column].notna(), None)
    unl = kind.isna()
    if unlabeled == "error" and unl.any():
        raise ValueError(f"{int(unl.sum())} of {len(df)} turns have no "
                         f"{column}")
    if inc is not None:
        keep = kind.isin(inc)
    elif exc is not None:
        keep = ~kind.isin(exc)
    else:
        keep = pd.Series(True, index=df.index)
    keep = (keep & ~unl) if unlabeled == "drop" else (keep | unl)

    dur = df["duration"] if "duration" in df.columns else None
    by_kind: Dict[Optional[str], Dict[str, Any]] = {}
    for k, idx in kind.groupby(kind, sort=False, dropna=False).groups.items():
        name = None if pd.isna(k) else k
        by_kind[name] = {
            "turns": len(idx),
            "seconds": float(dur.loc[idx].sum()) if dur is not None else None,
            "kept": _keeps(name, inc, exc, unlabeled)}

    record: Dict[str, Any] = {
        "column": column,
        "include": sorted(inc) if inc is not None else None,
        "exclude": sorted(exc) if exc is not None else None,
        "unlabeled": unlabeled,
        "turns_kept": int(keep.sum()),
        "turns_dropped": int((~keep).sum()),
        "by_kind": by_kind,
    }
    key = _frame_speaker_key(df)
    if key is not None and dur is not None and "episode_id" in df.columns:
        frame = pd.DataFrame({"episode_id": df["episode_id"], "who": key,
                              "before": dur, "after": dur.where(keep, 0.0)})
        per = frame.dropna(subset=["who"]).groupby(
            ["episode_id", "who"], sort=False)[["before", "after"]].sum()
        lost = per["after"] < per["before"]
        record["appearances"] = int(len(per))
        record["appearances_removed"] = int((lost & (per["after"] == 0)).sum())
        record["appearances_shortened"] = int(
            (lost & (per["after"] > 0)).sum())
        record["seconds_dropped"] = float((per["before"] - per["after"]).sum())
    out = df[keep.to_numpy()].copy()
    out.attrs["segment_filter"] = record
    return out
