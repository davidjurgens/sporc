"""
Episode class for representing podcast episodes.
"""

from typing import (TYPE_CHECKING, List, Optional, Dict, Any, Callable,
                    Iterator, Tuple)
from dataclasses import dataclass, field
from datetime import datetime, timezone
from bisect import bisect_left, bisect_right
import hashlib
import json
from enum import Enum

from .turn import Turn
from .constants import GUEST_ROLES, HOST_ROLES, NON_CONTENT_BLOCK_KINDS
from .exceptions import NotFoundError

if TYPE_CHECKING:
    from .segments import FilteredTranscript, KindSet, Segment


class TimeRangeBehavior(Enum):
    """
    Enum for specifying behavior when selecting turns within a time range.

    - STRICT: Only include turns that are completely within the time range
    - INCLUDE_PARTIAL: Include turns that overlap with the time range (default)
    - INCLUDE_FULL_TURNS: Include complete turns even if they extend beyond the time range
    """
    STRICT = "strict"
    INCLUDE_PARTIAL = "include_partial"
    INCLUDE_FULL_TURNS = "include_full_turns"


class TurnWindow:
    """
    Represents a window of turns with metadata about the window.
    """

    def __init__(self, turns: List[Turn], window_index: int, start_index: int, end_index: int,
                 total_windows: int, overlap_size: int = 0):
        self.turns = turns
        self.window_index = window_index
        self.start_index = start_index
        self.end_index = end_index
        self.total_windows = total_windows
        self.overlap_size = overlap_size

    @property
    def size(self) -> int:
        """Get the number of turns in this window."""
        return len(self.turns)

    @property
    def is_first(self) -> bool:
        """Check if this is the first window."""
        return self.window_index == 0

    @property
    def is_last(self) -> bool:
        """Check if this is the last window."""
        return self.window_index == self.total_windows - 1

    @property
    def has_overlap(self) -> bool:
        """Check if this window has overlap with the previous window."""
        return self.overlap_size > 0

    @property
    def overlap_turns(self) -> List[Turn]:
        """Get the turns that overlap with the previous window (if any)."""
        if self.overlap_size > 0 and not self.is_first:
            return self.turns[:self.overlap_size]
        return []

    @property
    def new_turns(self) -> List[Turn]:
        """Get the turns that are new in this window (not overlapping)."""
        if self.overlap_size > 0 and not self.is_first:
            return self.turns[self.overlap_size:]
        return self.turns

    @property
    def time_range(self) -> Tuple[float, float]:
        """Get the time range covered by this window."""
        if not self.turns:
            return (0.0, 0.0)
        return (self.turns[0].start_time, self.turns[-1].end_time)

    @property
    def duration(self) -> float:
        """Get the total duration of this window."""
        if not self.turns:
            return 0.0
        return self.turns[-1].end_time - self.turns[0].start_time

    def get_speaker_distribution(self) -> Dict[str, int]:
        """Get the distribution of speakers in this window."""
        speaker_counts = {}
        for turn in self.turns:
            for speaker in turn.speaker:
                speaker_counts[speaker] = speaker_counts.get(speaker, 0) + 1
        return speaker_counts

    def get_role_distribution(self) -> Dict[str, int]:
        """Get the distribution of speaker roles in this window."""
        role_counts = {}
        for turn in self.turns:
            role = turn.inferred_speaker_role or "unknown"
            role_counts[role] = role_counts.get(role, 0) + 1
        return role_counts

    def get_text(self, separator: str = " ") -> str:
        """Get the combined text of all turns in this window."""
        return separator.join(turn.text for turn in self.turns)

    def to_dict(self) -> Dict[str, Any]:
        """Convert the window to a dictionary representation."""
        return {
            'window_index': self.window_index,
            'start_index': self.start_index,
            'end_index': self.end_index,
            'total_windows': self.total_windows,
            'overlap_size': self.overlap_size,
            'size': self.size,
            'is_first': self.is_first,
            'is_last': self.is_last,
            'has_overlap': self.has_overlap,
            'time_range': self.time_range,
            'duration': self.duration,
            'speaker_distribution': self.get_speaker_distribution(),
            'role_distribution': self.get_role_distribution(),
            'num_turns': len(self.turns),
            'num_overlap_turns': len(self.overlap_turns),
            'num_new_turns': len(self.new_turns),
        }

    def __str__(self) -> str:
        """String representation of the window."""
        return f"TurnWindow(index={self.window_index}, turns={self.size}, time={self.time_range[0]:.1f}-{self.time_range[1]:.1f}s)"

    def __repr__(self) -> str:
        """Detailed string representation of the window."""
        return (f"TurnWindow(turns={self.size}, window_index={self.window_index}, "
                f"start_index={self.start_index}, end_index={self.end_index}, "
                f"overlap_size={self.overlap_size})")


@dataclass
class Episode:
    """
    Represents a single podcast episode with metadata and conversation turns.
    """

    # Basic episode information
    title: str
    description: str
    mp3_url: str
    duration_seconds: float
    transcript: str

    # Podcast information
    podcast_title: str
    podcast_description: str
    rss_url: str

    # Categories
    category1: Optional[str] = None
    category2: Optional[str] = None
    category3: Optional[str] = None
    category4: Optional[str] = None
    category5: Optional[str] = None
    category6: Optional[str] = None
    category7: Optional[str] = None
    category8: Optional[str] = None
    category9: Optional[str] = None
    category10: Optional[str] = None

    # Host and guest information
    host_predicted_names: List[str] = field(default_factory=list)
    guest_predicted_names: List[str] = field(default_factory=list)
    neither_predicted_names: List[str] = field(default_factory=list)

    # Speaker information
    main_ep_speakers: List[str] = field(default_factory=list)
    host_speaker_labels: Dict[str, str] = field(default_factory=dict)
    guest_speaker_labels: Dict[str, str] = field(default_factory=dict)

    # Quality indicators
    overlap_prop_duration: float = 0.0
    overlap_prop_turn_count: float = 0.0
    avg_turn_duration: float = 0.0
    total_speaker_labels: int = 0

    # Metadata
    language: str = "en"
    explicit: bool = False
    image_url: Optional[str] = None
    episode_date_localized: Optional[int] = None
    oldest_episode_date: Optional[str] = None
    last_update: Optional[int] = None
    created_on: Optional[int] = None

    # Catalog and partition columns this class has no field for, by name:
    # topic labels, subscriber counts or quality flags in a derived corpus.
    # None when the dataset has nothing beyond the standard columns.
    extra: Optional[Dict[str, Any]] = field(default=None, repr=False)

    # Set from the catalog when the backend builds the episode. Absent on
    # hand-built objects, where the id properties derive them from the urls.
    _episode_id: Optional[str] = field(default=None, repr=False)
    _podcast_id: Optional[str] = field(default=None, repr=False)

    # Loaders for the optional person and word layers, set by the backend.
    _speaker_loader: Optional[Callable] = field(default=None, repr=False)
    _words_loader: Optional[Callable] = field(default=None, repr=False)

    # Internal data
    _turns: List[Turn] = field(default_factory=list, repr=False)
    _turns_loaded: bool = False
    _turn_loader: Optional[Callable] = field(default=None, repr=False)
    _has_turn_data: Optional[bool] = field(default=None, repr=False)
    _turn_data_check: Optional[Callable] = field(default=None, repr=False)

    def __post_init__(self):
        """Validate episode data after initialization."""
        if not self.title.strip():
            raise ValueError("Episode title cannot be empty")
        if self.duration_seconds < 0:
            raise ValueError("Duration cannot be negative")
        if not self.mp3_url.strip():
            raise ValueError("MP3 URL cannot be empty")

    @property
    def episode_id(self) -> str:
        """
        The corpus's id for this episode: ``md5(mp3_url)[:16]``.

        Prefer this over ``title`` as a key. Titles are not unique -- one
        podcast in the corpus has seven episodes all called "Daily
        Encouragement" -- so grouping or joining on title silently merges
        distinct episodes.

        Comes from the catalog when the backend built this object, and is
        derived from ``mp3_url`` otherwise. The two agree: the derivation
        reproduces the catalog's id for all 1,124,058 episodes.
        """
        if self._episode_id:
            return self._episode_id
        return hashlib.md5(self.mp3_url.encode("utf-8")).hexdigest()[:16]

    @property
    def podcast_id(self) -> str:
        """
        The id of the podcast this episode belongs to: ``md5(rss_url)[:12]``.

        The same value as :attr:`Podcast.podcast_id`, so episodes can be grouped
        by show without going back to the catalog. Prefer it over
        ``podcast_title``, which is not guaranteed unique.
        """
        if self._podcast_id:
            return self._podcast_id
        return hashlib.md5(self.rss_url.encode("utf-8")).hexdigest()[:12]

    @property
    def categories(self) -> List[str]:
        """Get all non-None categories for this episode."""
        categories = []
        for i in range(1, 11):
            category = getattr(self, f'category{i}')
            if category is not None:
                categories.append(category)
        return categories

    @property
    def primary_category(self) -> Optional[str]:
        """Get the primary category (category1)."""
        return self.category1

    @property
    def host_names(self) -> List[str]:
        """Get the list of predicted host names."""
        return self.host_predicted_names

    @property
    def guest_names(self) -> List[str]:
        """Get the list of predicted guest names."""
        return self.guest_predicted_names

    @property
    def num_hosts(self) -> int:
        """Get the number of unique hosts."""
        return len(self.host_names)

    @property
    def num_guests(self) -> int:
        """Get the number of unique guests."""
        return len(self.guest_names)

    @property
    def num_main_speakers(self) -> int:
        """Get the number of main speakers."""
        return len(self.main_ep_speakers)

    @property
    def duration_minutes(self) -> float:
        """Get episode duration in minutes."""
        return self.duration_seconds / 60.0

    @property
    def duration_hours(self) -> float:
        """Get episode duration in hours."""
        return self.duration_seconds / 3600.0

    @property
    def episode_datetime(self) -> Optional[datetime]:
        """
        Publication time, as a timezone-aware UTC datetime.

        Prefer this to :attr:`episode_date`, which is local-naive: it renders
        the same instant in whatever timezone the machine happens to be set to,
        so the calendar day it reports depends on where the code runs. About
        13.6% of episodes fall on a different day between ``Asia/Tokyo`` and
        ``America/Detroit``, which is enough to move counts in a daily
        time series.

        The underlying field is a millisecond Unix epoch stored as a string.
        Despite its name, ``episode_date_localized`` is byte-for-byte the same
        value as the catalog's ``episode_date`` -- neither is more localized
        than the other, and both are UTC.
        """
        ms = self._episode_date_ms()
        if ms is None:
            return None
        try:
            return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
        except (ValueError, OSError, OverflowError):
            return None

    def _episode_date_ms(self) -> Optional[float]:
        """The raw publication timestamp in milliseconds, or None."""
        raw = self.episode_date_localized
        if raw is None:
            return None
        if isinstance(raw, str):
            try:
                return float(raw) if raw else None
            except (ValueError, TypeError):
                return None
        try:
            return float(raw)
        except (ValueError, TypeError):
            return None

    @property
    def episode_date(self) -> Optional[datetime]:
        """
        Publication time as a **local-naive** datetime.

        Kept as it was, but note what it does: it converts the epoch with
        ``datetime.fromtimestamp`` and no timezone, so the result is rendered in
        the machine's local zone and carries no ``tzinfo`` to say so. Two
        machines in different timezones report different calendar days for the
        same episode. Use :attr:`episode_datetime` unless you specifically want
        local time.
        """
        if self.episode_date_localized is None:
            return None

        try:
            # Handle case where episode_date_localized might be a string
            if isinstance(self.episode_date_localized, str):
                # Try to convert string to int/float
                try:
                    timestamp = float(self.episode_date_localized) if self.episode_date_localized else None
                except (ValueError, TypeError):
                    # If conversion fails, return None
                    return None
            else:
                timestamp = self.episode_date_localized

            # If timestamp is None, return None
            if timestamp is None:
                return None

            # Convert from milliseconds to seconds and create datetime
            return datetime.fromtimestamp(timestamp / 1000)
        except (ValueError, TypeError, OSError):
            # Handle any other conversion errors
            return None

    @property
    def is_long_form(self) -> bool:
        """Check if this is a long-form episode (>30 minutes)."""
        return self.duration_minutes > 30

    @property
    def is_short_form(self) -> bool:
        """Check if this is a short-form episode (<10 minutes)."""
        return self.duration_minutes < 10

    @property
    def has_guests(self) -> bool:
        """Check if this episode has guests."""
        return len(self.guest_names) > 0

    @property
    def is_solo(self) -> bool:
        """Check if this is a solo episode (single host, no guests)."""
        return self.num_hosts == 1 and self.num_guests == 0

    @property
    def is_interview(self) -> bool:
        """Check if this is an interview episode (host + guest)."""
        return self.num_hosts >= 1 and self.num_guests >= 1

    @property
    def is_panel(self) -> bool:
        """Check if this is a panel episode (multiple hosts/guests)."""
        return (self.num_hosts + self.num_guests) > 2

    def get_turns_by_time_range(self, start_time: float, end_time: float,
                               behavior: TimeRangeBehavior = TimeRangeBehavior.INCLUDE_PARTIAL) -> List[Turn]:
        """
        Get all turns that fall within a specific time range.

        Args:
            start_time: Start time in seconds
            end_time: End time in seconds
            behavior: How to handle turns that are partially within the time range
                - STRICT: Only include turns that are completely within the time range
                - INCLUDE_PARTIAL: Include turns that overlap with the time range (default)
                - INCLUDE_FULL_TURNS: Include complete turns even if they extend beyond the time range

        Returns:
            List of Turn objects within the time range according to the specified behavior
        """
        self._ensure_turns_loaded()
        if not self._turns_loaded:
            raise RuntimeError(
                "Turns not loaded. Episodes from SPORCDataset load turns on "
                "demand; this episode has no turn loader attached."
            )

        if start_time < 0:
            start_time = 0
        if end_time > self.duration_seconds:
            end_time = self.duration_seconds

        if behavior == TimeRangeBehavior.STRICT:
            # Only include turns that are completely within the time range
            return [
                turn for turn in self._turns
                if turn.start_time >= start_time and turn.end_time <= end_time
            ]
        elif behavior == TimeRangeBehavior.INCLUDE_PARTIAL:
            # Include turns that overlap with the time range
            return [
                turn for turn in self._turns
                if turn.start_time < end_time and turn.end_time > start_time
            ]
        elif behavior == TimeRangeBehavior.INCLUDE_FULL_TURNS:
            # Include complete turns even if they extend beyond the time range
            # Find turns that start before the end time and end after the start time
            return [
                turn for turn in self._turns
                if turn.start_time < end_time and turn.end_time > start_time
            ]
        else:
            raise ValueError(f"Unknown behavior: {behavior}")

    def get_turns_by_time_range_with_trimming(self, start_time: float, end_time: float,
                                             behavior: TimeRangeBehavior = TimeRangeBehavior.INCLUDE_PARTIAL) -> List[Dict[str, Any]]:
        """
        Get turns within a time range with optional text trimming.

        This method returns turns with additional metadata about how the text
        was trimmed to fit within the specified time range.

        Args:
            start_time: Start time in seconds
            end_time: End time in seconds
            behavior: How to handle turns that are partially within the time range
                - STRICT: Only include turns that are completely within the time range
                - INCLUDE_PARTIAL: Include turns that overlap with the time range (default)
                - INCLUDE_FULL_TURNS: Include complete turns even if they extend beyond the time range

        Returns:
            List of dictionaries containing turn data with trimming information:
            {
                'turn': Turn object,
                'trimmed_text': str,  # Text trimmed to time range (if applicable)
                'original_text': str,  # Original turn text
                'trimmed_start': float,  # Start time within the turn (if trimmed)
                'trimmed_end': float,    # End time within the turn (if trimmed)
                'was_trimmed': bool      # Whether the text was trimmed
            }
        """
        self._ensure_turns_loaded()
        if not self._turns_loaded:
            raise RuntimeError(
                "Turns not loaded. Episodes from SPORCDataset load turns on "
                "demand; this episode has no turn loader attached."
            )

        if start_time < 0:
            start_time = 0
        if end_time > self.duration_seconds:
            end_time = self.duration_seconds

        turns = self.get_turns_by_time_range(start_time, end_time, behavior)
        result = []

        for turn in turns:
            turn_data = {
                'turn': turn,
                'trimmed_text': turn.text,
                'original_text': turn.text,
                'trimmed_start': turn.start_time,
                'trimmed_end': turn.end_time,
                'was_trimmed': False
            }

            # For STRICT behavior, we might want to trim text to the exact time range
            if behavior == TimeRangeBehavior.STRICT:
                # The turn should be completely within the range, so no trimming needed
                pass
            elif behavior == TimeRangeBehavior.INCLUDE_PARTIAL:
                # For partial inclusion, we could trim text to the time range
                # This is a simplified approach - in practice, you might want more sophisticated text trimming
                if turn.start_time < start_time or turn.end_time > end_time:
                    turn_data['was_trimmed'] = True
                    turn_data['trimmed_start'] = max(turn.start_time, start_time)
                    turn_data['trimmed_end'] = min(turn.end_time, end_time)
                    # Note: Actual text trimming would require word-level timing data
                    # This is a placeholder for the concept
            elif behavior == TimeRangeBehavior.INCLUDE_FULL_TURNS:
                # Include the full turn, no trimming
                pass

            result.append(turn_data)

        return result

    def get_turns_by_speaker(self, speaker_name: str) -> List[Turn]:
        """
        Get all turns by a specific speaker.

        Args:
            speaker_name: Speaker label (e.g., "SPEAKER_00") or inferred name

        Returns:
            List of Turn objects by the specified speaker
        """
        self._ensure_turns_loaded()
        if not self._turns_loaded:
            raise RuntimeError(
                "Turns not loaded. Episodes from SPORCDataset load turns on "
                "demand; this episode has no turn loader attached."
            )

        return [
            turn for turn in self._turns
            if (speaker_name in turn.speaker or
                turn.inferred_speaker_name == speaker_name)
        ]

    def get_turns_by_min_length(self, min_length: int) -> List[Turn]:
        """
        Get all turns with at least the specified number of words.

        Args:
            min_length: Minimum number of words required

        Returns:
            List of Turn objects with at least min_length words
        """
        self._ensure_turns_loaded()
        if not self._turns_loaded:
            raise RuntimeError(
                "Turns not loaded. Episodes from SPORCDataset load turns on "
                "demand; this episode has no turn loader attached."
            )

        return [turn for turn in self._turns if turn.word_count >= min_length]

    def get_turns_by_role(self, role: str) -> List[Turn]:
        """
        Get all turns by speakers with a specific role.

        Args:
            role: Speaker role ("host", "guest", etc.)

        Returns:
            List of Turn objects by speakers with the specified role
        """
        self._ensure_turns_loaded()
        if not self._turns_loaded:
            raise RuntimeError(
                "Turns not loaded. Episodes from SPORCDataset load turns on "
                "demand; this episode has no turn loader attached."
            )

        return [
            turn for turn in self._turns
            if turn.inferred_speaker_role == role
        ]

    def get_host_turns(self) -> List[Turn]:
        """
        Turns by hosts, co-hosts included.

        Every role in :data:`sporc.constants.HOST_ROLES` counts. Use
        ``get_turns_by_role("host")`` for the exact string only.
        """
        self._require_turns()
        return [t for t in self._turns if t.inferred_speaker_role in HOST_ROLES]

    def get_guest_turns(self) -> List[Turn]:
        """Turns by guests."""
        self._require_turns()
        return [t for t in self._turns
                if t.inferred_speaker_role in GUEST_ROLES]

    def content_turns(self, exclude_block_kinds=NON_CONTENT_BLOCK_KINDS
                      ) -> List[Turn]:
        """
        Turns that are part of the conversation.

        Drops turns whose ``block_kind`` is in *exclude_block_kinds*: by
        default recorded intros and outros and ASR loops. ``inserted_ad`` is
        kept unless you add it, because the label also covers interviews a
        show re-released; see :data:`sporc.constants.NON_CONTENT_BLOCK_KINDS`.
        On a dataset without a ``block_kind`` column every turn is kept, since
        nothing marks any of them as something else.
        """
        self._require_turns()
        excluded = frozenset(exclude_block_kinds)
        return [t for t in self._turns if t.block_kind not in excluded]

    def segments(self) -> List["Segment"]:
        """
        The episode's turns grouped into segments: runs of consecutive turns
        by one speaker with one ``block_kind``. On a dataset without segment
        labels every segment's kind is None. See :mod:`sporc.segments`.
        """
        from .segments import segments_of

        self._require_turns()
        return segments_of(self._turns)

    def filtered_transcript(self, include: "KindSet" = None,
                            exclude: "KindSet" = NON_CONTENT_BLOCK_KINDS,
                            unlabeled: str = "keep") -> "FilteredTranscript":
        """
        The transcript with some kinds of segment left out, and a record of
        what was left out.

        Args:
            include: Keep only these kinds, e.g. ``"content"``. Replaces
                *exclude*.
            exclude: Leave out these kinds. By default recorded intros and
                outros and ASR loops, as :meth:`content_turns` does; add
                ``"inserted_ad"`` and ``"ad_read"`` to drop adverts too.
            unlabeled: What to do with turns that have no kind: ``"keep"``
                them (the default), ``"drop"`` them, or raise (``"error"``).
                Every turn is unlabelled on a dataset without segment labels,
                SPoRC included.

        Returns:
            A :class:`sporc.segments.FilteredTranscript`. Its ``turns``,
            ``segments`` and ``text()`` give the kept part; ``dropped_seconds``,
            ``by_kind``, ``speakers_removed`` and ``speakers_shortened`` say
            what the cut took, and ``labeled`` says whether there was anything
            to cut by.
        """
        from .segments import filtered_transcript

        self._require_turns()
        return filtered_transcript(self.episode_id, self._turns,
                                   include=include, exclude=exclude,
                                   unlabeled=unlabeled)

    def get(self, name: str, default: Any = None) -> Any:
        """A field or an extra column by name, or *default*."""
        if name in self.__dataclass_fields__ and not name.startswith("_"):
            return getattr(self, name)
        return (self.extra or {}).get(name, default)

    @property
    def speakers(self) -> List[Dict[str, Any]]:
        """
        One row per diarized speaker in this episode, from ``speakers.parquet``.

        Each row has at least ``label``, ``person_id`` and ``role``, plus
        whatever else the dataset records (seconds spoken, a display name).
        Empty when the dataset has no speaker table; SPoRC does not ship one.
        """
        if self._speaker_loader is None:
            return []
        return self._speaker_loader()

    def words_frame(self):
        """
        Word-level timings for this episode as a DataFrame, if the dataset has
        a words tree (``turns/words``). None otherwise.
        """
        if self._words_loader is None:
            return None
        return self._words_loader()

    def sliding_window(self, window_size: int, overlap: int = 0,
                      start_index: Optional[int] = None, end_index: Optional[int] = None) -> Iterator[TurnWindow]:
        """
        Create a sliding window iterator over turns.

        Args:
            window_size: Number of turns in each window
            overlap: Number of turns to overlap between consecutive windows
            start_index: Starting turn index (default: 0)
            end_index: Ending turn index (default: last turn)

        Yields:
            TurnWindow objects containing the turns for each window

        Raises:
            RuntimeError: If turns are not loaded
            ValueError: If window_size is less than or equal to overlap
        """
        self._ensure_turns_loaded()
        if not self._turns_loaded:
            raise RuntimeError(
                "Turns not loaded. Episodes from SPORCDataset load turns on "
                "demand; this episode has no turn loader attached."
            )

        if window_size <= overlap:
            raise ValueError("Window size must be greater than overlap")

        if window_size <= 0:
            raise ValueError("Window size must be positive")

        if overlap < 0:
            raise ValueError("Overlap must be non-negative")

        # Set default start and end indices
        if start_index is None:
            start_index = 0
        if end_index is None:
            end_index = len(self._turns)

        # Validate indices
        if start_index < 0 or start_index >= len(self._turns):
            raise ValueError(f"Start index {start_index} is out of range")
        if end_index > len(self._turns) or end_index <= start_index:
            raise ValueError(f"End index {end_index} is invalid")

        # Calculate step size (how many new turns to add in each window)
        step_size = window_size - overlap

        # Calculate total number of windows
        total_turns = end_index - start_index
        if total_turns <= 0:
            return

        # Calculate how many complete windows we can fit
        if total_turns <= window_size:
            total_windows = 1
        else:
            total_windows = (total_turns - window_size) // step_size + 1

        # Generate windows
        for window_index in range(total_windows):
            window_start = start_index + window_index * step_size
            window_end = min(window_start + window_size, end_index)

            # Get turns for this window
            window_turns = self._turns[window_start:window_end]

            # Create TurnWindow object
            window = TurnWindow(
                turns=window_turns,
                window_index=window_index,
                start_index=window_start,
                end_index=window_end,
                total_windows=total_windows,
                overlap_size=overlap if window_index > 0 else 0
            )

            yield window

    def sliding_window_by_time(self, window_duration: float, overlap_duration: float = 0.0,
                              start_time: Optional[float] = None, end_time: Optional[float] = None) -> Iterator[TurnWindow]:
        """
        Create a sliding window iterator over turns based on time duration.

        Args:
            window_duration: Duration of each window in seconds
            overlap_duration: Duration of overlap between consecutive windows in seconds
            start_time: Starting time in seconds (default: 0)
            end_time: Ending time in seconds (default: episode duration)

        Yields:
            TurnWindow objects containing the turns for each time window

        Raises:
            RuntimeError: If turns are not loaded
            ValueError: If window_duration is less than or equal to overlap_duration
        """
        self._ensure_turns_loaded()
        if not self._turns_loaded:
            raise RuntimeError(
                "Turns not loaded. Episodes from SPORCDataset load turns on "
                "demand; this episode has no turn loader attached."
            )

        if window_duration <= overlap_duration:
            raise ValueError("Window duration must be greater than overlap duration")

        if window_duration <= 0:
            raise ValueError("Window duration must be positive")

        if overlap_duration < 0:
            raise ValueError("Overlap duration must be non-negative")

        # Set default start and end times
        if start_time is None:
            start_time = 0.0
        if end_time is None:
            end_time = self.duration_seconds

        # Validate times
        if start_time < 0 or start_time >= self.duration_seconds:
            raise ValueError(f"Start time {start_time} is out of range")
        if end_time > self.duration_seconds or end_time <= start_time:
            raise ValueError(f"End time {end_time} is invalid")

        # Calculate step size (how much time to advance in each window)
        step_size = window_duration - overlap_duration

        # Calculate total number of windows
        total_duration = end_time - start_time
        if total_duration <= 0:
            return

        total_windows = max(1, int((total_duration - window_duration) / step_size) + 1)

        # Generate windows
        for window_index in range(total_windows):
            window_start_time = start_time + window_index * step_size
            window_end_time = min(window_start_time + window_duration, end_time)

            # Use bisect for O(log n) turn lookups on sorted start_times
            turn_starts = [t.start_time for t in self._turns]

            # Find turns that overlap with the time window
            # A turn overlaps if turn.start_time < window_end and turn.end_time > window_start
            candidate_start = bisect_left(turn_starts, window_start_time)
            # Back up to include turns that started before the window but may overlap
            while candidate_start > 0 and self._turns[candidate_start - 1].end_time > window_start_time:
                candidate_start -= 1

            window_turns = []
            for i in range(candidate_start, len(self._turns)):
                turn = self._turns[i]
                if turn.start_time >= window_end_time:
                    break
                if turn.end_time > window_start_time:
                    window_turns.append(turn)

            if window_turns:
                start_idx = bisect_left(turn_starts, window_start_time)
                if start_idx >= len(self._turns):
                    start_idx = len(self._turns) - 1
                end_idx = bisect_right(turn_starts, window_end_time)
            else:
                start_idx = end_idx = 0

            # Create TurnWindow object
            window = TurnWindow(
                turns=window_turns,
                window_index=window_index,
                start_index=start_idx,
                end_index=end_idx,
                total_windows=total_windows,
                overlap_size=0  # Time-based windows don't track turn overlap directly
            )

            yield window

    def get_window_statistics(self, window_size: int, overlap: int = 0) -> Dict[str, Any]:
        """
        Get statistics about sliding windows for this episode.

        Args:
            window_size: Number of turns in each window
            overlap: Number of turns to overlap between consecutive windows

        Returns:
            Dictionary with window statistics
        """
        self._ensure_turns_loaded()
        if not self._turns_loaded:
            raise RuntimeError(
                "Turns not loaded. Episodes from SPORCDataset load turns on "
                "demand; this episode has no turn loader attached."
            )

        if window_size <= overlap:
            raise ValueError("Window size must be greater than overlap")

        # Calculate statistics
        total_turns = len(self._turns)
        step_size = window_size - overlap
        total_windows = max(1, (total_turns - window_size) // step_size + 1)

        # Calculate average window duration
        total_duration = sum(turn.duration for turn in self._turns)
        avg_turn_duration = total_duration / total_turns if total_turns > 0 else 0
        avg_window_duration = avg_turn_duration * window_size

        return {
            'total_turns': total_turns,
            'window_size': window_size,
            'overlap': overlap,
            'step_size': step_size,
            'total_windows': total_windows,
            'avg_window_duration': avg_window_duration,
            'total_duration': total_duration,
            'avg_turn_duration': avg_turn_duration,
        }

    def _ensure_turns_loaded(self) -> None:
        """Load turns via the turn loader if available and not yet loaded."""
        if not self._turns_loaded and self._turn_loader is not None:
            self._turn_loader()

    def _require_turns(self) -> None:
        """Load turns, or raise if this episode has no way to."""
        self._ensure_turns_loaded()
        if not self._turns_loaded:
            raise RuntimeError(
                "Turns not loaded. Episodes from SPORCDataset load turns on "
                "demand; this episode has no turn loader attached."
            )

    @property
    def has_turn_data(self) -> bool:
        """
        Whether the corpus contains speaker-turn data for this episode.

        Turn coverage is partial: only about a third of SPoRC episodes have
        turn data, so the rest have a transcript but no turns. An empty
        ``turns`` list is therefore usually a gap in the corpus rather than a
        fact about the episode. Check this before drawing conclusions from
        empty turns.

        The answer is resolved on first access and cached.

        Returns:
            False if the corpus has no turn data for this episode, else True.
        """
        if self._has_turn_data is None:
            if self._turn_data_check is not None:
                self._has_turn_data = bool(self._turn_data_check())
            else:
                self._has_turn_data = bool(self._turns)
        return self._has_turn_data

    @property
    def turns(self) -> List[Turn]:
        """
        Get all turns for this episode, loading them on-demand if necessary.

        Returns an empty list when the podcast has no turn data in the corpus;
        see ``has_turn_data`` to tell that case apart from a genuinely
        turn-less episode.

        Returns:
            List of all Turn objects for this episode
        """
        self._ensure_turns_loaded()
        if not self._turns_loaded:
            raise RuntimeError(
                "Turns not loaded. Episodes from SPORCDataset load turns on "
                "demand; this episode has no turn loader attached."
            )
        return self._turns.copy()

    @property
    def turn_count(self) -> int:
        """
        Get the number of turns in this episode, loading them on-demand if necessary.

        Returns:
            Number of turns in this episode
        """
        self._ensure_turns_loaded()
        if not self._turns_loaded:
            raise RuntimeError(
                "Turns not loaded. Episodes from SPORCDataset load turns on "
                "demand; this episode has no turn loader attached."
            )
        return len(self._turns)

    @property
    def has_turns(self) -> bool:
        """
        Check if this episode has turns loaded or available.

        Returns:
            True if turns are loaded or can be loaded, False otherwise
        """
        if self._turns_loaded:
            return len(self._turns) > 0
        if self._turn_loader is not None:
            return True  # Turns are available via loader
        return False

    def get_all_turns(self) -> List[Turn]:
        """
        Get all turns for this episode.

        Returns:
            List of all Turn objects for this episode
        """
        self._ensure_turns_loaded()
        if not self._turns_loaded:
            raise RuntimeError(
                "Turns not loaded. Episodes from SPORCDataset load turns on "
                "demand; this episode has no turn loader attached."
            )
        return self._turns.copy()

    def get_turn_statistics(self) -> Dict[str, Any]:
        """
        Get statistics about the turns in this episode.

        Returns:
            Dictionary with turn statistics
        """
        self._ensure_turns_loaded()
        if not self._turns_loaded:
            raise RuntimeError(
                "Turns not loaded. Episodes from SPORCDataset load turns on "
                "demand; this episode has no turn loader attached."
            )

        if not self._turns:
            return {
                'total_turns': 0,
                'total_words': 0,
                'avg_turn_duration': 0.0,
                'avg_words_per_turn': 0.0,
                'speaker_distribution': {},
                'role_distribution': {},
            }

        total_words = sum(turn.word_count for turn in self._turns)
        total_duration = sum(turn.duration for turn in self._turns)

        # Speaker distribution
        speaker_counts = {}
        for turn in self._turns:
            for speaker in turn.speaker:
                speaker_counts[speaker] = speaker_counts.get(speaker, 0) + 1

        # Role distribution
        role_counts = {}
        for turn in self._turns:
            role = turn.inferred_speaker_role or "unknown"
            role_counts[role] = role_counts.get(role, 0) + 1

        return {
            'total_turns': len(self._turns),
            'total_words': total_words,
            'avg_turn_duration': total_duration / len(self._turns),
            'avg_words_per_turn': total_words / len(self._turns),
            'speaker_distribution': speaker_counts,
            'role_distribution': role_counts,
        }

    def to_dict(self) -> Dict[str, Any]:
        """
        Convert the episode to a dictionary representation.

        Returns:
            Dictionary representation of the episode
        """
        return {
            'title': self.title,
            'description': self.description,
            'mp3_url': self.mp3_url,
            'duration_seconds': self.duration_seconds,
            'duration_minutes': self.duration_minutes,
            'podcast_title': self.podcast_title,
            'categories': self.categories,
            'host_names': self.host_names,
            'guest_names': self.guest_names,
            'num_hosts': self.num_hosts,
            'num_guests': self.num_guests,
            'num_main_speakers': self.num_main_speakers,
            'is_long_form': self.is_long_form,
            'is_short_form': self.is_short_form,
            'has_guests': self.has_guests,
            'is_solo': self.is_solo,
            'is_interview': self.is_interview,
            'is_panel': self.is_panel,
            'episode_date': self.episode_date.isoformat() if self.episode_date else None,
            'quality_indicators': {
                'overlap_prop_duration': self.overlap_prop_duration,
                'overlap_prop_turn_count': self.overlap_prop_turn_count,
                'avg_turn_duration': self.avg_turn_duration,
                'total_speaker_labels': self.total_speaker_labels,
            },
            'turns_loaded': self._turns_loaded,
            'num_turns': len(self._turns) if self._turns_loaded else 0,
        }

    def __str__(self) -> str:
        """String representation of the episode."""
        return f"Episode('{self.title}', {self.duration_minutes:.1f}min, {self.num_main_speakers} speakers)"

    def __repr__(self) -> str:
        """Detailed string representation of the episode."""
        return (f"Episode(title='{self.title}', duration_seconds={self.duration_seconds}, "
                f"podcast_title='{self.podcast_title}', num_hosts={self.num_hosts}, "
                f"num_guests={self.num_guests})")

    def __len__(self) -> int:
        """Return the number of turns in this episode."""
        self._ensure_turns_loaded()
        if not self._turns_loaded:
            raise RuntimeError(
                "Turns not loaded. Episodes from SPORCDataset load turns on "
                "demand; this episode has no turn loader attached."
            )
        return len(self._turns)

    def __getitem__(self, index: int) -> Turn:
        """Get a turn by index."""
        self._ensure_turns_loaded()
        if not self._turns_loaded:
            raise RuntimeError(
                "Turns not loaded. Episodes from SPORCDataset load turns on "
                "demand; this episode has no turn loader attached."
            )
        return self._turns[index]

    def __iter__(self):
        """Iterate over turns in this episode."""
        self._ensure_turns_loaded()
        if not self._turns_loaded:
            raise RuntimeError(
                "Turns not loaded. Episodes from SPORCDataset load turns on "
                "demand; this episode has no turn loader attached."
            )
        return iter(self._turns)