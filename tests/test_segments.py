"""Segments and segment filtering, on hand-built turns and frames."""
import pandas as pd
import pytest

from sporc import NON_CONTENT_BLOCK_KINDS, filter_segments
from sporc.segments import filtered_transcript, segments_of, speaker_key
from sporc.turn import Turn

# (label, name, kind, seconds); kind "-" means the column is absent.
SCRIPT = [
    ("SPEAKER_00", "Ann", "show_intro", 10.0),
    ("SPEAKER_00", "Ann", "show_intro", 5.0),
    ("SPEAKER_00", "Ann", "content", 20.0),
    ("SPEAKER_01", "Ben", "content", 30.0),
    ("SPEAKER_02", "NO_INFERRED_SPEAKER", "ad_read", 15.0),
    ("SPEAKER_00", "Ann", "inserted_ad", 8.0),
    ("SPEAKER_01", "Ben", None, 4.0),
    ("SPEAKER_00", "Ann", "content", 6.0),
]


def make_turns(script=SCRIPT, labeled=True):
    turns, at = [], 0.0
    for i, (label, name, kind, sec) in enumerate(script):
        turns.append(Turn(
            speaker=[label], text=f"turn {i}", start_time=at,
            end_time=at + sec, duration=sec, turn_count=i,
            inferred_speaker_name=name,
            extra={"block_kind": kind} if labeled else None))
        at += sec
    return turns


def make_frame(script=SCRIPT):
    return pd.DataFrame({
        "episode_id": ["e1"] * len(script),
        "speaker": [[s[0]] for s in script],
        "inferred_speaker_name": [s[1] for s in script],
        "block_kind": [s[2] for s in script],
        "duration": [s[3] for s in script],
    })


class TestSegments:
    def test_runs_split_on_speaker_or_kind(self):
        segs = segments_of(make_turns())
        assert [(s.kind, s.speaker, len(s.turns)) for s in segs] == [
            ("show_intro", "Ann", 2), ("content", "Ann", 1),
            ("content", "Ben", 1), ("ad_read", "SPEAKER_02", 1),
            ("inserted_ad", "Ann", 1), (None, "Ben", 1),
            ("content", "Ann", 1)]
        assert segs[0].duration == 15.0
        assert (segs[0].start_time, segs[0].end_time) == (0.0, 15.0)

    def test_speaker_key_prefers_person_then_name_then_label(self):
        t = make_turns()[4]
        assert speaker_key(t) == "SPEAKER_02"
        t.person_id = "p9"
        assert speaker_key(t) == "p9"

    def test_speaker_key_prefers_dominant_label_on_overlap(self):
        t = make_turns()[4]
        t.speaker = ["SPEAKER_02", "SPEAKER_05"]
        assert speaker_key(t) == "SPEAKER_02"
        t.dominant_speaker = "SPEAKER_05"
        assert speaker_key(t) == "SPEAKER_05"


class TestFilteredTranscript:
    def test_default_drops_intro_and_reports_it(self):
        ft = filtered_transcript("e1", make_turns())
        assert ft.labeled and ft.is_filtered
        assert ft.dropped_seconds == 15.0
        assert ft.by_kind["show_intro"] == {
            "turns": 2, "seconds": 15.0, "kept": False}
        assert ft.by_kind[None]["kept"] is True
        assert ft.unlabeled_seconds == 4.0
        assert ft.speakers_removed == []
        assert ft.speakers_shortened == {"Ann": (49.0, 34.0)}
        assert "turn 0" not in ft.text()

    def test_dropping_ads_removes_a_speaker(self):
        ft = filtered_transcript(
            "e1", make_turns(),
            exclude=NON_CONTENT_BLOCK_KINDS | {"inserted_ad", "ad_read"})
        assert ft.speakers_removed == ["SPEAKER_02"]
        assert ft.speakers_shortened["Ann"] == (49.0, 26.0)
        assert "1 speakers removed" in repr(ft)

    def test_include_replaces_the_default_exclude(self):
        ft = filtered_transcript("e1", make_turns(), include="content")
        assert ft.exclude is None
        assert [t.text for t in ft.turns] == [
            "turn 2", "turn 3", "turn 6", "turn 7"]

    def test_unlabeled_policies(self):
        drop = filtered_transcript("e1", make_turns(), include="content",
                                   unlabeled="drop")
        assert "turn 6" not in [t.text for t in drop.turns]
        assert drop.speakers_shortened["Ben"] == (34.0, 30.0)
        with pytest.raises(ValueError, match="1 of its 8 turns"):
            filtered_transcript("e1", make_turns(), unlabeled="error")

    def test_unlabeled_dataset_keeps_everything_but_says_so(self):
        ft = filtered_transcript("e1", make_turns(labeled=False))
        assert not ft.labeled and not ft.is_filtered
        assert len(ft) == len(SCRIPT)
        assert ft.unlabeled_seconds == sum(s[3] for s in SCRIPT)
        assert "no segment labels" in repr(ft)
        with pytest.raises(ValueError, match="no block_kind column"):
            filtered_transcript("e1", make_turns(labeled=False),
                                unlabeled="error")

    def test_bad_arguments(self):
        turns = make_turns()
        with pytest.raises(ValueError, match="not both"):
            filtered_transcript("e1", turns, include="content",
                                exclude={"ad_read"})
        with pytest.raises(ValueError, match="unlabeled must be"):
            filtered_transcript("e1", turns, unlabeled="maybe")
        with pytest.raises(ValueError, match="cannot contain None"):
            filtered_transcript("e1", turns, exclude={None})


class TestFilterSegmentsFrame:
    def test_matches_the_object_path(self):
        exclude = NON_CONTENT_BLOCK_KINDS | {"inserted_ad", "ad_read"}
        out = filter_segments(make_frame(), exclude=exclude)
        ft = filtered_transcript("e1", make_turns(), exclude=exclude)
        assert out.duration.sum() == ft.kept_seconds
        rec = out.attrs["segment_filter"]
        assert rec["turns_dropped"] == len(ft.dropped_turns)
        assert rec["appearances"] == 3
        assert rec["appearances_removed"] == 1
        assert rec["appearances_shortened"] == 1
        assert rec["seconds_dropped"] == ft.dropped_seconds
        assert rec["by_kind"][None] == {"turns": 1, "seconds": 4.0,
                                        "kept": True}

    def test_include_and_drop_unlabeled(self):
        out = filter_segments(make_frame(), include=["content"],
                              unlabeled="drop")
        assert set(out.block_kind) == {"content"}
        assert out.attrs["segment_filter"]["include"] == ["content"]

    def test_missing_column_raises(self):
        with pytest.raises(ValueError, match="no 'block_kind' column"):
            filter_segments(make_frame().drop(columns="block_kind"))

    def test_error_policy(self):
        with pytest.raises(ValueError, match="1 of 8 turns"):
            filter_segments(make_frame(), unlabeled="error")
