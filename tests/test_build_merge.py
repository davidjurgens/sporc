"""
Tests for the dataset build's turn construction (scripts/build/merge_lib.py)
and its drift estimate (scripts/build/drift_lib.py).

These scripts are not part of the package, but they decide what every turn in
the released corpus looks like, so the rules they encode are pinned here:
token times repaired in file order, tokens joined into words before speakers
are assigned, a dominant speaker per turn, and drift flagged by class.
"""

import os
import sys

import numpy as np
import pytest

BUILD = os.path.join(os.path.dirname(__file__), "..", "scripts", "build")
sys.path.insert(0, os.path.abspath(BUILD))

M = pytest.importorskip("merge_lib")
D = pytest.importorskip("drift_lib")


def tok(start, end, content):
    return {"start": start, "end": end, "content": content, "feats": {}}


class TestRepairTimes:
    def test_monotone_input_is_untouched(self):
        toks = [tok(0.0, 0.5, " a"), tok(0.5, 1.0, " b"), tok(1.0, 1.4, " c")]
        assert M.repair_times(toks) == 0
        assert [(t["start"], t["end"]) for t in toks] == [
            (0.0, 0.5), (0.5, 1.0), (1.0, 1.4)]

    def test_stray_far_time_is_interpolated_between_neighbours(self):
        # The shape seen in the source: one token stamped with a far time.
        toks = [tok(1.0, 2.0, " a"), tok(2.0, 3.0, " b"), tok(205.6, 205.6, " c"),
                tok(4.0, 5.0, " d"), tok(5.0, 6.0, " e")]
        assert M.repair_times(toks) == 1
        starts = [t["start"] for t in toks]
        assert starts == sorted(starts)
        assert starts[2] == pytest.approx(3.0)

    def test_inverted_bounds_get_an_end_from_the_next_start(self):
        toks = [tok(1.0, 1.5, " a"), tok(2.24, 1.52, " b"), tok(2.5, 3.0, " c")]
        M.repair_times(toks)
        for t in toks:
            assert t["end"] >= t["start"]
        assert toks[1]["end"] == pytest.approx(2.5)

    def test_ends_never_pass_the_next_start(self):
        toks = [tok(0.0, 9.0, " a"), tok(1.0, 2.0, " b")]
        M.repair_times(toks)
        assert toks[0]["end"] == pytest.approx(1.0)


class TestGroupWords:
    def test_pieces_and_punctuation_join_the_word_before(self):
        toks = [tok(0, 1, " Col"), tok(1, 2, "league"), tok(2, 2, "."),
                tok(2, 3, " Yes")]
        words = M.group_words(toks)
        assert ["".join(t["content"] for t in w["tokens"]) for w in words] == [
            " Colleague.", " Yes"]
        assert words[0]["start"] == 0 and words[0]["end"] == 2

    def test_a_leading_piece_starts_its_own_word(self):
        words = M.group_words([tok(0, 1, "Hi"), tok(1, 2, " there")])
        assert len(words) == 2


class TestSpeakers:
    SEGS = [(0.0, 2.0, "A"), (1.5, 6.0, "B")]

    def test_overlap_seconds_per_speaker(self):
        words = [{"start": 1.0, "end": 2.0, "tokens": []}]
        (spk, secs), = M.assign_speakers_weighted(words, self.SEGS)
        assert spk == ["A", "B"]
        assert secs["A"] == pytest.approx(1.0)
        assert secs["B"] == pytest.approx(0.5)

    def test_zero_length_word_takes_the_segment_it_sits_in(self):
        words = [{"start": 4.0, "end": 4.0, "tokens": []}]
        (spk, _), = M.assign_speakers_weighted(words, self.SEGS)
        assert spk == ["B"]

    def test_dominant_speaker_is_the_one_covering_most_time(self):
        words = [{"start": 1.6, "end": 2.0, "tokens": [tok(1.6, 2.0, " x")]}]
        labels = [(["A", "B"], {"A": 0.1, "B": 0.4})]
        turn, = M.aggregate_word_turns(words, labels)
        assert turn["speaker"] == ["A", "B"]
        assert turn["dominant"] == "B"

    def test_dominant_falls_back_to_first_listed_when_no_time(self):
        words = [{"start": 1.0, "end": 1.0, "tokens": [tok(1.0, 1.0, ".")]}]
        turn, = M.aggregate_word_turns(words, [(["A", "B"], {"A": 0.0, "B": 0.0})])
        assert turn["dominant"] == "A"


def write_episode(tmp_path, tokens, segs):
    pro = tmp_path / "ep.csvMERGED"
    with open(pro, "w") as fh:
        fh.write(",index,start,end,content\n")
        for i, (s, e, c) in enumerate(tokens):
            fh.write(f'{i},{i},{s},{e},"{c}"\n')
    rttm = tmp_path / "ep.rttm"
    with open(rttm, "w") as fh:
        for s, e, k in segs:
            fh.write(f"SPEAKER waveform 1 {s:.3f} {e - s:.3f} <NA> <NA> {k} <NA> <NA>\n")
    return str(pro), str(rttm)


class TestBuildEpisode:
    def test_uniform_drift_is_shifted_back_before_speakers_are_assigned(
            self, tmp_path):
        rng = np.random.default_rng(1)
        t, tokens, segs, spk, s0 = 0.0, [], [], 0, 0.0
        for i in range(2500):
            d = 1.5 if rng.random() < 0.08 else 0.3
            tokens.append((t, t + d, f" w{i}"))
            if d >= 1.0:
                segs.append((s0 + 25.0, t + 0.4 + 25.0, f"S{spk % 2}"))
                spk += 1
                s0 = t + d
            t += d
        pro, rttm = write_episode(tmp_path, tokens, segs)
        fixed, ep = M.build_episode(pro, rttm)
        assert ep["drift_class"] == "drift_consistent"
        assert ep["drift_corrected_by"] == pytest.approx(25.0, abs=0.3)
        truth_dir = tmp_path / "truth"
        truth_dir.mkdir()
        pro2, rttm2 = write_episode(
            truth_dir, tokens, [(a - 25.0, b - 25.0, k) for a, b, k in segs])
        truth, _ = M.build_episode(pro2, rttm2, correct_drift=False)

        def labels(turns):
            return [w for t in turns for w in [t["dominant_speaker"]] * t["word_count"]]

        agree = np.mean([a == b for a, b in zip(labels(fixed), labels(truth))])
        assert agree > 0.99

    def test_text_survives_and_no_turn_starts_mid_word(self, tmp_path):
        tokens = [(0.0, 0.4, " Hello"), (0.4, 0.8, " there"), (0.8, 0.8, "."),
                  (0.8, 1.1, " Col"), (1.1, 1.6, "league"), (1.6, 2.2, " yes")]
        # The speaker change falls inside "Colleague" and just before the
        # full stop; neither may split a turn.
        segs = [(0.0, 0.79, "S0"), (0.79, 1.3, "S1"), (1.3, 3.0, "S0")]
        pro, rttm = write_episode(tmp_path, tokens, segs)
        turns, ep = M.build_episode(pro, rttm)
        text = "".join(t["turn_text"] for t in turns)
        assert text == "".join(c for _, _, c in tokens)
        for t in turns[1:]:
            assert t["turn_text"][:1].isspace()
        assert [t["turn_count"] for t in turns] == list(range(len(turns)))
        assert ep["drift_class"] == "unassessable"  # far too short to judge
        assert ep["retimed_token_share"] == 0

    def test_turn_order_follows_the_file_when_times_are_corrupt(self, tmp_path):
        tokens = [(0.0, 0.5, " one"), (0.5, 1.0, " two"), (90.0, 90.0, " three"),
                  (1.5, 2.0, " four"), (2.0, 2.5, " five")]
        segs = [(0.0, 1.2, "S0"), (1.2, 3.0, "S1")]
        pro, rttm = write_episode(tmp_path, tokens, segs)
        turns, ep = M.build_episode(pro, rttm)
        starts = [t["start_time"] for t in turns]
        assert starts == sorted(starts)
        assert max(t["duration"] for t in turns) < 5
        assert ep["retimed_token_share"] == pytest.approx(0.2)


class TestDriftClassify:
    def est(self, lag, z, wlag):
        return {"ok": True, "lag": lag, "z": z, "wlag": wlag, "wz": [9.0] * 4}

    def test_short_episode_is_unassessable(self):
        assert D.classify({"ok": False}) == ("unassessable", None, None)

    def test_agreeing_zero_lags_are_aligned(self):
        cls, off, fix = D.classify(self.est(0.1, 12.0, [0.0, 0.2, np.nan, 0.1]))
        assert cls == "aligned"
        assert off == pytest.approx(0.1)
        assert fix is None

    def test_agreeing_offset_is_drift_and_uniform_drift_is_corrected(self):
        cls, off, fix = D.classify(self.est(73.3, 40.0, [73.2, 73.4, np.nan, np.nan]))
        assert cls == "drift_consistent"
        assert off == pytest.approx(73.3)
        assert fix == pytest.approx(73.3)

    def test_drift_that_changes_partway_is_flagged_not_corrected(self):
        cls, off, fix = D.classify(self.est(73.3, 40.0, [73.2, 73.4, 0.0, np.nan]))
        assert cls == "drift_consistent"
        assert fix is None

    def test_whole_episode_and_one_quarter_is_not_drift(self):
        # The pattern a spurious peak produces: the quarter is part of the
        # episode, so the two are not independent evidence.
        cls, off, fix = D.classify(self.est(90.9, 15.0, [202.9, -39.8, 91.0, -207.3]))
        assert (cls, off, fix) == ("inconsistent", None, None)

    def test_scattered_estimates_are_inconsistent(self):
        cls, off, fix = D.classify(self.est(5.0, 3.0, [53.7, -178.5, 76.8, np.nan]))
        assert (cls, off, fix) == ("inconsistent", None, None)

    def test_weak_whole_episode_lag_is_ignored(self):
        cls, _, _ = D.classify(self.est(50.0, 2.0, [np.nan, np.nan, 0.0, np.nan]))
        assert cls == "unassessable"

    def test_estimate_recovers_a_known_shift(self):
        rng = np.random.default_rng(0)
        # Speech with pauses: gap-free tokens, every so often a long one.
        t, toks = 0.0, []
        for _ in range(3000):
            d = 1.5 if rng.random() < 0.08 else 0.3
            toks.append((t, t + d))
            t += d
        toks = np.array(toks)
        # RTTM segments between the pauses, then shifted by 37 s.
        segs, s0 = [], toks[0, 0]
        for a, b in toks:
            if b - a >= 1.0:
                segs.append((s0, a + 0.4))
                s0 = b
        segs = np.array(segs) + 37.0
        cls, off, fix = D.classify(D.estimate(toks, segs))
        assert cls == "drift_consistent"
        assert off == pytest.approx(37.0, abs=0.3)
        assert fix == pytest.approx(37.0, abs=0.3)
