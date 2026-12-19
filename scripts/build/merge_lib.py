"""
Merge prosody word timings with RTTM speaker segments to produce speaker turns.

This replays the join that produced ``diarizationMerged`` on the episodes it
skipped: ``prosodyMerged`` supplies word-level (start, end, content) plus
acoustic features, ``diarization/mayJune`` supplies (start, duration, speaker)
segments. Words are labelled by overlapping segment, then runs of words sharing
a speaker set become turns.
"""

import csv
import json
import math

import pyarrow.csv as pv

# Acoustic columns carried per word by prosodyMerged. The Slope variants are
# absent from a small minority of files, so they are read defensively.
BASE_FEATURES = [
    "mfcc1_sma3", "mfcc2_sma3", "mfcc3_sma3", "mfcc4_sma3",
    "F0semitoneFrom27.5Hz_sma3nz", "F1frequency_sma3nz",
]


def parse_rttm(path):
    """Read an RTTM file into sorted (start, end, speaker) segments."""
    segs = []
    with open(path) as fh:
        for line in fh:
            parts = line.split()
            if len(parts) < 8 or parts[0] != "SPEAKER":
                continue
            try:
                start = float(parts[3])
                dur = float(parts[4])
            except ValueError:
                continue
            segs.append((start, start + dur, parts[7]))
    segs.sort()
    return segs


def _parse_prosody_slow(path):
    """Row-at-a-time fallback for files Arrow's CSV reader rejects."""
    words = []
    with open(path, newline="") as fh:
        for row in csv.DictReader(fh):
            try:
                start = float(row["start"])
                end = float(row["end"])
            except (TypeError, ValueError, KeyError):
                continue
            feats = {}
            for k in BASE_FEATURES:
                v = row.get(k)
                try:
                    feats[k] = float(v) if v not in (None, "") else None
                except ValueError:
                    feats[k] = None
            words.append({
                "start": start, "end": end,
                "content": row.get("content") or "", "feats": feats,
            })
    return words


def parse_prosody(path):
    """
    Read a prosodyMerged CSV into word dicts.

    Arrow's CSV reader is ~6x faster than the csv module here and the files run
    to a couple of megabytes each, which is the difference between a build of
    hours and one of days. A minority of files omit the Slope columns or carry
    malformed rows, so anything Arrow rejects falls back to the slow path.
    """
    try:
        tbl = pv.read_csv(path)
    except Exception:
        return _parse_prosody_slow(path)

    names = set(tbl.column_names)
    if not {"start", "end"} <= names:
        return _parse_prosody_slow(path)

    starts = tbl.column("start").to_pylist()
    ends = tbl.column("end").to_pylist()
    contents = (tbl.column("content").to_pylist() if "content" in names
                else [""] * len(starts))
    cols = {k: (tbl.column(k).to_pylist() if k in names else [None] * len(starts))
            for k in BASE_FEATURES}

    words = []
    for i, (s, e) in enumerate(zip(starts, ends)):
        if s is None or e is None:
            continue
        s = float(s)
        e = float(e)
        # Inverted and out-of-sequence times are left as read. repair_times()
        # fixes them using the tokens around them, which swapping the two
        # bounds here cannot do.
        words.append({
            "start": s,
            "end": e,
            "content": contents[i] or "",
            "feats": {k: cols[k][i] for k in BASE_FEATURES},
        })
    return words


def assign_speakers(words, segs):
    """
    Label each word with the speakers whose segment overlaps it.

    An active set is required rather than a single forward pointer. Segments are
    sorted by start, so a long segment stays open across many later words; a
    pointer that advanced past it whenever it fell behind the current word would
    silently drop that speaker for the rest of its span. That is precisely the
    defect in the pipeline that produced ``diarizationMerged``, which under-
    assigns speakers during long segments and in overlapping speech.

    One entry per overlapping segment, repeats included: a word spanning two
    segments of the same speaker is labelled with that speaker twice, which
    carries how the word was split across segments.

    Word rows are not reliably time-ordered in the source, so they are walked in
    sorted order and the labels written back to their original positions.
    Feeding the raw order to a streaming merge is what silently drops speakers.
    """
    order = sorted(range(len(words)), key=lambda i: words[i]["start"])
    out = [None] * len(words)
    active = []  # indices into segs, held in start order
    p = 0
    for i in order:
        w = words[i]
        while p < len(segs) and segs[p][0] < w["end"]:
            active.append(p)
            p += 1
        if active:
            active = [j for j in active if segs[j][1] > w["start"]]
        # The pointer only moves forward, so a short word following a long one
        # can leave segments in the active set that start after it ends.
        out[i] = [segs[j][2] for j in active if segs[j][0] < w["end"]]
    return out


def aggregate_turns(words, speakers):
    """
    Collapse runs of words sharing a speaker set into turns.

    Words with no speaker attach to the run in progress so their text is not
    dropped; a leading unlabelled run is emitted with an empty speaker list,
    matching how v1.0 represents ``speaker`` as a list.
    """
    turns = []
    cur = None
    # Words before the first speaker segment have nobody to attach backwards to.
    # They are held and prepended to the first labelled turn rather than emitted
    # as a speaker-less turn, which is how v1.0 treats a leading run.
    pending = []
    for w, spk in zip(words, speakers):
        if cur is None and not spk:
            pending.append(w)
            continue
        # Group on the distinct speakers, not the raw list. A word spanning two
        # segments of one speaker is labelled with that speaker twice, and
        # treating ['S01'] and ['S01','S01'] as different would chop a single
        # continuous turn into fragments at every segment boundary.
        uniq = list(dict.fromkeys(spk))
        key = tuple(sorted(uniq))
        if cur is not None and (not spk or key == cur["key"]):
            cur["words"].append(w)
            # Span from the extremes, not from the first row: word rows are not
            # reliably time-ordered, so taking the first row's start can put the
            # turn's start after its end and yield a negative duration.
            cur["start"] = min(cur["start"], w["start"])
            cur["end"] = max(cur["end"], w["end"])
            continue
        if cur is not None:
            turns.append(cur)
        group = pending + [w]
        cur = {"key": key, "speaker": uniq, "words": group,
               "start": min(x["start"] for x in group),
               "end": max(x["end"] for x in group)}
        pending = []
    if cur is not None:
        turns.append(cur)
    elif pending:
        # Nothing was ever labelled: keep the text as one speaker-less turn.
        turns.append({"key": (), "speaker": [], "words": pending,
                      "start": min(x["start"] for x in pending),
                      "end": max(x["end"] for x in pending)})
    return turns


def turn_features(words):
    """Mean and standard deviation of each acoustic feature over a turn."""
    out = {}
    for k in BASE_FEATURES:
        vals = [w["feats"].get(k) for w in words]
        vals = [v for v in vals if v is not None and not math.isnan(v)]
        if not vals:
            out[k + "Mean"] = None
            out[k + "StDev"] = None
            continue
        mean = sum(vals) / len(vals)
        var = sum((v - mean) ** 2 for v in vals) / len(vals) if len(vals) > 1 else 0.0
        out[k + "Mean"] = mean
        out[k + "StDev"] = math.sqrt(var)
    return out


def build_turns(prosody_path, rttm_path):
    """Full pipeline for one episode: word timings + segments -> turn records."""
    words = parse_prosody(prosody_path)
    segs = parse_rttm(rttm_path)
    speakers = assign_speakers(words, segs)
    turns = []
    for i, t in enumerate(aggregate_turns(words, speakers)):
        text = "".join(w["content"] for w in t["words"])
        rec = {
            "speaker": t["speaker"],
            "turn_text": text,
            "start_time": t["start"],
            "end_time": t["end"],
            "duration": t["end"] - t["start"],
            "turn_count": i,
            "word_count": len(t["words"]),
        }
        rec.update(turn_features(t["words"]))
        turns.append(rec)
    return turns


def _lis_indices(vals):
    """Indices of one longest non-decreasing subsequence of ``vals``."""
    import bisect
    tails, tail_idx = [], []
    prev = [-1] * len(vals)
    for i, v in enumerate(vals):
        k = bisect.bisect_right(tails, v)
        if k == len(tails):
            tails.append(v)
            tail_idx.append(i)
        else:
            tails[k] = v
            tail_idx[k] = i
        prev[i] = tail_idx[k - 1] if k else -1
    out = []
    i = tail_idx[-1] if tail_idx else -1
    while i >= 0:
        out.append(i)
        i = prev[i]
    return out[::-1]


def repair_times(tokens):
    """
    Make token times monotone in file order, in place. Returns how many tokens
    had their start re-estimated.

    The rows of a prosodyMerged file are in the order the words were spoken,
    but some of their times are wrong: a start after the next token's start,
    an end before its own start, or a run of tokens all stamped with one far
    time (205.65 repeated through a passage at 164 s, in one episode). Read
    as-is, these reorder turns and stretch one turn across tens of seconds.

    The longest non-decreasing run of start times is kept as the anchor set.
    It is most of the episode, so stray values fall outside it. Every other
    token's start is interpolated by position between the anchors on either
    side. An end is kept when it falls between the token's own start and the
    next token's start, and is otherwise set to the next start, which is what
    the source does for nearly every token anyway.
    """
    n = len(tokens)
    if n == 0:
        return 0
    starts = [t["start"] for t in tokens]
    anchors = _lis_indices(starts)
    is_anchor = [False] * n
    for i in anchors:
        is_anchor[i] = True
    repaired = 0
    # Interpolate between consecutive anchors; clamp before the first and after
    # the last.
    first, last = anchors[0], anchors[-1]
    for i in range(first):
        tokens[i]["start"] = starts[first]
        repaired += 1
    for i in range(last + 1, n):
        tokens[i]["start"] = starts[last]
        repaired += 1
    for a, b in zip(anchors, anchors[1:]):
        if b - a > 1:
            sa, sb = starts[a], starts[b]
            for i in range(a + 1, b):
                tokens[i]["start"] = sa + (sb - sa) * (i - a) / (b - a)
                repaired += 1
    for i in range(n):
        s = tokens[i]["start"]
        nxt = tokens[i + 1]["start"] if i + 1 < n else None
        e = tokens[i]["end"]
        if nxt is None:
            if not (is_anchor[i] and e >= s):
                tokens[i]["end"] = s
        elif not (is_anchor[i] and s <= e <= nxt):
            tokens[i]["end"] = nxt
    return repaired


def group_words(tokens):
    """
    Join aligner tokens into words.

    The aligner splits words into pieces ("Col", "league") and gives punctuation
    its own token. A token that starts with whitespace begins a word; any other
    token continues the one before it. So a speaker change can no longer fall
    inside a word, and a full stop stays with the sentence it ends instead of
    opening the next turn.
    """
    words = []
    for t in tokens:
        c = t["content"]
        if words and not c[:1].isspace():
            w = words[-1]
            w["tokens"].append(t)
            w["end"] = max(w["end"], t["end"])
            continue
        words.append({"start": t["start"], "end": t["end"], "tokens": [t]})
    return words


def assign_speakers_weighted(words, segs):
    """
    For each word, the speakers whose segments overlap it and for how long.

    Returns a list of (speakers, seconds) pairs. ``speakers`` holds one entry
    per overlapping segment, in segment-start order, as assign_speakers() does;
    ``seconds`` maps each speaker to the time its segments share with the word.
    """
    order = sorted(range(len(words)), key=lambda i: words[i]["start"])
    out = [None] * len(words)
    active = []
    p = 0
    for i in order:
        w = words[i]
        ws, we = w["start"], w["end"]
        while p < len(segs) and segs[p][0] < we:
            active.append(p)
            p += 1
        if active:
            active = [j for j in active if segs[j][1] > ws]
        hit = [j for j in active if segs[j][0] < we]
        # A zero-length word inside a segment is still that speaker's; the
        # strict inequalities above already require it to lie inside.
        if ws == we:
            hit = [j for j in active if segs[j][0] <= ws < segs[j][1]]
        spk = [segs[j][2] for j in hit]
        secs = {}
        for j in hit:
            secs[segs[j][2]] = secs.get(segs[j][2], 0.0) + max(
                0.0, min(segs[j][1], we) - max(segs[j][0], ws))
        out[i] = (spk, secs)
    return out


def aggregate_word_turns(words, labels):
    """
    Collapse runs of words sharing a speaker set into turns, as
    aggregate_turns() does, and add each turn's dominant speaker: the one whose
    segments cover the most of its words' time. Where no time is covered (all
    zero-length words) the first listed speaker stands.
    """
    turns = []
    cur = None
    pending = []
    for w, (spk, secs) in zip(words, labels):
        if cur is None and not spk:
            pending.append(w)
            continue
        uniq = list(dict.fromkeys(spk))
        key = tuple(sorted(uniq))
        if cur is not None and (not spk or key == cur["key"]):
            cur["words"].append(w)
            cur["end"] = max(cur["end"], w["end"])
            for k, v in secs.items():
                cur["secs"][k] = cur["secs"].get(k, 0.0) + v
            continue
        if cur is not None:
            turns.append(cur)
        group = pending + [w]
        cur = {"key": key, "speaker": uniq, "words": group,
               "start": min(x["start"] for x in group),
               "end": max(x["end"] for x in group), "secs": dict(secs)}
        pending = []
    if cur is not None:
        turns.append(cur)
    elif pending:
        turns.append({"key": (), "speaker": [], "words": pending,
                      "start": min(x["start"] for x in pending),
                      "end": max(x["end"] for x in pending), "secs": {}})
    for t in turns:
        best = None
        if t["secs"] and max(t["secs"].values()) > 0:
            best = max(t["secs"], key=lambda k: t["secs"][k])
        t["dominant"] = best or (t["speaker"][0] if t["speaker"] else None)
    return turns


def build_episode(prosody_path, rttm_path, correct_drift=True, shift=None):
    """
    Full pipeline for one episode. Returns (turn records, episode record).

    Steps: read tokens, repair their times, estimate drift against the RTTM,
    shift the RTTM where drift_lib.classify says the offset is uniform enough
    to correct, group tokens into words, label words with speakers, and
    collapse runs into turns.

    ``shift`` adds a known offset to every RTTM time before anything else, or,
    given a function of (start, end, speaker), maps each segment through it. It
    exists to test the drift correction on episodes whose true offset is known.
    """
    import numpy as np
    import drift_lib as D

    tokens = parse_prosody(prosody_path)
    segs = parse_rttm(rttm_path)
    if callable(shift):
        segs = sorted(shift(s, e, k) for s, e, k in segs)
    elif shift:
        segs = [(s + shift, e + shift, k) for s, e, k in segs]
    n_repaired = repair_times(tokens)

    tok = np.array([(t["start"], t["end"]) for t in tokens
                    if (t["content"] or "").strip()], dtype=float).reshape(-1, 2)
    seg_arr = np.array([(s, e) for s, e, _ in segs], dtype=float).reshape(-1, 2)
    est = D.estimate(tok, seg_arr)
    cls, offset, correct_by = D.classify(est)
    applied = correct_by if (correct_drift and correct_by is not None) else None
    if applied is not None:
        segs = sorted((s - applied, e - applied, k) for s, e, k in segs)

    words = group_words(tokens)
    labels = assign_speakers_weighted(words, segs)
    turns = []
    for i, t in enumerate(aggregate_word_turns(words, labels)):
        toks = [x for w in t["words"] for x in w["tokens"]]
        rec = {
            "speaker": t["speaker"],
            "dominant_speaker": t["dominant"],
            "turn_text": "".join(x["content"] for x in toks),
            "start_time": t["start"],
            "end_time": t["end"],
            "duration": t["end"] - t["start"],
            "turn_count": i,
            "word_count": len(toks),
        }
        rec.update(turn_features(toks))
        turns.append(rec)

    def _f(v):
        return None if v is None or not np.isfinite(v) else float(v)

    ep = {
        "n_tokens": len(tokens),
        "retimed_token_share": (n_repaired / len(tokens)) if tokens else None,
        "drift_class": cls,
        "drift_offset": _f(offset),
        "drift_corrected_by": _f(applied),
        "drift_lag": _f(est.get("lag")) if est.get("ok") else None,
        "drift_z": _f(est.get("z")) if est.get("ok") else None,
        "drift_quarter_lags": [_f(v) for v in est["wlag"]] if est.get("ok") else None,
        "drift_quarter_z": [_f(v) for v in est["wz"]] if est.get("ok") else None,
        "token_end": _f(tok[:, 1].max()) if len(tok) else None,
        "rttm_end": _f(seg_arr[:, 1].max()) if len(seg_arr) else None,
    }
    return turns, ep


def read_diarization_merged(path):
    """Reference word-level output, for validating assign_speakers."""
    rows = []
    with open(path) as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            rows.append(json.loads(line))
    return rows
