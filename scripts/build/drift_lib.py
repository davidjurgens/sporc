"""
Estimate the clock offset between an episode's transcript tokens and its RTTM.

SPoRC's transcripts and diarization were produced from separate downloads of
each episode. When a host serves dynamic ads, the two downloads differ, and the
speaker segments sit on a different clock from the words. This module measures
that offset from the two files alone, without the derived turns.

The estimate is the pause-boundary cross-correlation from the flow_of_argument
revision (``tmp/revision_2027/scripts/t3_sporc_drift.py`` in that project),
calibrated there on queue pairs whose alignment was proven by audio hashes.
The classification is stricter than that project's; see classify().

Token times are gap-free (each token runs until the next starts), so a pause
shows up as a long token. Tokens of at least 1 s are taken to be a word of about
0.4 s followed by a pause. RTTM pauses are gaps of at least 0.3 s between
segments. Both sets of boundaries become smoothed impulse trains at 0.1 s, and
the lag that best lines them up is found by FFT over +-300 s, for the whole
episode and for each quarter of its tokens. A quarter's estimate is kept only
when its robust peak z is at least 6.

Lag sign: a positive lag means the RTTM runs later than the tokens, so a
correction subtracts it from every segment time.
"""

import numpy as np

BIN = 0.1
MAXLAG = 300.0
ZMIN = 6.0
AGREE = 1.0       # seconds within which two estimates count as the same offset
ALIGNED_MAX = 2.0  # |lag| at or below this is no drift

CLASSES = ("aligned", "drift_consistent", "inconsistent", "unassessable")


def _edges_tokens(tok, dmin=1.0, head=0.4):
    tok = tok[np.argsort(tok[:, 0], kind="stable")]
    long_ = tok[(tok[:, 1] - tok[:, 0]) >= dmin]
    return np.r_[tok[0, 0], long_[:, 0] + head, long_[:, 1], tok[:, 1].max()]


def _edges_rttm(segs, gap=0.3):
    s = segs[np.argsort(segs[:, 0], kind="stable")]
    e = np.maximum.accumulate(s[:, 1])
    g = s[1:, 0] - e[:-1]
    return np.r_[s[0, 0], s[1:, 0][g >= gap], e[:-1][g >= gap], e[-1]]


_KERNEL = np.array([.25, .5, 1, .5, .25], np.float32)


def _train(edges, n):
    a = np.zeros(n, np.float32)
    idx = (np.asarray(edges) / BIN).astype(int)
    np.add.at(a, idx[(idx >= 0) & (idx < n)], 1)
    return np.convolve(a, _KERNEL, "same")


def _best_lag(x, y):
    xm, ym = x - x.mean(), y - y.mean()
    den = np.sqrt(float((xm ** 2).sum()) * float((ym ** 2).sum()))
    if den == 0:
        return float("nan"), float("nan")
    m = 1 << int(np.ceil(np.log2(2 * len(x))))
    c = np.fft.irfft(np.conj(np.fft.rfft(xm, m)) * np.fft.rfft(ym, m), m) / den
    k = int(MAXLAG / BIN)
    lags = np.r_[np.arange(0, k + 1), np.arange(-k, 0)]
    vals = np.r_[c[: k + 1], c[-k:]]
    i = int(np.argmax(vals))
    far = np.abs(lags - lags[i]) > int(2 / BIN)
    med = np.median(vals[far])
    mad = np.median(np.abs(vals[far] - med)) * 1.4826 + 1e-9
    return float(lags[i] * BIN), float((vals[i] - med) / mad)


def estimate(tok, segs):
    """
    Offset estimates for one episode.

    ``tok`` is an (n, 2) array of token (start, end) with empty tokens removed;
    ``segs`` an (m, 2) array of RTTM (start, end). Returns a dict with the
    whole-episode ``lag`` and ``z``, the four quarter lags ``wlag`` (NaN where
    the quarter's z fell short) and their ``wz``. Episodes too short to say
    anything (fewer than 50 tokens or 5 segments) return ``ok=False``.
    """
    if len(tok) < 50 or len(segs) < 5:
        return {"ok": False}
    n = int((max(tok[:, 1].max(), segs[:, 1].max()) + MAXLAG) / BIN) + 1
    ex, ey = _edges_tokens(tok), _edges_rttm(segs)
    y = _train(ey, n)
    lag, z = _best_lag(_train(ex, n), y)
    qs = np.quantile(tok[:, 0], [0, .25, .5, .75, 1])
    wlag, wz = [], []
    for a, b in zip(qs[:-1], qs[1:]):
        lo = int(max(a - MAXLAG, 0) / BIN)
        hi = min(int((b + MAXLAG) / BIN) + 1, n)
        lq, zq = _best_lag(_train(ex[(ex >= a) & (ex <= b)], n)[lo:hi], y[lo:hi])
        wlag.append(lq if zq >= ZMIN else float("nan"))
        wz.append(zq)
    return {"ok": True, "lag": lag, "z": z, "wlag": wlag, "wz": wz}


def classify(est):
    """
    Drift class, offset, and the shift to correct by, for one episode.

    Gather the whole-episode lag (when its z clears ZMIN) and every kept
    quarter lag. The value most other estimates agree with, within AGREE
    seconds, is the episode's offset.

    - ``unassessable``: fewer than two estimates.
    - ``inconsistent``: no two estimates agree, or they agree on a non-zero
      offset that fewer than two quarters support.
    - ``aligned``: two or more agree on an offset within ALIGNED_MAX of zero.
    - ``drift_consistent``: two or more *quarters* agree on a larger offset.

    The flow_of_argument rule accepted the whole-episode lag plus one quarter
    as drift. Those two are not independent, since the quarter is part of the
    episode, and pairing each of 400 episodes' tokens with another episode's
    RTTM, where no alignment exists, produced that pattern 41 times. Requiring
    two quarters brings the mismatched pairs down to 1 in 400; on the
    calibration pairs it still calls none of 36 aligned pairs drifted and
    catches 15 of 34 drifted ones, against 22 before. A spurious peak rarely
    lands within ALIGNED_MAX of zero (2 of the 400), so ``aligned`` keeps the
    looser rule.

    A drift_consistent episode is corrected only when there are at least three
    estimates and every one agrees with the offset. Given known shifts on 125
    aligned episodes, that rule recovered each shift it accepted to within
    0.4 s, and speaker labels then matched the unshifted build on a median of
    at least 99.97% of tokens. Its failure case is an ad inserted partway
    through an episode whose unshifted part yields no usable estimate: it
    shifted 3 of 125 such simulated episodes, putting the part that was right
    out by the same amount.

    Returns (class, offset or None, correct_by or None).
    """
    if not est.get("ok"):
        return "unassessable", None, None
    quarters = [v for v in est["wlag"] if v is not None and np.isfinite(v)]
    ests = ([est["lag"]] if (est.get("z") or 0) >= ZMIN else []) + quarters
    if len(ests) < 2:
        return "unassessable", None, None
    best = max(ests, key=lambda v: sum(abs(u - v) <= AGREE for u in ests))
    support = sum(abs(u - best) <= AGREE for u in ests)
    if support < 2:
        return "inconsistent", None, None
    offset = float(np.median([u for u in ests if abs(u - best) <= AGREE]))
    if abs(best) <= ALIGNED_MAX:
        return "aligned", offset, None
    if sum(abs(u - best) <= AGREE for u in quarters) < 2:
        return "inconsistent", None, None
    uniform = len(ests) >= 3 and support == len(ests)
    return "drift_consistent", offset, (offset if uniform else None)
