"""
Write metadata/episode_quality.parquet from the per-shard quality files.

``build_turns.py`` writes one quality row per episode it processed, next to
each shard of turns: how many token times had to be repaired, and the
transcript-to-diarization drift estimate. This collects them into the release,
sorted by podcast_id and then episode_id so the file compresses well and two
builds can be diffed row by row.

Run after build_turns.py. Refuses to run while any shard is missing a quality
file, since a partial table would look complete to anyone reading it.
"""

import glob
import os
import sys

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from buildconfig import load as _load_build_config

_CFG = _load_build_config()


def main():
    turns = sorted(glob.glob(os.path.join(_CFG.build, "turns_raw", "shard=*.parquet")))
    quality = sorted(glob.glob(os.path.join(_CFG.build, "quality", "shard=*.parquet")))
    names = {os.path.basename(p) for p in quality}
    missing = [p for p in turns if os.path.basename(p) not in names]
    if not quality or missing:
        raise SystemExit(f"{len(missing)} turn shards have no quality file; "
                         "finish build_turns.py first")

    tbl = pa.concat_tables(pq.read_table(p) for p in quality)
    order = pc.sort_indices(tbl, sort_keys=[("podcast_id", "ascending"),
                                            ("episode_id", "ascending")])
    tbl = tbl.take(order)
    dup = tbl.num_rows - len(set(tbl.column("episode_id").to_pylist()))
    if dup:
        raise SystemExit(f"{dup} episodes appear twice in the quality files")

    os.makedirs(_CFG.metadata(), exist_ok=True)
    out = _CFG.metadata("episode_quality.parquet")
    tmp = out + ".tmp"
    pq.write_table(tbl, tmp, compression="zstd")
    os.replace(tmp, out)

    counts = pc.value_counts(tbl.column("drift_class")).to_pylist()
    print(f"wrote {out}: {tbl.num_rows:,} episodes")
    for c in sorted(counts, key=lambda r: -r["counts"]):
        print(f"  {str(c['values']):18s} {c['counts']:>9,}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
