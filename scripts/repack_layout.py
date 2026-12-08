#!/usr/bin/env python
"""
Make a format-2 copy of a dataset: the same content with packed row groups.

Rewrites the trees named with --trees (by default only ``episodes``) using
:mod:`sporc.layout`, writes ``metadata/shard_map_v2.parquet`` in place of
``shard_map.parquet``, and updates ``manifest.json``. Everything else is
hard-linked from the source when it is a Parquet or DuckDB file on the same
filesystem, and copied otherwise, so the new release costs disk only for the
rewritten trees and editing its README cannot change the source's.

    python scripts/repack_layout.py SRC DEST --version v0.4.1
    python scripts/repack_layout.py SRC DEST --trees episodes turns_text

The source is only read. DEST must not exist; the copy is built in
DEST.building and renamed when complete. Before the rename every rewritten
tree is checked against the source: the same podcasts with the same row
counts, and the same episode_id sequence row for row.
"""

import argparse
import glob
import json
import os
import shutil
import sys
import time

import pyarrow.compute as pc
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sporc import layout  # noqa: E402
from sporc.shard_map import TREE_DIRS  # noqa: E402

LINKABLE = (".parquet", ".duckdb")


def _source_map(src):
    """The source's shard-map rows, from whichever map it has."""
    for fmt in (2, 1):
        path = os.path.join(src, "metadata", layout.SHARD_MAP_FILES[fmt])
        if os.path.exists(path):
            return path, pq.read_table(path).to_pylist()
    raise SystemExit(f"{src} has no shard map")


def _place(src_file, dest_file, copy):
    os.makedirs(os.path.dirname(dest_file), exist_ok=True)
    if not copy and src_file.endswith(LINKABLE):
        try:
            os.link(src_file, dest_file)
            return "linked"
        except OSError:
            pass
    shutil.copy2(src_file, dest_file)
    return "copied"


def _episode_ids(root, tree, rows):
    """A tree's episode_id column in shard-map order, one part at a time."""
    rows = sorted(rows, key=lambda r: (r["part"], r["row_group"],
                                       r.get("row_offset") or 0))
    out = []
    parts = {}
    for r in rows:
        parts.setdefault(r["part"], []).append(r)
    for part in sorted(parts):
        pf = pq.ParquetFile(os.path.join(root, TREE_DIRS[tree], part))
        col = pf.read(columns=["episode_id"]).column(0)
        md = pf.metadata
        base, at = {}, 0
        for g in range(md.num_row_groups):
            base[g] = at
            at += md.row_group(g).num_rows
        for r in parts[part]:
            lo = base[r["row_group"]] + (r.get("row_offset") or 0)
            out.append(col.slice(lo, r["num_rows"]))
    return out


def _verify(src, dest, tree, old_rows, new_rows):
    old = {r["podcast_id"]: r["num_rows"] for r in old_rows}
    new = {r["podcast_id"]: r["num_rows"] for r in new_rows}
    if old != new:
        bad = [p for p in set(old) | set(new) if old.get(p) != new.get(p)]
        raise SystemExit(f"{tree}: {len(bad)} podcast(s) differ in row count, "
                         f"e.g. {bad[:5]}")
    import pyarrow as pa
    a = pa.chunked_array(_episode_ids(src, tree, old_rows))
    b = pa.chunked_array(_episode_ids(dest, tree, new_rows))
    if len(a) != len(b) or not pc.all(pc.equal(a, b)).as_py():
        raise SystemExit(f"{tree}: episode_id sequence differs from the source")
    print(f"[verify] {tree}: {len(new):,} podcasts, {len(b):,} rows, "
          "episode ids identical in order")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("src")
    ap.add_argument("dest")
    ap.add_argument("--version", help="version string for the new manifest")
    ap.add_argument("--trees", nargs="+", default=["episodes"],
                    choices=sorted(TREE_DIRS))
    ap.add_argument("--ordering",
                    help="the storage order, for the manifest, when the "
                    "source manifest's own description is missing or wrong")
    ap.add_argument("--copy", action="store_true",
                    help="copy unchanged files instead of hard-linking them")
    args = ap.parse_args(argv)

    src, dest = os.path.abspath(args.src), os.path.abspath(args.dest)
    if os.path.exists(dest):
        raise SystemExit(f"{dest} exists; pick a new name")
    stage = dest + ".building"
    shutil.rmtree(stage, ignore_errors=True)
    t0 = time.time()

    map_path, rows = _source_map(src)
    by_tree = {}
    for r in rows:
        by_tree.setdefault(r["tree"], []).append(r)
    rewrite = [t for t in args.trees if t in by_tree]
    skip_dirs = {os.path.join(src, TREE_DIRS[t]) for t in rewrite}

    placed = {"linked": 0, "copied": 0}
    for f in sorted(glob.glob(os.path.join(src, "**", "*"), recursive=True)):
        if not os.path.isfile(f) or (os.path.dirname(f) in skip_dirs
                                     and f.endswith(".parquet")):
            continue
        rel = os.path.relpath(f, src)
        name = os.path.basename(f)
        # sporc's own caches, the old map and the manifest are not carried.
        if rel.startswith("metadata/") and (
                name.startswith("_") or name in layout.SHARD_MAP_FILES.values()):
            continue
        if rel == "manifest.json":
            continue
        placed[_place(f, os.path.join(stage, rel), args.copy)] += 1
    print(f"[repack] {placed['linked']} file(s) linked, {placed['copied']} "
          "copied")

    new_rows = []
    for tree, tree_rows in sorted(by_tree.items()):
        if tree not in rewrite:
            new_rows += [dict(r, row_offset=r.get("row_offset") or 0)
                         for r in tree_rows]
            continue
        t = time.time()
        out = layout.repack_tree(src, tree,
                                 os.path.join(stage, TREE_DIRS[tree]),
                                 tree_rows)
        groups = len({(r["part"], r["row_group"]) for r in out})
        parts = len({r["part"] for r in out})
        print(f"[repack] {tree}: {len(out):,} podcasts in {groups:,} row "
              f"groups across {parts} parts ({time.time() - t:.0f}s)")
        _verify(src, stage, tree, tree_rows, out)
        new_rows += out

    smap_rel = f"metadata/{layout.SHARD_MAP_FILES[2]}"
    n = layout.write_shard_map(new_rows, os.path.join(stage, smap_rel))

    with open(os.path.join(src, "manifest.json")) as fh:
        manifest = json.load(fh)
    old_version = manifest.get("version")
    if args.version:
        manifest["version"] = args.version
    need = manifest.get("sporc_min_version") or "0"
    if layout._version_tuple(need) < layout._version_tuple(
            layout.MIN_SPORC_VERSION):
        manifest["sporc_min_version"] = layout.MIN_SPORC_VERSION
    # Keep whatever else the source recorded about its layout, minus the
    # descriptions packing makes untrue, and refresh the per-tree figures.
    old_layout = dict(manifest.get("layout") or {})
    for stale in ("style", "note"):
        old_layout.pop(stale, None)
    trees_info = old_layout.get("trees")
    if isinstance(trees_info, dict):
        for tree in rewrite:
            info = trees_info.get(tree)
            if not isinstance(info, dict):
                continue
            tree_rows = [r for r in new_rows if r["tree"] == tree]
            parts = glob.glob(os.path.join(stage, TREE_DIRS[tree],
                                           "*.parquet"))
            info.update(files=len(parts),
                        row_groups=len({(r["part"], r["row_group"])
                                        for r in tree_rows}),
                        bytes=sum(os.path.getsize(f) for f in parts))
    meta_info = old_layout.get("metadata")
    if isinstance(meta_info, dict) and "shard_map.parquet" in meta_info:
        meta_info.pop("shard_map.parquet")
        meta_info[layout.SHARD_MAP_FILES[2]] = {
            "bytes": os.path.getsize(os.path.join(stage, smap_rel)),
            "rows": n}
    manifest["layout"] = dict(old_layout, **{
        "format": layout.FORMAT_VERSION,
        "style": "sorted parts; packed row groups in "
                 + ", ".join(rewrite) + ", one podcast per row group elsewhere",
        "spec": "https://github.com/davidjurgens/sporc/blob/main/docs/layout-spec.md",
        "shard_map": smap_rel,
        "ordering": args.ordering or old_layout.get("ordering"),
        "packed_trees": {t: {"target_rows": layout.ROW_GROUP_TARGETS[t][0],
                             "target_bytes": layout.ROW_GROUP_TARGETS[t][1]}
                         for t in rewrite if layout.ROW_GROUP_TARGETS.get(t)},
        "repacked_from": old_version,
    })
    files = manifest.get("files")
    if isinstance(files, dict):
        files.pop("metadata/shard_map.parquet", None)
        files[smap_rel] = n
    elif isinstance(files, list):
        files = [f for f in files if f != "metadata/shard_map.parquet"]
        manifest["files"] = files + [smap_rel]
    all_files = [f for f in glob.glob(os.path.join(stage, "**", "*"),
                                      recursive=True) if os.path.isfile(f)]
    manifest["totals"] = {"files": len(all_files) + 1,
                          "bytes": sum(os.path.getsize(f) for f in all_files)}
    with open(os.path.join(stage, "manifest.json"), "w") as fh:
        json.dump(manifest, fh, indent=2)

    os.replace(stage, dest)
    print(f"[repack] {dest}: done in {time.time() - t0:.0f}s. Check it with "
          f"scripts/validate_layout.py {dest}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
