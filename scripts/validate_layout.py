#!/usr/bin/env python
"""
Check that a directory is a well-formed SPoRC-layout dataset.

Run it before handing over a dataset built in this layout, whether a new SPoRC
release or a derived corpus. It checks what the sporc package relies on but
cannot check cheaply at load time:

- the catalogs exist, have their required columns, and have unique ids;
- every id that refers to another table resolves (episodes to podcasts, turns
  to episodes, speakers to persons, ...);
- the shard map is right: every entry names a part file and row group that
  exist, the podcasts mapped into a row group neither overlap nor run past
  its end, each holds only its own podcast's rows, and no row group is left
  unmapped;
- the optional person layer is consistent: unique person ids, no dangling
  references, and no person scoped to one show appearing on two;
- manifest.json lists every metadata file.

Uses pyarrow only, not the sporc package, so it gives the same answer whatever
version of sporc is installed.

    python scripts/validate_layout.py /path/to/dataset
    python scripts/validate_layout.py /path/to/dataset --quick   # skip tree scans
    python scripts/validate_layout.py /path/to/dataset --json report.json

Exits 1 if any check fails, 0 otherwise. Warnings do not fail the run.
"""

import argparse
import json
import os
import sys
import time
from collections import defaultdict

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

TREE_DIRS = {
    "episodes": "episodes",
    "turns_text": "turns/text",
    "turns_metrics": "turns/metrics",
    "acoustics": "acoustics",
    "words": "turns/words",
}

REQUIRED_CATALOGS = {
    "podcast_catalog": ("podcast_id", "pod_title", "rss_url"),
    "episode_catalog": ("episode_id", "podcast_id", "ep_title", "mp3_url",
                        "duration_seconds"),
    "category_index": ("category", "podcast_id"),
    "hostname_index": ("hostname", "podcast_id"),
    "shard_map": ("podcast_id", "tree", "part", "row_group", "num_rows"),
}

REQUIRED_TREE_COLUMNS = {
    "episodes": ("episode_id", "podcast_id"),
    "turns_text": ("episode_id", "podcast_id", "speaker", "turn_text",
                   "start_time", "end_time", "duration", "turn_count"),
    "turns_metrics": ("episode_id", "turn_count"),
    "acoustics": ("episode_id", "podcast_id", "turn_count"),
    "words": ("episode_id", "podcast_id", "turn_count", "word", "start",
              "end"),
}

PERSON_LAYER = {
    "speakers": ("episode_id", "podcast_id", "label", "person_id", "role"),
    "persons": ("person_id", "name"),
    "appearances": ("episode_id", "podcast_id", "person_id", "role"),
    "person_shows": ("person_id", "podcast_id"),
    "speaker_embeddings": ("episode_id", "label", "embedding"),
}

KNOWN_SCOPES = {"show", "name", "cross_show", "cross_show_text"}


class Report:
    def __init__(self):
        self.items = []

    def _add(self, level, check, message):
        self.items.append({"level": level, "check": check, "message": message})
        print(f"{level:5s} {check}: {message}", flush=True)

    def ok(self, check, message):
        self._add("OK", check, message)

    def warn(self, check, message):
        self._add("WARN", check, message)

    def error(self, check, message):
        self._add("ERROR", check, message)

    @property
    def failed(self):
        return any(i["level"] == "ERROR" for i in self.items)


def _sample(values, n=5):
    values = sorted(values)[:n]
    return ", ".join(repr(v) for v in values)


def _ids(table, column):
    return set(table.column(column).drop_null().to_pylist())


def _check_unique(report, name, table, keys):
    if len(keys) == 1:
        col = table.column(keys[0])
        if col.null_count:
            report.error(name, f"{col.null_count:,} null {keys[0]} value(s)")
        distinct = pc.count_distinct(col).as_py()
        dupes = table.num_rows - col.null_count - distinct
    else:
        grouped = table.select(list(keys)).group_by(list(keys)).aggregate([])
        dupes = table.num_rows - grouped.num_rows
    if dupes:
        report.error(name, f"{dupes:,} duplicate {'/'.join(keys)} row(s)")
    else:
        report.ok(name, f"{'/'.join(keys)} unique over {table.num_rows:,} rows")


def _check_columns(report, name, columns, required):
    missing = [c for c in required if c not in columns]
    if missing:
        report.error(name, f"missing required column(s) {missing}")
        return False
    return True


def _shard_map_path(meta, report):
    """
    The shard map to check: format 2's ``shard_map_v2.parquet`` if present,
    else format 1's ``shard_map.parquet``.
    """
    v2 = os.path.join(meta, "shard_map_v2.parquet")
    v1 = os.path.join(meta, "shard_map.parquet")
    if os.path.exists(v2):
        if os.path.exists(v1):
            report.warn("shard_map", "both shard_map_v2.parquet and "
                        "shard_map.parquet exist; sporc 1.4.1 and later read "
                        "the first, older versions the second. Ship one.")
        return v2
    if os.path.exists(v1):
        return v1
    report.error("shard_map", "metadata/shard_map_v2.parquet (format 2) or "
                 "metadata/shard_map.parquet (format 1) is required")
    return None


def check_catalogs(root, report):
    meta = os.path.join(root, "metadata")
    tables = {}
    for name, required in REQUIRED_CATALOGS.items():
        path = os.path.join(meta, f"{name}.parquet")
        if name == "shard_map":
            path = _shard_map_path(meta, report)
            if path is None:
                continue
        if not os.path.exists(path):
            report.error(name, f"metadata/{name}.parquet is missing")
            continue
        cols = pq.read_schema(path).names
        if not _check_columns(report, name, cols, required):
            continue
        read = list(required)
        if name == "shard_map" and "row_offset" in cols:
            read.append("row_offset")
        tables[name] = pq.read_table(path, columns=read)
        if name == "shard_map":
            tables["_shard_map_format"] = (
                2 if path.endswith("shard_map_v2.parquet") else 1)

    pods = tables.get("podcast_catalog")
    eps = tables.get("episode_catalog")
    if pods is not None:
        _check_unique(report, "podcast_catalog", pods, ["podcast_id"])
    if eps is not None:
        _check_unique(report, "episode_catalog", eps, ["episode_id"])
    if pods is not None and eps is not None:
        known = _ids(pods, "podcast_id")
        dangling = _ids(eps, "podcast_id") - known
        if dangling:
            report.error("episode_catalog", f"{len(dangling):,} podcast_id(s) "
                         f"not in podcast_catalog, e.g. {_sample(dangling)}")
        else:
            report.ok("episode_catalog", "every podcast_id is in podcast_catalog")
        for name in ("category_index", "hostname_index"):
            t = tables.get(name)
            if t is None:
                continue
            dangling = _ids(t, "podcast_id") - known
            if dangling:
                report.error(name, f"{len(dangling):,} podcast_id(s) not in "
                             f"podcast_catalog, e.g. {_sample(dangling)}")
    return tables


def check_shard_map(root, report, tables, scan=None):
    """
    Check the shard map against the part files. With *scan* (a dict), also
    read each part's id columns into it while the file is open.
    """
    smap = tables.get("shard_map")
    if smap is None:
        return {}
    _check_unique(report, "shard_map", smap, ["podcast_id", "tree"])
    pods = tables.get("podcast_catalog")
    if pods is not None:
        dangling = _ids(smap, "podcast_id") - _ids(pods, "podcast_id")
        if dangling:
            report.error("shard_map", f"{len(dangling):,} podcast_id(s) not in "
                         f"podcast_catalog, e.g. {_sample(dangling)}")

    unknown = set(smap.column("tree").to_pylist()) - set(TREE_DIRS)
    if unknown:
        report.error("shard_map", f"unknown tree name(s) {sorted(unknown)}")

    by_part = defaultdict(list)
    for row in smap.to_pylist():
        if row["tree"] in TREE_DIRS:
            if row.get("row_offset") is None:
                row["row_offset"] = 0
            by_part[(row["tree"], row["part"])].append(row)

    trees_seen = sorted({t for t, _ in by_part})
    for tree in trees_seen:
        t0 = time.time()
        parts = sorted(p for t, p in by_part if t == tree)
        directory = os.path.join(root, TREE_DIRS[tree])
        on_disk = {f for f in os.listdir(directory)
                   if f.endswith(".parquet")} if os.path.isdir(directory) else set()
        errors = 0
        schemas = {}
        n_groups = 0
        for part in parts:
            path = os.path.join(directory, part)
            if part not in on_disk:
                report.error(f"shard_map[{tree}]", f"{TREE_DIRS[tree]}/{part} "
                             "is in the shard map but not on disk")
                errors += 1
                continue
            # One footer parse per part. At thousands of row groups a footer
            # takes seconds to decode, so it is not opened again for the
            # schema or the id scan.
            pf = pq.ParquetFile(path)
            meta = pf.metadata
            schema = pf.schema_arrow
            schemas[part] = schema
            pid_col = schema.get_field_index("podcast_id")
            runs = defaultdict(list)
            for row in by_part[(tree, part)]:
                rg = row["row_group"]
                if rg >= meta.num_row_groups:
                    report.error(f"shard_map[{tree}]", f"{part} has no row group "
                                 f"{rg} (podcast {row['podcast_id']})")
                    errors += 1
                    continue
                runs[rg].append((row["row_offset"], row["num_rows"],
                                 row["podcast_id"]))
            n_groups += len(runs)
            for rg, rs in runs.items():
                errors += _check_runs(report, tree, part, rg, sorted(rs),
                                      meta.row_group(rg), pid_col)
            unmapped = meta.num_row_groups - len(runs)
            if unmapped:
                report.warn(f"shard_map[{tree}]", f"{part}: {unmapped} row "
                            "group(s) not in the shard map; their rows are "
                            "unreachable")
            if scan is not None:
                errors += _scan_part(report, tree, part, pf, runs, scan)
        stray = on_disk - set(parts)
        if stray:
            report.warn(f"shard_map[{tree}]", f"{len(stray)} part file(s) on "
                        f"disk not in the shard map, e.g. {_sample(stray, 3)}")
        if schemas:
            first = next(iter(schemas.values()))
            if not _check_columns(report, f"tree[{tree}]", first.names,
                                  REQUIRED_TREE_COLUMNS[tree]):
                errors += 1
            differing = [p for p, s in schemas.items()
                         if s.remove_metadata() != first.remove_metadata()]
            if differing:
                report.warn(f"tree[{tree}]", f"{len(differing)} part(s) have a "
                            f"different schema from {parts[0]}, e.g. "
                            f"{_sample(differing, 3)}")
        n_pods = sum(len(by_part[(tree, p)]) for p in parts)
        if n_groups != n_pods and tables.get("_shard_map_format") == 1:
            report.error(f"shard_map[{tree}]", "row groups are shared between "
                         "podcasts, but the map is shard_map.parquet. sporc "
                         "before 1.4 reads that name and ignores row_offset, "
                         "so it would return whole row groups as one podcast. "
                         "Write it as shard_map_v2.parquet (format 2).")
            errors += 1
        if not errors:
            shape = ("one row group each" if n_groups == n_pods
                     else f"packed into {n_groups:,} row groups")
            report.ok(f"shard_map[{tree}]", f"{len(parts)} part(s), "
                      f"{n_pods:,} podcasts, {shape} "
                      f"({time.time() - t0:.0f}s)")
    return {t: sorted(p for tt, p in by_part if tt == t) for t in trees_seen}


def _check_runs(report, tree, part, rg, runs, group, pid_col):
    """
    Check the podcasts mapped into one row group against its metadata.

    *runs* is ``(row_offset, num_rows, podcast_id)`` sorted by offset. They
    must not overlap or run past the end of the group. Rows they leave out are
    unreachable, which is worth a warning but breaks nothing.
    """
    where = f"{part} row group {rg}"
    errors = 0
    at = 0
    for off, n, pid in runs:
        if off < at:
            report.error(f"shard_map[{tree}]", f"{where}: podcast {pid!r} at "
                         f"row {off:,} overlaps the podcast before it")
            errors += 1
        at = max(at, off + n)
    covered = sum(n for _o, n, _p in runs)
    if at > group.num_rows:
        report.error(f"shard_map[{tree}]", f"{where}: map says {at:,} rows, "
                     f"file has {group.num_rows:,}")
        errors += 1
    elif covered < group.num_rows:
        report.warn(f"shard_map[{tree}]", f"{where}: "
                    f"{group.num_rows - covered:,} row(s) not covered by the "
                    "shard map are unreachable")
    if pid_col >= 0:
        stats = group.column(pid_col).statistics
        if stats is not None and stats.has_min_max:
            pids = [p for _o, _n, p in runs]
            if len(runs) == 1 and not (stats.min == stats.max == pids[0]):
                report.error(f"shard_map[{tree}]", f"{where} holds podcast_id "
                             f"{stats.min!r}..{stats.max!r}, map says "
                             f"{pids[0]!r}")
                errors += 1
            elif len(runs) > 1 and not (stats.min <= min(pids)
                                        and max(pids) <= stats.max):
                report.error(f"shard_map[{tree}]", f"{where} holds podcast_id "
                             f"{stats.min!r}..{stats.max!r}, outside the "
                             f"mapped {min(pids)!r}..{max(pids)!r}")
                errors += 1
    return errors


def _scan_part(report, tree, part, pf, runs, scan):
    """
    Read a part's id columns once: collect the ids for the reference checks
    and, where row groups are shared, check every row belongs to the podcast
    the shard map puts there.
    """
    names = pf.schema_arrow.names
    cols = [c for c in ("episode_id", "podcast_id", "person_id")
            if c in names and (c != "person_id" or tree == "turns_text")]
    if not cols:
        return 0
    table = pf.read(columns=cols)
    for c in cols:
        if c != "podcast_id":
            scan.setdefault(tree, {}).setdefault(c, set()).update(
                pc.unique(table.column(c).drop_null()).to_pylist())

    shared = {rg: rs for rg, rs in runs.items() if len(rs) > 1}
    if not shared or "podcast_id" not in cols:
        return 0
    meta = pf.metadata
    base, at = [], 0
    for g in range(meta.num_row_groups):
        base.append(at)
        at += meta.row_group(g).num_rows
    enc = pc.dictionary_encode(table.column("podcast_id")).combine_chunks()
    actual = enc.indices.to_numpy(zero_copy_only=False)
    code = {v: i for i, v in enumerate(enc.dictionary.to_pylist())}
    bad = []
    for rg, rs in shared.items():
        for off, n, pid in rs:
            lo = base[rg] + off
            if pid not in code or (actual[lo:lo + n] != code[pid]).any():
                bad.append(pid)
    if bad:
        report.error(f"shard_map[{tree}]", f"{part}: {len(bad):,} podcast(s) "
                     "whose mapped rows hold another podcast_id, e.g. "
                     f"{_sample(bad)}")
        return 1
    return 0


def check_trees(root, report, tables, scan, quick):
    eps = tables.get("episode_catalog")
    if eps is None or quick:
        return
    known = _ids(eps, "episode_id")
    for tree in ("episodes", "turns_text", "acoustics", "turns_metrics",
                 "words"):
        ids = scan.get(tree, {}).get("episode_id")
        if ids is None:
            continue
        dangling = ids - known
        if dangling:
            report.error(f"tree[{tree}]", f"{len(dangling):,} episode_id(s) not "
                         f"in episode_catalog, e.g. {_sample(dangling)}")
        else:
            report.ok(f"tree[{tree}]", f"{len(ids):,} episodes, all in the "
                      "catalog")


def check_person_layer(root, report, tables, scan, quick):
    meta = os.path.join(root, "metadata")
    layer = {}
    for name, required in PERSON_LAYER.items():
        path = os.path.join(meta, f"{name}.parquet")
        if not os.path.exists(path):
            continue
        cols = pq.read_schema(path).names
        if not _check_columns(report, name, cols, required):
            continue
        read = [c for c in cols if c != "embedding"]
        layer[name] = pq.read_table(path, columns=read)
    if not layer:
        return

    persons = layer.get("persons")
    person_ids = None
    if persons is not None:
        _check_unique(report, "persons", persons, ["person_id"])
        person_ids = _ids(persons, "person_id")
        if "scope" in persons.column_names:
            scopes = set(persons.column("scope").drop_null().to_pylist())
            odd = scopes - KNOWN_SCOPES
            if odd:
                report.warn("persons", f"scope value(s) sporc does not know: "
                            f"{sorted(odd)}; they are treated as cross-show")
    elif any(n in layer for n in ("speakers", "appearances")):
        report.warn("persons", "no persons.parquet: person names fall back to "
                    "the speakers table, and scope is unknown")

    eps = tables.get("episode_catalog")
    ep_to_pod = None
    if eps is not None:
        ep_to_pod = eps.select(["episode_id", "podcast_id"])

    for name in ("speakers", "appearances", "person_shows",
                 "speaker_embeddings"):
        t = layer.get(name)
        if t is None:
            continue
        keys = {"speakers": ["episode_id", "label"],
                "appearances": ["episode_id", "person_id"],
                "person_shows": ["person_id", "podcast_id"],
                "speaker_embeddings": ["episode_id", "label"]}[name]
        _check_unique(report, name, t, keys)
        if person_ids is not None and "person_id" in t.column_names:
            dangling = _ids(t, "person_id") - person_ids
            if dangling:
                report.error(name, f"{len(dangling):,} person_id(s) not in "
                             f"persons.parquet, e.g. {_sample(dangling)}")
            else:
                report.ok(name, "every non-null person_id is in persons")
        if ep_to_pod is not None and "episode_id" in t.column_names:
            dangling = _ids(t, "episode_id") - set(
                ep_to_pod.column("episode_id").to_pylist())
            if dangling:
                report.error(name, f"{len(dangling):,} episode_id(s) not in "
                             f"episode_catalog, e.g. {_sample(dangling)}")
            if "podcast_id" in t.column_names:
                joined = t.select(["episode_id", "podcast_id"]).join(
                    ep_to_pod, "episode_id", right_suffix="_catalog")
                wrong = joined.filter(pc.not_equal(
                    joined.column("podcast_id"),
                    joined.column("podcast_id_catalog"))).num_rows
                if wrong:
                    report.error(name, f"{wrong:,} row(s) whose podcast_id "
                                 "disagrees with the episode catalog")

    emb_path = os.path.join(meta, "speaker_embeddings.parquet")
    if "speaker_embeddings" in layer:
        col = pq.read_table(emb_path, columns=["embedding"]).column("embedding")
        if not (pa.types.is_fixed_size_list(col.type)
                or pa.types.is_list(col.type)
                or pa.types.is_large_list(col.type)):
            report.error("speaker_embeddings", f"embedding is {col.type}, not "
                         "a list of floats")
        elif not pa.types.is_fixed_size_list(col.type):
            lengths = set(pc.unique(pc.list_value_length(col)).to_pylist())
            if len(lengths) > 1:
                report.error("speaker_embeddings", "embeddings differ in "
                             f"length: {sorted(lengths)[:5]}")
            else:
                report.ok("speaker_embeddings", f"{len(col):,} embeddings of "
                          f"dimension {lengths.pop() if lengths else 0}")

    # Show-scoped identities must stay on one show.
    if persons is not None and "scope" in persons.column_names:
        scoped = set(persons.filter(pc.equal(persons.column("scope"),
                                             "show")).column("person_id")
                     .to_pylist())
        source = layer.get("appearances") or layer.get("speakers")
        if scoped and source is not None:
            sub = source.filter(pc.is_in(source.column("person_id"),
                                         value_set=pa.array(sorted(scoped))))
            per = sub.group_by("person_id").aggregate(
                [("podcast_id", "count_distinct")])
            multi = per.filter(pc.greater(
                per.column("podcast_id_count_distinct"), 1))
            if multi.num_rows:
                report.error("persons", f"{multi.num_rows:,} person(s) with "
                             "scope 'show' appear on more than one podcast, "
                             f"e.g. {_sample(multi.column('person_id').to_pylist())}")
            else:
                report.ok("persons", f"{len(scoped):,} show-scoped person(s), "
                          "each on one podcast")

    # turns/text.person_id, when present, must resolve too.
    if person_ids is not None and not quick:
        ids = scan.get("turns_text", {}).get("person_id")
        if ids is not None:
            dangling = ids - person_ids
            if dangling:
                report.error("tree[turns_text]", f"{len(dangling):,} person_id(s) "
                             f"not in persons.parquet, e.g. {_sample(dangling)}")
            else:
                report.ok("tree[turns_text]", f"{len(ids):,} distinct person_ids, "
                          "all in persons")


def check_manifest(root, report):
    path = os.path.join(root, "manifest.json")
    if not os.path.exists(path):
        report.warn("manifest", "no manifest.json")
        return
    try:
        with open(path) as f:
            manifest = json.load(f)
    except ValueError as e:
        report.error("manifest", f"manifest.json is not valid JSON: {e}")
        return
    if os.path.exists(os.path.join(root, "metadata", "shard_map_v2.parquet")):
        need = str(manifest.get("sporc_min_version") or "0")
        have = tuple(int("".join(c for c in p if c.isdigit()) or 0)
                     for p in need.split("."))
        if have < (1, 4, 1):
            report.error("manifest", "a format-2 dataset (shard_map_v2.parquet) "
                         "needs sporc_min_version of at least 1.4.1, so that "
                         f"older readers refuse it; it says {need!r}")
        else:
            report.ok("manifest", f"format 2, sporc_min_version {need}")
    listed = json.dumps(manifest)
    meta = os.path.join(root, "metadata")
    unlisted = [n for n in sorted(os.listdir(meta))
                if n.endswith(".parquet") and not n.startswith("_")
                and n not in listed]
    if unlisted:
        report.warn("manifest", f"{len(unlisted)} metadata file(s) not listed: "
                    f"{_sample(unlisted, 8)}")
    else:
        report.ok("manifest", "lists every metadata file")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("data_dir")
    ap.add_argument("--quick", action="store_true",
                    help="skip the checks that scan whole trees")
    ap.add_argument("--json", help="also write the report here as JSON")
    args = ap.parse_args(argv)

    root = os.path.abspath(args.data_dir)
    if not os.path.isdir(os.path.join(root, "metadata")):
        print(f"ERROR {root} has no metadata/ directory", file=sys.stderr)
        return 1

    t0 = time.time()
    report = Report()
    tables = check_catalogs(root, report)
    scan = None if args.quick else {}
    check_shard_map(root, report, tables, scan)
    check_trees(root, report, tables, scan or {}, args.quick)
    check_person_layer(root, report, tables, scan or {}, args.quick)
    check_manifest(root, report)

    n_err = sum(i["level"] == "ERROR" for i in report.items)
    n_warn = sum(i["level"] == "WARN" for i in report.items)
    print(f"\n{'FAILED' if n_err else 'PASSED'}: {n_err} error(s), {n_warn} "
          f"warning(s) in {time.time() - t0:.0f}s")
    if args.json:
        with open(args.json, "w") as f:
            json.dump({"data_dir": root, "passed": not n_err,
                       "items": report.items}, f, indent=2)
    return 1 if n_err else 0


if __name__ == "__main__":
    sys.exit(main())
