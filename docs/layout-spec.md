# Layout format 2

The on-disk format of a dataset with packed row groups. SPoRC and the corpora
derived from it follow this page so that one reader handles all of them.
`sporc.layout` is the reference writer, and `scripts/repack_layout.py` turns a
format-1 dataset into a format-2 one with the content unchanged. Build with
them rather than reimplementing this page; when the two disagree, the code is
right and this page has a bug.

[Building a dataset](custom-datasets.md) covers what a dataset contains. This
page covers only how the trees are laid out.

## Formats

| | Format 1 | Format 2 |
|---|---|---|
| Podcasts per row group | one | several, in contiguous runs |
| Shard map | `metadata/shard_map.parquet` | `metadata/shard_map_v2.parquet` |
| Oldest sporc that reads it | 1.1 | 1.4.1 |
| Example | SPoRC 1.1 | health-podcasts v0.4.1 |

The shard map's file name changes with the format because sporc before 1.4
ignores `row_offset`. Given a packed map under the old name, it would return a
whole row group as the podcast asked for, mixing in its neighbours' rows
without any error. Under the new name it opens the dataset and serves the
catalogs, which packing does not touch, but raises "shard_map.parquet is
missing" on its first read of episodes or turns.
A format-2 dataset must not also ship `shard_map.parquet`.

## Row groups

A podcast's rows are contiguous and lie inside one row group, which they may
share with other podcasts. A podcast is never split across row groups or part
files.

The writer fills a row group with whole podcasts in storage order. It closes
the group before a podcast that would take it past the tree's row target or
byte target. A podcast that alone exceeds a target gets a group to itself,
whatever its size.

| Tree | Target rows | Target bytes (in memory) |
|---|---|---|
| `episodes` | 512 | 32 MiB |
| `turns/text`, `turns/metrics`, `acoustics`, `turns/words` | one podcast per group | |

The byte target matters for `episodes`, where transcripts run from nothing to
hundreds of kilobytes: 512 rows of long transcripts would make one group too
big to read for a single podcast. Bytes are Arrow's in-memory size
(`Table.nbytes`), which is deterministic, unlike compressed size.

The turn trees stay at one podcast per row group because their podcasts are
already thousands of rows. Their footers are a few megabytes and decode in a
tenth of a second, and packing them made one-podcast reads slower. They may
still be written by the same writer, and their shard-map rows carry
`row_offset = 0`.

## Order

Rows are stored sorted by:

1. the dataset's cluster key, which groups related podcasts into the same
   parts: `primary_category` for SPoRC, `primary_subtopic` for the
   health-podcasts corpus;
2. `podcast_id`;
3. within a podcast, an order the dataset chooses and records in
   `manifest.json`. For new builds use `episode_date`, then `episode_id`
   (`pub_date_ts`, then `episode_id`, where the date is a timestamp column).

Repacking keeps the source's order exactly, so a format-2 copy of a format-1
dataset has the same rows in the same sequence.

## Part files

- Named `part-NNNN.parquet`, numbered from `part-0000` within each tree's
  directory.
- A new part starts before a row group that would take the part past 512 MiB
  in memory, which comes to roughly 128 MB on disk for transcript text. Parts
  break only between row groups.
- Every part of a tree has the same Arrow schema.

## Parquet writer settings

| Setting | Value |
|---|---|
| Format version | 2.6 |
| Compression | zstd, level 3 |
| Dictionary encoding | on (pyarrow falls back per column when it does not pay) |
| Statistics | on `podcast_id` and `episode_id` only |
| Page index | off |
| Data page size | 1 MiB |

The statistics are limited to the keys because statistics are what a reader
uses to skip row groups, and on every column they double the footer for
nothing: 1.29 MB against 0.70 MB on a packed episodes part of 5,479 podcasts.
zstd level 3 makes that part 140 MB rather than 155 MB at the default level
1, and takes about twice as long to write. These values are
`sporc.layout.WRITER_OPTIONS`.

## Columns

sporc reads columns by name, so their order does not matter to it, and a
tree's schema is whatever the dataset needs beyond the required columns in
[Building a dataset](custom-datasets.md#trees-and-the-shard-map). Use the types
`sporc.schema` lists for the columns it knows (`describe_columns("episodes_full")`
prints them), and put the required key columns first. Repacking keeps the
source schema unchanged.

## The shard map

`metadata/shard_map_v2.parquet`, one row per podcast per tree, written with
one row group per tree and rows sorted by tree, part, row group and offset:

| Column | Type | |
|---|---|---|
| `podcast_id` | string | |
| `tree` | string | `episodes`, `turns_text`, `turns_metrics`, `acoustics` or `words` |
| `part` | string | file name within the tree's directory |
| `row_group` | int64 | index of the row group holding the podcast |
| `row_offset` | int64 | the podcast's first row within that group; never null |
| `num_rows` | int64 | the podcast's rows |

`sporc.layout.write_shard_map` writes it.

## manifest.json

A format-2 dataset adds to the manifest:

```json
"sporc_min_version": "1.4.1",
"layout": {
  "format": 2,
  "spec": "https://github.com/davidjurgens/sporc/blob/main/docs/layout-spec.md",
  "shard_map": "metadata/shard_map_v2.parquet",
  "ordering": "primary_subtopic, podcast_id, pub_date_ts, episode_id",
  "packed_trees": {"episodes": {"target_rows": 512, "target_bytes": 33554432}}
}
```

From 1.4.1, sporc refuses to open a dataset whose `sporc_min_version` is newer
than itself. Older versions do not read the field, which is why the shard map
is renamed as well.

## Checking a dataset

`scripts/validate_layout.py` checks a format-2 dataset the same way as a
format-1 one. It also checks that each podcast's mapped rows carry only its own
`podcast_id`, that shared row groups appear only under `shard_map_v2.parquet`,
and that the manifest's `sporc_min_version` is at least 1.4.1.
