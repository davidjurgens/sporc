# Building a dataset in this layout

sporc reads any directory laid out like SPoRC, so a corpus derived from it, or
built the same way from other audio, gets the whole API: frames, filters, the
object model, SQL. This page is the format. `scripts/validate_layout.py`
checks a directory against it.

```
manifest.json
metadata/
    podcast_catalog.parquet      required
    episode_catalog.parquet      required
    category_index.parquet       required
    hostname_index.parquet       required
    shard_map.parquet            required once there are trees
                                 (shard_map_v2.parquet in format 2)
    speakers.parquet             optional: the person layer
    persons.parquet              optional
    person_shows.parquet         optional
    appearances.parquet          optional
    speaker_embeddings.parquet   optional
    ...                          anything else; it becomes a SQL view
episodes/part-*.parquet          the episodes tree, with transcripts
turns/text/part-*.parquet        turns
turns/metrics/part-*.parquet     optional
acoustics/part-*.parquet         optional
turns/words/part-*.parquet       optional: word timings
```

## Catalogs

| File | Required columns |
|---|---|
| `podcast_catalog` | `podcast_id` (unique), `pod_title`, `rss_url` |
| `episode_catalog` | `episode_id` (unique), `podcast_id`, `ep_title`, `mp3_url`, `duration_seconds` |
| `category_index` | `category`, `podcast_id` |
| `hostname_index` | `hostname`, `podcast_id` |

Every other column is kept. It can be filtered with `where=`, it appears in the
frames, and on the objects it is in `extra` and readable with `get()`. List
columns work: `where={"ep_subtopics": "sleep"}` means "contains". Dates can be a
millisecond epoch string, an ISO-8601 string, an integer epoch or an Arrow
timestamp.

The catalogs are copied once into memory-mapped Arrow files beside the Parquet,
or under `~/.cache/sporc/catalogs` when the dataset directory is read-only.
Set `SPORC_CACHE_DIR` to put them somewhere else. A catalog of ten million
episodes opens in a few seconds and costs memory only for what is read.

## Trees and the shard map

Each tree is a set of part files holding many podcasts. A podcast's rows are
contiguous and sit inside one row group, so reading one podcast is one
row-group read. `metadata/shard_map.parquet` (`shard_map_v2.parquet` in
[format 2](layout-spec.md)) says where each podcast is, one
row per podcast per tree:

| Column | |
|---|---|
| `podcast_id` | |
| `tree` | `episodes`, `turns_text`, `turns_metrics`, `acoustics` or `words` |
| `part` | file name within the tree's directory |
| `row_group` | index of the row group holding the podcast in that file |
| `num_rows` | the podcast's rows |
| `row_offset` | the podcast's first row within the row group; format 2 only |

Write the shard map with one row group per tree. A podcast with no data in a
tree simply has no row for it.

### Row-group size

SPoRC gives every podcast its own row group. That works at its scale, where a
podcast averages five episodes and a part file holds about a thousand podcasts.
It stops working when most podcasts are small. A Parquet footer has an entry
for every column of every row group, and pyarrow and DuckDB both decode the
whole footer to read anything from the file: a part of 5,000 one-podcast row
groups and 72 columns has a 60 MB footer that takes about two seconds to
decode, every time the file is opened.

So when most of your podcasts have few rows, pack several into each row group
and give each its `row_offset`. Fill a row group with whole podcasts in order
until it reaches a target size, and never split a podcast across two. Sort
podcasts by `podcast_id` within each part, so the row-group statistics on
`podcast_id` let pyarrow and DuckDB skip groups when they scan the files
directly.

The target trades footer size against how much a one-podcast read decodes.
Measured on one part of a corpus averaging 14 episodes per podcast:

| `episodes` part, 5,479 podcasts | Row groups | Footer | Footer decode | 100 podcasts read | File |
|---|---|---|---|---|---|
| one per podcast | 5,479 | 57 MB | 1.5 s | 0.07 s | 267 MB |
| up to 512 rows | 123 | 1.3 MB | 0.09 s | 1.4 s | 156 MB |
| up to 2,048 rows | 29 | 0.3 MB | 0.02 s | 5.9 s | 153 MB |

For `episodes`, which carries transcripts, cap groups by size as well as rows.
A one-podcast read decodes the podcast's whole group, so the size cap sets its
cost: `sporc.layout` closes an episodes group at 512 rows or 2 MiB in memory,
whichever comes first. On SPoRC, where transcripts are long, 512-row groups
made reading 1,000 random episodes take 121 s against 45 s with one podcast
per group; with the 2 MiB cap it comes to about 24 s. The
[format 2 spec](layout-spec.md#row-groups) has the measurements. The turn trees have far more rows per podcast, so their
footers stay small without packing: the same corpus's `turns/text` part of
742 one-podcast groups has a 2 MB footer that decodes in 0.08 s, and packing it
to 16,384-row groups made a 100-podcast read four times slower for no
noticeable gain. Pack a turn tree only if its footers run to tens of
megabytes.

A packed dataset is layout format 2: its shard map is
`metadata/shard_map_v2.parquet`, with `row_offset` on every row, and its
manifest says `"sporc_min_version": "1.4.1"`. The new file name keeps older
sporc versions, which ignore `row_offset`, from misreading it. The
[format 2 spec](layout-spec.md) has the exact rules, and `sporc.layout` and
`scripts/repack_layout.py` write it.

Required tree columns:

| Tree | Required columns |
|---|---|
| `episodes` | `episode_id`, `podcast_id` |
| `turns/text` | `episode_id`, `podcast_id`, `speaker` (list of labels), `turn_text`, `start_time`, `end_time`, `duration`, `turn_count` |
| `turns/metrics` | `episode_id`, `turn_count` |
| `acoustics` | `episode_id`, `podcast_id`, `turn_count` |
| `turns/words` | `episode_id`, `podcast_id`, `turn_count`, `word`, `start`, `end` |

Extra turn columns are carried onto `Turn.extra`. Three have a meaning sporc
knows:

- `inferred_speaker_role`: `host`, `co_host` and `guest` drive `Turn.is_host`
  and `Turn.is_guest`. Co-hosts count as hosts. For a turn with no role, write
  null or the `NO_INFERRED_ROLE` sentinel; `Turn.has_inferred_role` and the
  `has_inferred_role` column treat both as unlabelled, where a bare `notna()`
  would count the sentinel as a role.
- `block_kind`: the kind of audio the turn comes from, one value for each
  run of turns by one speaker; see [Segments](guides/segments.md). Use the
  names in `sporc.SEGMENT_KINDS` where they fit and your own where they do
  not, and leave a turn null when it was not labelled rather than calling it
  `content`. `Episode.content_turns()` drops `show_intro`, `show_outro` and
  `asr_loop`. It keeps `inserted_ad` unless asked to drop it, because the one
  builder that writes that value sets it on any block repeated across a show's
  episodes, re-released interviews included. Adverts confirmed some other way
  are `ad_read`. Describe your labels in the manifest's `segments` block.
- `person_id`: who spoke the turn, where the attribution is trusted.
  `person_turns()` prefers it to the speaker table.

`turns/words` may also carry `word_index`, `score` and `speaker`.

## The person layer

All optional. With none of it, sporc falls back to identifying speakers by the
inferred name, as for SPoRC.

| File | Required columns | Optional columns |
|---|---|---|
| `speakers` | `episode_id`, `podcast_id`, `label`, `person_id` (null when unattributed), `role` | `name`, `sec`, anything else |
| `persons` | `person_id` (unique), `name` | `name_normalized`, `scope`, `variants` (list) |
| `person_shows` | `person_id`, `podcast_id` | `role` |
| `appearances` | `episode_id`, `podcast_id`, `person_id`, `role` | `sec` |
| `speaker_embeddings` | `episode_id`, `label`, `embedding` (fixed-size list of float) | `podcast_id`, `person_id` |

`speakers` is one row per diarized voice per episode. It need not cover every
label: a build may leave out voices it has no reliable evidence for, such as a
label heard only inside overlapping speech, and should leave `person_id` and
`role` null wherever the attribution is not trusted. `appearances` is one row
per person per episode; leave it out and sporc derives it from `speakers`,
giving each person the role of their longest-speaking label. Role lives on the
appearance, not the person, because the same person hosts one show and guests
on another.

`person_id` is opaque to sporc. It is never parsed and only needs to be unique
within one release. `scope` is one of the following; the
[people guide](guides/people.md) covers what each changes for the API.

- `show`: established within one podcast and not known to be the same person
  elsewhere. A `show`-scoped id must not appear on two podcasts; the validator
  reports it as an error.
- `name`: a full name treated as one person wherever it occurs.
- `cross_show` and `cross_show_text`: corroborated across podcasts.

## manifest.json

At least `{"version": "...", "record_counts": {"podcasts": N, "episodes": M}}`.
List the metadata files under `files`, either as a list of paths or as a dict
keyed by path (with row counts, say); the validator warns about any it does
not find there.

A dataset with segment labels describes them in a `segments` block, which
`SPORCDataset.segment_typology` returns as it stands:

```json
"segments": {
  "column": "block_kind",
  "unit": "a run of consecutive turns by one diarized speaker",
  "labeller": "what made the labels, with a version or commit",
  "kinds": {"content": "the conversation itself",
            "show_intro": "recurring material in the first 5% of the episode"},
  "parameters": {"rep_threshold": 0.94, "rep_threshold_default": 0.35,
                 "fitted_on": "the cohort the threshold was fitted to"}
}
```

Only `kinds` has a fixed shape: each kind the column uses, mapped to what it
covers. Put any parameter fitted to this corpus under `parameters`, so that it
travels with the labels it produced. A threshold fitted on one corpus can mean
something different on another.

## Running the validator

```bash
python scripts/validate_layout.py /path/to/dataset            # everything
python scripts/validate_layout.py /path/to/dataset --quick    # skip tree scans
python scripts/validate_layout.py /path/to/dataset --json report.json
```

It needs only pyarrow, so the answer does not depend on which sporc is
installed. It exits 1 on any error; warnings do not fail it. A full run decodes
every part file's footer once and reads the id columns of every tree. On a
5M-episode corpus with 82 episode parts and 80 turn parts it took seven
minutes, most of it decoding the episodes footers, so a packed layout
validates faster too.
