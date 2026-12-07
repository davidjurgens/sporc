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

Each tree is a set of part files holding many podcasts, one row group per
podcast, so reading one podcast is one row-group read. `metadata/shard_map.parquet`
says where each podcast is, one row per podcast per tree:

| Column | |
|---|---|
| `podcast_id` | |
| `tree` | `episodes`, `turns_text`, `turns_metrics`, `acoustics` or `words` |
| `part` | file name within the tree's directory |
| `row_group` | index of the podcast's row group in that file |
| `num_rows` | rows in it |

Write the shard map with one row group per tree. A podcast with no data in a
tree simply has no row for it.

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
  and `Turn.is_guest`. Co-hosts count as hosts.
- `block_kind`: `Episode.content_turns()` drops `inserted_ad`, `show_intro`,
  `show_outro` and `asr_loop`.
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

## Running the validator

```bash
python scripts/validate_layout.py /path/to/dataset            # everything
python scripts/validate_layout.py /path/to/dataset --quick    # skip tree scans
python scripts/validate_layout.py /path/to/dataset --json report.json
```

It needs only pyarrow, so the answer does not depend on which sporc is
installed. It exits 1 on any error; warnings do not fail it. On SPoRC 1.1
(1.1M episodes, 140 parts per tree) a full run takes about fifteen minutes.
