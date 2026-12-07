# Filtering with `where=`

Every method that selects rows takes the same `where=` argument:
`search_episodes`, `iterate_episodes`, `search_podcasts`, `episodes_frame`,
`podcasts_frame`, `turns_frame`, `iter_turns_frames`, `transcripts_frame`,
`words_frame` and the person tables. It filters on any column the table has,
including columns sporc has never heard of, so a derived corpus can filter on
its own labels without changes to sporc.

```python
from sporc import SPORCDataset

ds = SPORCDataset(parquet_dir="/path/to/dataset")

eps = ds.episodes_frame(
    ["episode_id", "topic_type", "episode_date"],
    where={
        "topic_type": "mental_health",              # equals
        "language": ["en", "en-us"],                # any of
        "duration_seconds": (600, None),            # range, inclusive; None is open
        "ep_subtopics": "sleep",                    # list column: contains
        "transcript_model": {"is_null": False},
    },
    start_date="2020-03-01", end_date="2021-06-30",
)
```

## The forms a filter takes

| Value | Means |
|---|---|
| `"x"`, `3`, `True` | equals |
| `["a", "b"]` (or a set, numpy array, Series) | any of |
| `(lo, hi)` | `lo <= value <= hi`; either end can be `None` |
| `None` | is null |
| `{"op": operand, ...}` | spelled out; every key must hold |

The spelled-out operations are `eq`, `ne`, `in`, `not_in`, `gt`, `ge`, `lt`,
`le`, `contains` (case-insensitive substring) and `is_null` (`True` or
`False`). `not_in` leaves out nulls as well as the listed values.

On a list-typed column such as `ep_subtopics` or `host_names`, a bare value
means "the list contains it", a list means "contains any of these", and
`not_in` means "contains none of them". `is_null` is true for both a null and
an empty list.

Column names are checked before anything is read. A misspelt one raises
`ValueError` naming the closest real columns; otherwise it would match nothing,
and an empty result is easy to mistake for a finding.

## Dates

`start_date` and `end_date` bound `episode_date` by default; `date_column=`
points them at another column. They accept a `datetime`, a `pandas.Timestamp`
or a string, and the column itself can hold a millisecond epoch as a string
(SPoRC's `episode_date`), an ISO-8601 string, an integer epoch in seconds or
milliseconds, or an Arrow timestamp. A bare date as `end_date` covers that
whole day, so `end_date="2020-05-01"` keeps an episode published at 23:30 on
the first of May.

Parsing a ten-million-row date column takes a few seconds, so the parsed
values are cached next to the catalog and later sessions skip it.

## Filtering episodes by their podcast

`podcast_where=` applies the same language to the podcast catalog and keeps the
episodes of the podcasts that pass:

```python
fringe = ds.episodes_frame(["episode_id"],
                           podcast_where={"derived_category": "fringe"})
```

## Filtering turns by their episode

The tree readers take `episode_filter=`, a dict of anything `search_episodes`
accepts. Only the row groups of the matching episodes' podcasts are read.

```python
turns = ds.turns_frame(
    ["episode_id", "speaker", "turn_text"],
    where={"block_kind": "content"},
    episode_filter={"where": {"topic_type": "nutrition"},
                    "start_date": "2020-03-01"},
)
```

A turn-level `where` is pushed into the Parquet scan where it can be, so row
groups whose statistics rule it out are skipped and rows that fail it are never
materialised. `contains` and filters on list columns run after the read.

## Objects or frames

`search_episodes(where=...)` returns `Episode` objects; each one reads its
podcast's row group when built, so pass `max_episodes=` for anything large.
`episodes_frame(where=...)` reads only the catalog and returns a DataFrame;
use it for counting, joining and plotting.
`iterate_episodes(**criteria)` builds the objects one at a time and never
holds more than one batch of keys in memory.

Columns a dataset adds to its catalogs are on the objects too, through `extra`
and `get()`:

```python
ep = ds.search_episodes(max_episodes=1, where={"topic_type": "sleep"})[0]
ep.get("topic_type"), ep.extra["ep_subtopics"]
```
