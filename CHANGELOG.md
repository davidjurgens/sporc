# Changelog

## 1.6.0

Support for SPoRC 1.3, which rebuilds every speaker turn.

**`dominant_speaker`.** Turns gain a `dominant_speaker` field and the turns
frame a `dominant_speaker` column: the diarization label whose segments cover
the most of the turn's speech. On overlapping turns it can differ from
`primary_speaker`, which is only the first label listed, and in SPoRC 1.3 it
does on 22% of them. Segment grouping (`Episode.segments()`,
`sporc.filter_segments()`) uses it when it is present. Datasets without the
column read as before, with the field left as `None`.

**`episode_quality_frame()`.** `SPORCDataset.episode_quality_frame()` reads
`metadata/episode_quality.parquet`, one row per episode with turns. It gives
whether the episode's diarization runs on the same clock as its transcript
(`drift_class`), the estimated offsets, the shift the build applied
(`drift_corrected_by`), and the share of token times it had to repair. The
table is optional: releases before SPoRC 1.3 do not have it, and the call then
raises an error that says so. `sporc columns episode_quality` describes each
column.

`sporc.schema.ADDED_IN` records which columns arrived after the first
dataset version that has their table, so a column missing from an older
release can be told apart from one missing by mistake.

## 1.5.0

**Segments.** A dataset that labels each turn with a `block_kind` (the
conversation, a recorded intro or outro, an advert, an ASR loop) can now be
read and filtered by segment. `Episode.segments()` groups turns into runs by
one speaker with one kind, the unit the labels are assigned to.
`Episode.filtered_transcript()` returns the transcript with chosen kinds left
out, together with a record of what was left out: seconds per kind, speakers
removed entirely and speakers shortened. `sporc.filter_segments()` does the
same for a turns DataFrame and puts the record in `attrs["segment_filter"]`.
Leaving out adverts changes airtime and who appears in an episode at all, and
the record makes that visible instead of letting a filtered transcript pass
for a whole one.

Turns without a kind are unlabelled, which is not the same as `content`, and
every function takes `unlabeled="keep"`, `"drop"` or `"error"`.
`SEGMENT_KINDS` names the kinds the health-podcasts labeller writes, now
including `ad_read`. `SPORCDataset.segment_typology` returns the manifest's
`segments` block, where a dataset records its labeller and the parameters
fitted to it. SPoRC has no segment labels; filtering it keeps every turn and
says so.

## 1.4.2

`sporc.layout` closes an episodes row group at 2 MiB in memory instead of 32
MiB, still capped at 512 rows. A one-podcast read decodes the podcast's whole
group, and on SPoRC, whose transcripts are long, the 32 MiB groups made
fetching 1,000 random episodes' transcripts take 121 s against 45 s with one
podcast per group. Estimated from three parts, 2 MiB groups bring that to
about 24 s on SPoRC and from about 33 s to 12 s on the health-podcasts corpus,
for files about 2% larger. Nothing about the format changes: datasets written
with the old target are still format 2, and sporc 1.4.1 reads both.

## 1.4.1

**Layout format 2.** Packed row groups get a format of their own, written
down in `docs/layout-spec.md` and implemented in the new `sporc.layout`
module. Its shard map is `metadata/shard_map_v2.parquet`. 1.4.0 read
`row_offset` from `shard_map.parquet`, but every sporc before it ignores the
column there and would return a whole shared row group as one podcast without
complaint. Under the new name an older client still serves the catalogs,
which packing does not change, and raises on its first read of a tree. A
format-2 manifest says `"sporc_min_version": "1.4.1"`, and sporc now refuses
any dataset whose `sporc_min_version` is newer than itself.

The spec fixes everything a builder chooses: 512 rows or 32 MiB per episodes
row group, with no podcast split; one podcast per group for the turn trees;
parts of up to 512 MiB in memory named `part-NNNN.parquet`; zstd level 3;
statistics on `podcast_id` and `episode_id` only, which halves an episodes
footer; and the shard map's schema and order. `sporc.layout.TreeWriter` and
`pack_sorted` write it from sorted rows, and `scripts/repack_layout.py` makes a
format-2 copy of an existing dataset with the content unchanged. Files it does
not rewrite are hard-linked from the source, and it checks that the rewritten
trees hold the same episode ids in the same order.

`scripts/validate_layout.py` reads either map, rejects shared row groups under
the old name, and checks the manifest's `sporc_min_version` on a format-2
dataset.

## 1.4.0

Fixes and speedups from running sporc on a 5-million-episode derived corpus
(355K podcasts, most of them with a handful of episodes).

**Behaviour change: `inserted_ad` turns are content again.**
`NON_CONTENT_BLOCK_KINDS`, which `Episode.content_turns()` drops, no longer
includes `inserted_ad`. The one builder that writes that value sets it on any
block whose wording recurs in another episode of the same show. That catches
re-released and "best of" interviews along with adverts: of 24 such turns
sampled from that corpus, one was an advert and about 19 were ordinary
conversation. To drop them anyway,
pass `content_turns(NON_CONTENT_BLOCK_KINDS | {"inserted_ad"})`.

**Packed row groups.** The shard map may now carry a `row_offset` column, so a
dataset can put several podcasts in one row group instead of giving each its
own. At hundreds of thousands of small podcasts that matters more than
anything else here: a Parquet footer has an entry per row group per column,
and every reader decodes all of it to open the file. An episodes part with
5,479 one-podcast row groups has a 57 MB footer that takes about two seconds
to decode; packed into groups of up to 512 rows, the same part has a 1.3 MB
footer that decodes in 0.09 seconds, and the file is 40% smaller.
`docs/custom-datasets.md` has the format and measured sizes, and
`scripts/validate_layout.py` checks packed maps, including that each
podcast's rows hold only its own `podcast_id`. Datasets without the column
read as before; packed datasets need this version.

**Faster reads of some podcasts or episodes.** A tree read for part of a part
file (`turns_frame(episode_ids=...)`, `transcripts_frame`, `person_turns` and
the rest) now reads the mapped row groups directly, instead of a dataset scan
that tested an `isin` filter against every row group's statistics. On the
5M-episode corpus, turns for 1,000 random episodes went from 53 seconds to 23.

**The episode id index is kept between sessions.** When an episode lookup came
before anything that grouped the catalog, the id index was built but never
saved, so every new process rebuilt it: about 25 seconds at five million
episodes. Lookups of many ids also read the index into memory instead of
faulting in pages of the memory map one binary search at a time, which on NFS
took 3.5 seconds for a thousand ids and now takes a quarter of one.

**Episode objects.** Partitions are cached as Arrow, bounded by size as well
as count, and building one `Episode` converts one row rather than the whole
podcast's, transcripts included. `search_episodes()` and `get_all_episodes()`
build objects in file order and return them in the order asked for, so a
random sample no longer re-opens part files as it goes.

**Search without the index.** A corpus-wide `exact` or `regex` search, and
`concordance()`, run through DuckDB when it is installed. `concordance()`
stops scanning once it has `limit` hits; it used to scan everything and then
cut the list. On the 5M-episode corpus, a regex search with `limit=1000` took
70 seconds where it had taken 468, and `concordance(limit=100)` 24 where it
had taken 524.

**Fixes.**

- `add_speaker_columns()` counts co-hosts as hosts, as `Turn.is_host` does.
- `scripts/validate_layout.py` decodes each footer once instead of three
  times: 1,019 seconds on the 5M-episode corpus became 417.
- A list given to `subset=` accepts podcast ids of any shape. Entries were
  sorted into ids and titles by whether they looked like SPoRC's 12-character
  hex ids, so a derived dataset's `pi12345` was looked up as a title.
- `episodes_frame`'s `**criteria` and `person_turns`' `person_ids` are
  annotated, which `mkdocs build --strict` needed.

**Documentation.** `regex` search is case-sensitive, as in DuckDB and Python,
while `exact` is not; start a pattern with `(?i)` to ignore case. The loading
guide says how to check Arrow's thread count, which follows `OMP_NUM_THREADS`
and is 1 on many shared machines. The layout guide covers `NO_INFERRED_ROLE`.

## 1.3.1

Faster startup. The podcast title, category and hostname maps now sit in a
second cache file that is read the first time a name or category search needs
it, so startup loads only the podcast id index. A warm start on SPoRC 1.1 went
from about 2.5 seconds to 0.3, and on a 1M-podcast catalog from about 5 to 2.
The shard map loads about 40% faster: its columns go through numpy rather than
`to_pylist()`, and a map written as one mixed row group, as SPoRC 1.1's is, is
read once rather than once per tree.

## 1.3.0

The catalogs are now memory-mapped Arrow rather than pandas, so the client
scales to ten million episodes. Up to 1.2 the backend read the episode catalog
into a DataFrame at startup and built a Python dict from every episode id to
its row, which is fine at 1.1 million episodes and would take several gigabytes
at ten. Now each catalog is copied once into an Arrow IPC file and mapped on
every later load. Lookups go through numpy arrays cached beside it: podcast
codes, episodes grouped by podcast, and sorted ids for binary search. On a
synthetic catalog of 10M episodes over 1M podcasts, a warm start takes about
5 seconds and peaks at 0.5 GB, a filter over all ten million rows takes 2-5
seconds, and walking two million matching keys takes about 7. When the dataset
directory is read-only the cache goes under `~/.cache/sporc/catalogs`;
`SPORC_CACHE_DIR` overrides both.

**`where=` filters on any column.** `search_episodes`, `iterate_episodes`,
`episodes_frame`, the new `search_podcasts`, `podcasts_frame` and every tree
reader take `where={column: filter}`, where a filter is a value, a list (any
of), a `(low, high)` range, `None` (is null), or a dict naming the operation.
List columns test membership. Episode reads add `podcast_where=`,
`start_date`/`end_date` (a bare end date covers the whole day) and
`date_column=`; tree reads add `episode_filter=`, which selects episodes by
catalog criteria and reads only their podcasts' row groups. Unknown column
names raise with the closest matches. See `docs/guides/filtering.md`.

**Columns sporc does not know about are kept.** Extra catalog columns are on
`Podcast.extra` and `Episode.extra`, extra turn columns on `Turn.extra`, and
all three have `get(name)`. `Turn.person_id` and `Turn.block_kind` are read
when present, and `Episode.content_turns()` leaves out adverts, intros, outros
and ASR loops by `block_kind`.

**Co-hosts are hosts.** `Turn.is_host` and `Episode.get_host_turns()` accept
`co_host` and its spellings, through the exported `HOST_ROLES`.

**People.** A dataset can ship a person layer (`speakers`, `persons`,
`person_shows`, `appearances`, `speaker_embeddings` in `metadata/`).
`get_person()`, `search_persons()`, `speakers_frame()`,
`appearances_frame()`, `persons_frame()`, `person_turns()`,
`person_network()` and `speaker_embeddings()` read it. People scoped to one
show are left out of the networks that link podcasts unless asked for, and
`require_corroborated=True` keeps only cross-show identities. SPoRC itself has
no person layer and is unaffected. See `docs/guides/people.md`.

**Word timings.** An optional `turns/words` tree is read by `words_frame()` and
`Episode.words_frame()`.

**SQL.** `ds.duckdb()` returns a DuckDB connection with a view per table, and
`ds.sql(query)` returns a DataFrame. Views honour `subset=` pinning, and tree
views read only local parts unless made with `download=True`. DuckDB stays
optional.

**Lookups by id.** `get_episode(episode_id)` and `get_podcast(podcast_id)`.

**`parse_dates` reads ISO dates.** `episodes_frame(parse_dates=True)` and
`parse_episode_dates()` used to assume SPoRC's millisecond-epoch strings and
turned every ISO-8601 date into `NaT`. They now use the parser behind the date
filters.

**`search_turns` without the index is faster.** The scan reads only the columns
a hit returns and parallelises across part files. A search with `episode_id`
reads that episode's row group alone. In `exact` and `regex` mode it stops once
it has `offset + limit` hits.

**`get_dataset_statistics()`** works on catalogs without `language` or the
category columns, and no longer materialises the whole catalog for a pinned
view.

**`scripts/validate_layout.py`** checks a directory against the layout: the
catalogs, the shard map, that ids resolve across tables, the person layer, and
the manifest. It needs only pyarrow. `docs/custom-datasets.md` documents the
format.

## 1.2.0

There is now a way to get a table out of the library. `turns_frame()`,
`episodes_frame()`, `podcasts_frame()` and `episode_metrics_frame()` return
pandas DataFrames; `window_frame()` returns conversation windows; `catalog()`
reads the corpus-wide metadata indexes. Before this, any question above the
level of one episode had to leave the library and read the Parquet directly,
because walking the object model parses a file footer per podcast -- building
12-turn windows across 7,625 episodes took about 1.4 minutes that way, against
roughly a second as a frame. Both produce the same windows.

`columns=` is the argument that matters and the documentation leads with it: the
full turns table is about 710 bytes a row, of which `turn_text` alone is 265,
while the three columns most analyses start from come to 85. Column names are
checked against the schema before any file is opened, so a typo fails at the
call rather than after a download. A request estimated over 8 GB raises
`FrameTooLargeError` instead of running -- the row count is exact and free
(the shard map records it), and the alternative is the operating system killing
a notebook kernel. `iter_turns_frames()` yields one frame per part file for work
that genuinely spans the corpus, and `parquet_paths()` hands over the file paths
for DuckDB or `pd.read_parquet`.

Frames are never cached. Notebooks add columns to what they get back, so
handing two cells the same object would make the second cell's result depend on
whether the first had run; the catalog accessors copy for the same reason.

**`PLACEHOLDER_SPEAKERS` is now exported from the package root.**
`inferred_speaker_name` and `inferred_speaker_role` contain sentinel strings
rather than nulls -- `NO_INFERRED_SPEAKER` and `NO_INFERRED_ROLE`, on 81-90% of
turns depending on the slice -- so `dropna()` removes nothing and `IS NOT NULL`
keeps every placeholder row. The constant existed but lived in `sporc.phonetics`,
which pulls in torch, so nobody could reach it; the value is also guessable and
the guess is wrong, and a filter on the plausible-looking `NO_INFERRED_NAME`
never fires. That happened in teaching material built on this package and
overstated a figure sixfold. The sentinels now live in `sporc.constants` with
`NO_INFERRED_SPEAKER`, `NO_INFERRED_ROLE`, `SPEAKER_UNKNOWN`, `ANON_SPEAKER_RE`
and `is_placeholder_speaker`; `sporc.phonetics.PLACEHOLDER_SPEAKERS` still
resolves to the same object. `Turn` gains `has_inferred_speaker` and
`has_inferred_role`, and `sporc.add_speaker_columns()` is the vectorised
equivalent.

`Episode.episode_datetime` is a new UTC-aware publication time.
`Episode.episode_date` is unchanged but was always local-naive: it renders the
same instant in whatever timezone the machine is set to, and about 13.6% of
episodes fall on a different calendar day between `Asia/Tokyo` and
`America/Detroit`. The underlying field is a millisecond epoch stored as a
string, and casting it to an integer and parsing -- the obvious move -- reads it
as nanoseconds and yields 1970 without raising, so `episodes_frame()` parses it
by default. Despite the names, `episode_catalog.episode_date` and the episodes
tree's `episode_date_localized` are the same value, byte for byte.

`Turn.primary_speaker` returns `None` for a turn with no speakers instead of
raising `IndexError`. An empty speaker list is a documented legal state -- where
diarization produced no segments, the transcript arrives as one unattributed
turn -- so raising on it was a bug, and `None` also matches what the vectorised
equivalent produces.

New `sporc/schema.py` describes every table and column: dtype, approximate bytes
per row, and a sentence on what it means, including the twelve eGeMAPSv2
acoustic names spelled out. It is static data with no I/O and no pandas, so
`sporc.describe_columns("acoustics")`, `ds.columns(...)` and the new
`sporc columns <table>` command all answer offline with no dataset and no token.
It is also the single home for those acoustic names, which were previously
written out in three places with nothing keeping them in step.

Catalog access no longer requires knowing the HuggingFace cache layout.
`sporc.load_catalog("guest_index")` fetches that one file (about a megabyte)
without constructing a dataset. Internally the ten catalog loaders that each did
their own path join and existence probe now share one helper routed through the
data source, which also fixes a latent bug: an optional catalog present in the
dataset but not downloaded at construction raised `IndexNotBuiltError` instead
of being fetched. Under `allow_downloads=False` a missing catalog now raises
`DataNotLocalError` rather than `IndexNotBuiltError`; both derive from
`SPORCError`.

`catalog()` deliberately ignores `subset=` pinning while the `*_frame()`
accessors honour it. Reaching past the loaded slice is the reason the catalogs
are worth having: a cross-genre guest network needs the whole index while the
dataset in hand is one genre.

**pandas is a core dependency again.** The 1.1.4 notes below say it moved to the
`phonetics` extra because only that module used it. That was wrong: building the
indexes calls `to_pandas()` unconditionally and the warm-cache path reads the
catalogs back through feather, so a `ParquetBackend` could never be constructed
without pandas. Listing it as optional only meant a bare install failed at first
use rather than at install time.

Two things worth recording about how the two routes differ. `turns_frame` sorts
by `(episode_id, start_time, turn_count)`, matching `Episode.turns`; sorting by
`turn_count` -- tempting, since it is the join key -- gives a different answer on
about 3.7% of episodes, because `start_time` is not monotone in it. And building
`Episode.turns` silently skips rows with empty text (0.16%) and rows with
`end_time <= start_time` (0.22%), which together touch 23% of episodes. The
frames keep those rows, because they are in the data; the DataFrames guide gives
the one-line filter that reproduces the object model's answer.

`Episode.sliding_window` is unchanged, including its habit of dropping a
trailing partial window. `window_frame` reproduces that by default so the two
agree, and takes `partial=True` to keep the remainder.

## 1.1.4

`SPORCDataset(subset=...)` now pins the dataset to the fetched slice. Before, it
prefetched the subset but left the backend reporting the whole catalog (228,099
podcasts), so `iterate_episodes()`, `get_all_podcasts()` and the counts walked
straight out of the slice on disk -- raising `DataNotLocalError` with downloads
off, or quietly pulling the rest of the corpus with them on. Iterating,
counting, searching and statistics now see only the subset; direct lookups by
id still reach the whole catalog. Bare `prefetch()` is unchanged (it only
downloads); the new backend method `restrict_to_podcasts()` does the pinning,
and `prefetch()` now also returns the resolved `podcast_ids`.

Bounded episode iteration no longer materializes the whole catalog.
`iterate_episodes(max_episodes=N)` and `search_episodes(..., max_episodes=N)`
asked the backend for every matching row -- up to the full ~1.1M-episode catalog
as Python dicts -- and only then sliced off `N`. The cap and sampling mode are
now pushed into the backend, which applies them to the DataFrame before the
conversion, so a bounded call pays for `N` rows rather than the whole catalog.
The unfiltered catalog is also converted once and cached (cleared when a
`subset` restriction changes), so repeated full passes reuse it. And
`search_episodes()` with no `max_episodes` now warns before building in bulk,
matching the guard `get_all_episodes()` and `get_all_podcasts()` already carry.

Reading a podcast's partitions is faster. Every read rebuilt a
`pq.ParquetFile`, which reparses the file footer -- about 12 ms against a packed
part file, versus 0.1 ms for the row-group read itself, so the footer parse
dominated. Open handles are now cached (one footer parse per part file), so the
podcasts packed into a shared part -- neighbours in the category ordering --
reuse a single parse.

The base install is leaner. `pip install sporc` now pulls only
`huggingface_hub` and `pyarrow` -- the two libraries the core package actually
imports. `pandas`, `numpy`, and `requests` were listed as core dependencies but
are used only inside `sporc/phonetics.py`, which imports them lazily and sits
behind the optional `phonetics` extra, so they have moved there (`pip install
sporc[phonetics]` is now self-sufficient). `tqdm` backed the build scripts in
`scripts/`, never the shipped package, so it moved to the `dev` extra alongside
`pandas`/`numpy`, which the test suite needs. If you relied on pandas or numpy
coming along with a bare `pip install sporc`, add them explicitly. Nothing in
the SPORC API changed.

The minimum Python is now 3.9 (was 3.8). The `huggingface_hub>=1.2.0` floor
already required 3.9, so `>=3.8` never actually resolved -- Python 3.8 is also
past end-of-life.

## 1.1.3

Diarized guests are a shipped index, so the tutorial subset build no longer
scans the corpus.

The dataset now ships `metadata/guest_index.parquet` (diarized guest ->
podcast, 25,165 rows) and `metadata/guest_episode_index.parquet` (-> episode,
25,728 rows), built from `guest_speaker_labels` -- the diarization labels, so a
name is someone who actually spoke, not merely someone `guest_predicted_names`
listed as mentioned. There are 24,026 distinct diarized guests, against 385,932
predicted guest rows in `speaker_name_index`; the gap is the mention artefact.

`scripts/build_tutorial_subset.py` read those diarization labels itself,
range-reading `guest_speaker_labels` out of all ~140 episode parts on every run
-- the step that made the build slow against the Hub. It now reads the ~0.6 MB
index instead, falling back to the part scan only when the index is absent
(older dataset).

New `get_podcasts_by_guest()` and `search_by_guest()` mirror the host methods
and, unlike `search_by_speaker_name(role="guest")`, return appearances rather
than mentions. Both are answered from the guest indexes alone, which the default
metadata download now fetches.

## 1.1.2

Host lookups are answered from small metadata indexes, and the host/guest
episode filters actually work.

The dataset now ships `metadata/host_index.parquet` (host name -> podcast,
249,196 rows) and `metadata/host_episode_index.parquet` (host name -> episode,
535,337 rows), both built from the catalogs. The default metadata download
fetches them alongside the other catalogs, so `get_podcasts_by_host()` and
`search_by_host()` work out of the box -- and under `allow_downloads=False`.
Before this, nothing downloaded the files and every call raised
`IndexNotBuiltError` against a fresh Hub-backed dataset.

`search_episodes(host_name=...)` and `search_episodes(guest_name=...)` are now
answered through those indexes (guest names through the `guest` rows of
`speaker_name_index.parquet`) rather than by scanning every episode's predicted
name list in Python. When the indexes are absent -- an older dataset build --
both fall back to the row scan.

That row scan had a latent bug: it tested each cell with `isinstance(names,
list)`, but `to_pandas()` returns the predicted-name columns as numpy arrays, so
the test never matched and both filters silently returned nothing. The fallback
now accepts any non-string iterable, so `host_name`/`guest_name` search returns
results whether or not the new indexes are present.

The `guest_name` filter carries the same mention-vs-appearance caveat as
`search_by_speaker_name(role="guest")`: predicted guest names include people who
were only discussed. Host names carry no such artefact.

## 1.1.1

Column-projected reads against the Hub no longer download whole part files.

A part file is tens to ~144 MB and holds many podcasts. Reading only a couple
of columns from one still fetched the entire object and then discarded ~99% of
it, because `path()` downloads a whole file and the column projection ran after.
Two access patterns paid for this:

- Building the tutorial subset scans `guest_speaker_labels` across every episode
  part to find diarized guests -- two columns out of ~140 parts, which came to
  ~15 GB downloaded to read well under 100 MB.
- Per-podcast turn probes (`episode_has_turn_data`) read a single column of one
  row group but pulled the whole turns part it lived in, ~100 MB per uncached
  podcast.

Both now range-read over `HfFileSystem`, so Parquet fetches just the footer and
the requested column chunks. `DataSource` gains `read_columns` (all row groups)
and `read_row_group_columns` (one podcast's row group); the Hub source serves
them with HTTP range requests and keeps the existing 429 backoff.

Whole-object reads are unchanged. A full read of a podcast still fetches its part
in full and caches it, so category-ordered iteration -- where neighbours share a
file -- stays cheap. Only column-projected reads of a part not already on disk
take the range path, and a range read does not persist the part to the cache,
so a probe leaves nothing behind for a later reader to trip over.

## 1.1.0

Supports SPoRC dataset version 1.1. **This release is required for that
dataset, and does not read the 1.0 layout.** If you need the old data, pin
`sporc<1.1`.

### The dataset is packed differently

Version 1.0 gave every podcast its own directory, which came to roughly 685,000
files. Downloading in bulk made hundreds of thousands of requests and ran into
Hugging Face's rate limits, failing with HTTP 429 partway through. The data now
sits in 543 data files, with each podcast occupying exactly one row group and
`metadata/shard_map.parquet` recording where.

Reading one podcast still costs one request. Reading everything costs a few
hundred instead of hundreds of thousands.

- `metadata/shard_map.parquet` is fetched as part of the core metadata.
- `has_turn_data()` is now answered from memory. It used to probe for a file,
  which against the Hub meant an HTTP request per podcast.
- `prefetch()` resolves the podcasts you asked for to the distinct part files
  holding them and fetches each once. Podcasts share parts, and neighbours in
  the category ordering land together, so a few hundred podcasts from one
  category usually come down as a handful of files.
- Concurrent prefetch downloads dropped from 16 to 4. The files are large now,
  so bandwidth rather than latency sets the pace, and a narrower pool leaves
  room under the request limit.

### Rate limiting is handled rather than raised

HTTP 429 is a wait, not a failure: the Hub's request window always reopens.
Downloads now back off and retry, preferring the server's `Retry-After`, up to a
capped delay. Other HTTP errors still fail immediately, because a revoked token
will not fix itself. Requires `huggingface_hub>=1.2.0`.

### Turn coverage roughly doubled

Dataset 1.1 merged in 358,509 episodes that had been diarized but never joined
to the corpus, taking coverage from 372,604 episodes (33%) to 731,113 (65%).
Speaker labels for the new episodes are anonymous — `SPEAKER_00` and the like —
with no inferred names or roles, so name-based analyses see no benefit while
turn-structure analyses see nearly twice the data. `Episode.has_turn_data` is
still the way to tell a coverage gap from a genuinely turn-less episode.

### Turn changes

- `Turn.speakers_recomputed` says whether a turn's speaker labels came from the
  corrected matcher in dataset 1.1 or were carried over from 1.0 unchanged.
  Filter on it if your work needs a single consistent method.
- **`Turn.word_count` counts words, and `Turn.token_count` is new.** The
  dataset carries two counts per turn that mean different things:
  `turns/text.token_count` counts the timestamped tokens the transcript aligned
  to the turn, punctuation included, while `turns/metrics.word_count` and
  `episode_metrics.total_word_count` count whitespace-separated words. The
  median ratio between them is 1.21. Both were called `word_count` while 1.1
  was being built; the dataset renamed the first one before release, and the
  client reads either name.

  `Turn.word_count` is the words one. It is defined for every turn, and a
  turn's count now adds up to the episode totals it belongs to. `token_count`
  exposes the aligner's number, and is `None` for the 18,250,545 turns (9.9%,
  across 84,760 episodes) carried over from dataset 1.0 — exactly those with
  `speakers_recomputed = False`, a correspondence that holds across all
  185,218,224 rows. Version 1.0 had no such column at all and the word lists it
  came from are gone.

- `Turn.token_count` returns `None` rather than `NaN` when absent. Joining the
  acoustic features on goes through pandas, which represents a missing integer
  as `float('nan')`; since NaN is not None the stored value was handed back
  untouched, and summing over an affected episode produced NaN rather than a
  number.
- **A turn may now have an empty speaker list.** Where diarization produced no
  segments, the transcript arrives as one unattributed turn. Previously `Turn`
  rejected this and the backend discarded such rows, which would have made
  twelve episodes' text unreachable rather than merely unattributed. Code that
  assumes `turn.speaker[0]` exists needs a guard.

### Acoustic features are no longer loaded unless you ask

Reading a podcast's turns also read its acoustics, always. That is a separate
14.5 GB tree of 140 part files, and in the packed layout a read costs a whole
part, so anything touching `episode.turns` paid for MFCCs whether or not it
looked at one. Six of the eight tutorial notebooks never read a single acoustic
value.

`Turn`'s audio fields are now `None` and `get_audio_features()` returns `{}`
until you pass `load_audio_features=True` to `SPORCDataset`. For the tutorial
workload that is the difference between 462 part files and 40 GB, and 346 and
27 GB.

### Search

The full-text index ships as two files. `metadata/turns_search.duckdb` (14 GB)
holds the inverted index and enough columns to identify a hit.
`metadata/turns_text.duckdb` holds the turn text and is optional. It is 33 GB
for text that is 13 GB as Parquet in `turns/text`, so take it only if you want
search to return text without leaving SQL.

- `fts` mode works with the index alone. Text is returned when the text database
  is present.
- `exact` and `regex` match against the text itself. With the text database they
  run in SQL; without it they fall back to scanning local Parquet.
- Ranked search now applies its limit before joining the text on, rather than
  joining all 185 million scored rows and then taking twenty. Measured at 24.3s
  before and 16.8s after.

### Subsets

`scripts/make_subset.py` writes the packed layout — parts, row groups, and its
own shard map — so a subset is a smaller dataset rather than a differently
shaped one, and the same client code reads both.

**Subsets built with sporc 1.0 do not open in 1.1.** They carry the old
per-podcast layout and no shard map, and raise `DatasetAccessError` on load.
Rebuild them with this version; `--podcast-ids` reproduces an existing
selection.

## 1.0.0

First Parquet-only release.
