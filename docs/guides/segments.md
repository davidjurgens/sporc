# Segments and adverts

Some datasets label each turn with the kind of audio it comes from: the
conversation itself, a show's recorded intro or outro, an advert, or a stretch
where the speech recogniser got stuck repeating a phrase. The label is the
`block_kind` column on `turns/text`. sporc reads these labels and filters on
them; it does not make them. SPoRC has no segment labels. The health-podcasts
corpus has them.

A *segment* is a run of consecutive turns by one speaker with one kind. That is
the unit a labeller assigns kinds to, since it types a diarized speaker's whole
stretch at once and every turn in the stretch gets the stretch's kind.

## Kinds

| Kind | What it covers |
|---|---|
| `content` | the conversation itself |
| `show_intro` | material that recurs across a show's episodes, near the start of this one |
| `show_outro` | recurring material near the end |
| `inserted_ad` | recurring material elsewhere in the episode: adverts, and also interviews a show re-released |
| `ad_read` | advertising confirmed by a second signal; includes political and public-service announcements |
| `asr_loop` | the recogniser repeating a phrase it got stuck on |

`sporc.SEGMENT_KINDS` holds this table. A dataset can use other values, which
sporc keeps and filters the same way. The dataset's own description of its
kinds, and of how they were assigned, is in `ds.segment_typology`:

```python
ds.segment_typology
# {'column': 'block_kind', 'labeller': '...', 'kinds': {...},
#  'parameters': {'rep_threshold': 0.94, ...}}
```

It is None when the manifest does not describe the labels, as in SPoRC.

Read the parameters before comparing corpora. The health-podcasts labeller
calls a stretch boilerplate when enough of its wording recurs in other episodes
of the same show, and that threshold is fitted per corpus: a value fitted on
shows with 25 episodes calls too much boilerplate on shows with 120. Labels
made with different thresholds do not mean quite the same thing.

## Unlabelled turns

A turn's kind is None when the dataset has no `block_kind` column, or when the
labeller left that turn out. None is not `content`: it means nothing is known
about the turn. In a sample of 300 health-podcasts v0.4.1 episodes with turns,
68% of turns and 40% of spoken seconds were unlabelled, so how you treat them
changes results.

In v0.4.1 the unlabelled turns come from three places. The figures are from 40
of its 80 turn files, and the causes are from the team that built the
labeller:

- **Episodes outside the `health_and_wellness` batch** were never labelled:
  all of their 15.0M turns and 87,863 hours. The labeller only looked for
  that batch's diarization and transcripts.
- **Episodes in the batch with no labelled turn at all**, 26,243 of them.
  Of those in one turn file, 82% had never been diarized, 16% were diarized
  after the list the labeller ran over was taken, and 2% had both and still
  produced nothing, most of them on shows with only one episode.
- **Short stretches within labelled episodes.** The labeller skips any
  stretch of one speaker's turns that comes to fewer than 12 words: a
  "mm-hm" or "yeah, exactly" between someone else's long turns. In the batch
  these are 58% of turns but only 13% of hours, and the median one lasts
  0.64 s against 41 s for a labelled turn. The limit applies to the stretch,
  not the turn: a short turn inside a long stretch by the same speaker has the
  stretch's kind, and a quarter of labelled turns are under 12 words.

So `unlabeled="drop"` on v0.4.1 drops most of the corpus outside one batch,
and only backchannels within it. Filter on `batch_name` first if you want only
episodes that were labelled.

Every function here takes `unlabeled=`:

- `"keep"` (the default) keeps unlabelled turns;
- `"drop"` drops them;
- `"error"` raises if there are any, which is the way to be sure a filter
  actually applied.

## One episode

```python
from sporc import NON_CONTENT_BLOCK_KINDS

ep = ds.get_episode(episode_id)

for seg in ep.segments():
    print(seg.kind, seg.speaker, round(seg.duration), seg.text[:60])

ft = ep.filtered_transcript(
    exclude=NON_CONTENT_BLOCK_KINDS | {"inserted_ad", "ad_read"})
print(ft)
print(ft.text())
```

```
FilteredTranscript('096a0195a0f93ba5': 766 turns kept, dropped 5 turns, 135s)
```

By default `filtered_transcript()` leaves out what `content_turns()` does:
intros, outros and ASR loops. Pass `exclude=` to change that, or
`include="content"` to keep only the conversation; `include` replaces the
default `exclude`.

The result keeps a record of what it left out, so it cannot pass for a complete
transcript:

| Attribute | |
|---|---|
| `turns`, `segments`, `text()` | the kept part |
| `dropped_turns`, `dropped_segments` | what was left out |
| `kept_seconds`, `dropped_seconds`, `unlabeled_seconds` | seconds spoken in each |
| `by_kind` | turns and seconds per kind, and whether each was kept; the key None is unlabelled turns |
| `speakers_removed` | speakers who spoke only in what was left out |
| `speakers_shortened` | `{speaker: (seconds before, seconds after)}` for those who lost some airtime |
| `labeled` | whether the dataset labels segments at all |
| `summary()` | all of the above as a dict |

Speakers are keyed by `person_id` where the dataset has one, else by inferred
name, else by diarization label.

On a dataset without labels, such as SPoRC, `filtered_transcript()` keeps every
turn and says so: `labeled` is False and its repr reads "dataset has no segment
labels".

## Many episodes

For corpus-scale work, read turns as a frame and filter it with
`filter_segments`. Ask for `block_kind` and `duration`, plus a speaker column
if you want the speaker record:

```python
from sporc import NON_CONTENT_BLOCK_KINDS, filter_segments

df = ds.turns_frame(["episode_id", "block_kind", "duration", "person_id",
                     "speaker", "inferred_speaker_name", "turn_text"],
                    episode_ids=sample)
kept = filter_segments(
    df, exclude=NON_CONTENT_BLOCK_KINDS | {"inserted_ad", "ad_read"})
kept.attrs["segment_filter"]
```

On 300 random health-podcasts v0.4.1 episodes with turns, that dropped 600 of
30,607 turns and 13,281 seconds of speech. Of 706 speaker appearances (a
speaker in an episode), it removed 20 entirely and shortened 78:

```
{'turns_kept': 30007, 'turns_dropped': 600,
 'by_kind': {None: {'turns': 20764, 'seconds': 209363.7, 'kept': True},
             'content': {'turns': 9243, 'seconds': 319391.6, 'kept': True},
             'inserted_ad': {'turns': 234, 'seconds': 7935.5, 'kept': False},
             ...},
 'appearances': 706, 'appearances_removed': 20, 'appearances_shortened': 78,
 'seconds_dropped': 13281.3, ...}
```

pandas drops `attrs` in some operations, `merge` and `concat` among them, so
read the record straight after filtering.

`filter_segments` raises if the frame has no `block_kind` column. Either it was
left out of `columns=`, or the dataset has no labels.

If you need no record, `turns_frame(where={"block_kind": "content"})` filters
inside the scan and reads less. Note that it also drops unlabelled turns,
because null matches no value.

## How complete the advertising labels are

`ad_read` arrives with health-podcasts v0.5; v0.4.1 has no such turns. There,
adverts are still among the `show_intro`, `show_outro` and `inserted_ad` turns,
and excluding `ad_read` leaves them all in without any error. Check `by_kind`
or `segment_typology["kinds"]` for the kinds a dataset actually has before
relying on one.

Treat the advertising labels as precise but incomplete. The team that built
the labeller measured the v0.5 labels against an LLM labelling 600 stretches:

- 91.9% of what the advertising labels mark is promotion of some kind, and
  72.3% is a third-party sponsor read.
- They find about 59% of sponsor reads, but the 95% interval runs from 40% to
  79%: the figure rests on 5 sponsor reads found in 150 stretches the labels
  had passed over. Precision is the firmer number.
- Most of the promotion they miss is hosts plugging their own courses or
  asking for reviews.

A show with only one episode in the corpus has nothing to compare its wording
against, so the labeller cannot tell its boilerplate from its content. In
v0.4.1 such shows were left unlabelled. From v0.5 they are labelled `content`,
which means no evidence either way rather than checked and found clean.
