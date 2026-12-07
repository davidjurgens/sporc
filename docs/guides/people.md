# People across episodes

SPoRC itself identifies speakers by their inferred name: two turns are the same
person when their `inferred_speaker_name` matches, across episodes and
podcasts, and turns marked `NO_INFERRED_SPEAKER` belong to nobody. For that
corpus, use `turns_frame(where={"inferred_speaker_name": ...})`,
`search_by_host()` and `search_by_guest()`.

A derived dataset can ship a **person layer** instead: an explicit table of
who spoke in which episode, with ids that hold across episodes. When it is
present, the methods on this page use it. The format is in
[Building a dataset](../custom-datasets.md#the-person-layer).

## A person

```python
p = ds.get_person("Dave Asprey")
p.name, p.scope            # display name; how far the identity reaches
p.n_episodes, p.n_podcasts # episodes and shows they spoke in
p.roles                    # episodes per role, e.g. {"host": ..., "guest": ...}
p.podcast_ids              # the shows themselves
p.seconds                  # total speaking time

ds.search_persons("asprey")        # substring of the name or any variant
```

`person_id` is opaque and specific to one release of a dataset. Store it
alongside the release it came from, and look people up by name when moving
between releases.

## Scope

Not every identity is equally trustworthy across shows. `scope` records how
far one reaches:

| Scope | Means |
|---|---|
| `show` | Established within one podcast only, and not known to be the same person anywhere else. |
| `name` | A full name treated as one person wherever it occurs. |
| `cross_show` | Corroborated across podcasts. |
| `cross_show_text` | Corroborated across podcasts from the text. |

The network kinds that link podcasts (`person_podcast`, `shared_person`) leave
out `show`-scoped people, since linking two podcasts through someone known only
on one of them would invent an edge. Pass `include_show_scoped=True` to keep
them, or `require_corroborated=True` to keep only `cross_show` and
`cross_show_text`.

## Tables

```python
ds.speakers_frame(episode_ids=[eid])      # one row per diarized voice per episode
ds.appearances_frame(person_ids=["..."])  # one row per person per episode, with role
ds.persons_frame(where={"scope": "cross_show"})
```

A voice in `speakers` may have no `person_id`; such a voice is unattributed,
not a person of its own. When the dataset has no `appearances.parquet`, it is
derived from `speakers`: one row per person per episode, with the role of
their longest-speaking label.

## A person's turns

```python
turns = ds.person_turns("Dave Asprey", ["episode_id", "turn_text"],
                        where={"block_kind": "content"})
```

Only the row groups of the podcasts they appear on are read. When the turns
carry a `person_id` column it decides; that column is usually filled only where
the attribution was trusted, so this is the conservative answer. Otherwise a
turn is theirs when its first speaker label is one the speaker table
attributes to them in that episode.

## Networks

```python
ds.person_network("host_guest")     # host (or co-host) -> guest, per episode
ds.person_network("cooccurrence")   # people who spoke in the same episode
ds.person_network("person_podcast") # people and the shows they spoke on
ds.person_network("shared_person", roles=["guest"])  # shows linked by shared guests
```

Each returns an edge list as a DataFrame, built from appearances, so an edge
counts episodes in which both ends spoke. `min_episodes=` drops thin edges.
Co-hosts count as hosts everywhere: `HOST_ROLES` is `host`, `co_host`, and its
spellings, and `Turn.is_host` uses the same set.

## Voices

```python
keys, X = ds.speaker_embeddings(person_ids=["Dave Asprey"], normalize=True)
```

`X` is a float32 matrix with one embedding per (episode, label) row, and `keys`
says which row is which. With `normalize=True` rows have unit length, so
`X @ X.T` is cosine similarity.
