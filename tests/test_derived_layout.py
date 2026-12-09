"""
Features for derived corpora, tested against a real layout on disk.

The fixture is shaped like a corpus built on top of SPoRC: catalogs with
columns sporc has never heard of (topic labels, list-valued subtopics, ISO
dates), turns carrying ``block_kind``/``attribution``/``person_id``, a
``turns/words`` tree, and a person layer with every scope value. Everything
here reads real Parquet; nothing is mocked.

Who is who in the fixture:

=============  ===========  ==========================================
person_id      scope        appearances
=============  ===========  ==========================================
Host One       cross_show   hosts E1 and E2 (P1), guest on E3 (P2)
Guest Two      name         guest on E1 (P1) and E4 (P3)
Sam @1         show         hosts E3 (P2)
Co Host        show         co-hosts E4 (P3)
=============  ===========  ==========================================
"""

import json
import os
import subprocess
import sys

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from sporc import filters
from sporc.catalog_store import KeyIndex, parse_dates_ms, resolve_cache_dir
from sporc.dataset import SPORCDataset
from sporc.exceptions import IndexNotBuiltError, NotFoundError

pytestmark = pytest.mark.integration

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

P1, P2, P3 = "aaaa00000001", "bbbb00000002", "cccc00000003"
E1, E2, E3, E4 = ("e100000000000001", "e200000000000002",
                  "e300000000000003", "e400000000000004")

# episode -> (podcast, date, topic_type, ep_subtopics, duration)
EPISODES = {
    E1: (P1, "2020-03-15T10:00:00Z", "nutrition", ["nutrition_diet", "sleep"],
         600.0),
    E2: (P1, "2021-07-01T10:00:00Z", "mental_health", ["mental_health"],
         1200.0),
    E3: (P2, "2020-05-01T23:30:00Z", "nutrition", None, 300.0),
    E4: (P3, "2022-01-01T08:00:00Z", "mental_health", ["sleep"], 900.0),
}

# episode -> [(label, person_id, role, name, sec)]
SPEAKERS = {
    E1: [("SPEAKER_00", "Host One", "host", "Host One", 300.0),
         ("SPEAKER_01", "Guest Two", "guest", "Guest Two", 200.0),
         ("SPEAKER_02", None, None, None, 10.0)],
    E2: [("SPEAKER_00", "Host One", "host", "Host One", 500.0)],
    E3: [("SPEAKER_00", "Sam @1", "host", "Sam", 100.0),
         ("SPEAKER_01", "Host One", "guest", "Host One", 150.0)],
    E4: [("SPEAKER_00", "Co Host", "co_host", "Co Host", 400.0),
         ("SPEAKER_01", "Guest Two", "guest", "Guest Two", 300.0)],
}

PERSONS = [
    ("Host One", "Host One", "cross_show", ["Host One", "H. One"]),
    ("Guest Two", "Guest Two", "name", ["Guest Two"]),
    ("Sam @1", "Sam", "show", ["Sam"]),
    ("Co Host", "Co Host", "show", ["Co Host"]),
]

# episode -> [(label, text, block_kind, attribution)]
TURNS = {
    E1: [("SPEAKER_00", "welcome to the show", "show_intro", "diarized"),
         ("SPEAKER_01", "eat more vegetables", "content", "diarized"),
         ("SPEAKER_00", "buy our sponsor", "inserted_ad", "diarized"),
         ("SPEAKER_01", "and sleep well", "content", "name_match")],
    E2: [("SPEAKER_00", "today on my own", "content", "diarized"),
         ("SPEAKER_00", "more about stress", "content", "diarized")],
    E3: [("SPEAKER_00", "hi there", "content", "diarized"),
         ("SPEAKER_01", "ivermectin is not a vitamin", "content", "diarized")],
    E4: [("SPEAKER_00", "co host here", "content", "diarized"),
         ("SPEAKER_01", "sleep is underrated", "content", None)],
}

CATEGORY = {P1: "core", P2: "fringe", P3: "core"}

# The manifest block a labelled dataset carries; see docs/custom-datasets.md.
SEGMENTS_BLOCK = {
    "column": "block_kind",
    "unit": "a run of consecutive turns by one diarized speaker",
    "labeller": "test fixture",
    "kinds": {"content": "the conversation", "show_intro": "intro",
              "inserted_ad": "recurring material mid-episode"},
    "parameters": {"rep_threshold": 0.94, "rep_threshold_default": 0.35},
}
EMBED_DIM = 4


def _role_of(eid, label):
    for lab, _pid, role, _n, _s in SPEAKERS[eid]:
        if lab == label:
            return role
    return None


def _person_of(eid, label):
    for lab, pid, _r, _n, _s in SPEAKERS[eid]:
        if lab == label:
            return pid
    return None


def build_layout(root, *, turn_person_id=True, words=True,
                 appearances=False, persons=True, packed=False):
    meta = os.path.join(root, "metadata")
    os.makedirs(meta)
    pids = [P1, P2, P3]
    pq.write_table(pa.table({
        "podcast_id": pids,
        "pod_title": ["Food Show", "Fringe Show", "Sleep Show"],
        "rss_url": [f"https://h{i}.example.com/f.xml" for i in range(3)],
        "language": ["en"] * 3,
        "derived_category": [CATEGORY[p] for p in pids],
        "primary_category": ["health"] * 3,
        "all_categories": [["health"]] * 3,
        "host_names": [["Host One"], ["Sam"], ["Co Host"]],
    }), os.path.join(meta, "podcast_catalog.parquet"))

    eids = list(EPISODES)
    pq.write_table(pa.table({
        "episode_id": eids,
        "podcast_id": [EPISODES[e][0] for e in eids],
        "ep_title": [f"Episode {e[:2]}" for e in eids],
        "mp3_url": [f"http://example.com/{e}.mp3" for e in eids],
        "duration_seconds": [EPISODES[e][4] for e in eids],
        "episode_date": [EPISODES[e][1] for e in eids],
        "topic_type": [EPISODES[e][2] for e in eids],
        "ep_subtopics": pa.array([EPISODES[e][3] for e in eids],
                                 pa.list_(pa.string())),
        "language": ["en"] * 4,
        "num_main_speakers": [len(SPEAKERS[e]) for e in eids],
    }), os.path.join(meta, "episode_catalog.parquet"))
    pq.write_table(pa.table({"category": ["health"] * 3, "podcast_id": pids}),
                   os.path.join(meta, "category_index.parquet"))
    pq.write_table(pa.table({
        "hostname": [f"h{i}.example.com" for i in range(3)],
        "podcast_id": pids}), os.path.join(meta, "hostname_index.parquet"))

    # Person layer.
    sp = {k: [] for k in ("episode_id", "podcast_id", "label", "person_id",
                          "role", "name", "sec")}
    emb = []
    for eid, rows in SPEAKERS.items():
        for i, (label, pid, role, name, sec) in enumerate(rows):
            for k, v in zip(sp, (eid, EPISODES[eid][0], label, pid, role,
                                 name, sec)):
                sp[k].append(v)
            # Same person, similar voice: the embedding is a function of who
            # it is, plus a little per-episode noise.
            seed = sum(map(ord, pid or "anon"))
            vec = np.random.default_rng(seed).normal(size=EMBED_DIM)
            vec += np.random.default_rng(hash(eid) % 1000).normal(
                scale=0.01, size=EMBED_DIM)
            emb.append(vec.astype("float32"))
    speakers = pa.table(sp)
    pq.write_table(speakers, os.path.join(meta, "speakers.parquet"))
    pq.write_table(pa.table({
        "episode_id": sp["episode_id"], "podcast_id": sp["podcast_id"],
        "label": sp["label"], "person_id": sp["person_id"],
        "embedding": pa.FixedSizeListArray.from_arrays(
            pa.array(np.concatenate(emb), pa.float32()), EMBED_DIM),
    }), os.path.join(meta, "speaker_embeddings.parquet"))
    if persons:
        pq.write_table(pa.table({
            "person_id": [p[0] for p in PERSONS],
            "name": [p[1] for p in PERSONS],
            "name_normalized": [p[1].lower() for p in PERSONS],
            "scope": [p[2] for p in PERSONS],
            "variants": pa.array([p[3] for p in PERSONS],
                                 pa.list_(pa.string())),
        }), os.path.join(meta, "persons.parquet"))
        shows = sorted({(pid, EPISODES[e][0]) for e, rows in SPEAKERS.items()
                        for _l, pid, _r, _n, _s in rows if pid})
        pq.write_table(pa.table({
            "person_id": [s[0] for s in shows],
            "podcast_id": [s[1] for s in shows]}),
            os.path.join(meta, "person_shows.parquet"))
    if appearances:
        rows = [(e, EPISODES[e][0], pid, role, sec)
                for e, rs in SPEAKERS.items()
                for _l, pid, role, _n, sec in rs if pid]
        pq.write_table(pa.table({
            k: [r[i] for r in rows] for i, k in enumerate(
                ("episode_id", "podcast_id", "person_id", "role", "sec"))}),
            os.path.join(meta, "appearances.parquet"))

    # Trees. P1 and P2 share a part file, P3 has its own, so narrowing a part
    # down to the podcasts asked for is exercised. With packed=True, P1 and P2
    # also share one row group, told apart by row_offset.
    shard = []

    def write_tree(tree, directory, per_podcast):
        os.makedirs(os.path.join(root, directory), exist_ok=True)
        groups = {"part-000.parquet": [P1, P2], "part-001.parquet": [P3]}
        for part, members in groups.items():
            tables = [(p, per_podcast[p]) for p in members if p in per_podcast]
            if not tables:
                continue
            path = os.path.join(root, directory, part)
            with pq.ParquetWriter(path, tables[0][1].schema) as w:
                if packed:
                    w.write_table(pa.concat_tables([t for _p, t in tables]),
                                  row_group_size=1 << 20)
                    at = 0
                    for p, t in tables:
                        shard.append((p, tree, part, 0, t.num_rows, at))
                        at += t.num_rows
                    continue
                for rg, (p, t) in enumerate(tables):
                    w.write_table(t)
                    shard.append((p, tree, part, rg, t.num_rows, 0))

    by_pod = {}
    for eid, (pid, *_rest) in EPISODES.items():
        by_pod.setdefault(pid, []).append(eid)

    ep_tables, turn_tables, word_tables = {}, {}, {}
    for pid, eps in by_pod.items():
        ep_tables[pid] = pa.table({
            "episode_id": eps, "podcast_id": [pid] * len(eps),
            "transcript": [" ".join(t[1] for t in TURNS[e]) for e in eps],
        })
        cols = {k: [] for k in (
            "episode_id", "podcast_id", "speaker", "turn_text", "start_time",
            "end_time", "duration", "turn_count", "inferred_speaker_name",
            "inferred_speaker_role", "block_kind", "attribution")}
        if turn_person_id:
            cols["person_id"] = []
        wcols = {k: [] for k in ("episode_id", "podcast_id", "turn_count",
                                 "word_index", "word", "start", "end",
                                 "score", "speaker")}
        for e in eps:
            for i, (label, text, kind, attr) in enumerate(TURNS[e]):
                start = i * 10.0
                person = _person_of(e, label)
                vals = (e, pid, [label], text, start, start + 5.0, 5.0, i,
                        person or "NO_INFERRED_SPEAKER",
                        _role_of(e, label) or "NO_INFERRED_ROLE", kind, attr)
                for k, v in zip(cols, vals):
                    cols[k].append(v)
                if turn_person_id:
                    cols["person_id"].append(person)
                for j, w in enumerate(text.split()):
                    for k, v in zip(wcols, (e, pid, i, j, w, start + j,
                                            start + j + 0.5, 0.9, label)):
                        wcols[k].append(v)
        turn_tables[pid] = pa.table(cols)
        word_tables[pid] = pa.table(wcols)

    write_tree("episodes", "episodes", ep_tables)
    write_tree("turns_text", "turns/text", turn_tables)
    if words:
        write_tree("words", "turns/words", word_tables)

    keys = ("podcast_id", "tree", "part", "row_group", "num_rows")
    if packed:
        keys += ("row_offset",)
    smap = pa.table({k: [r[i] for r in shard] for i, k in enumerate(keys)})
    # A packed map goes under format 2's name, which sporc before 1.4 lacks.
    smap_name = "shard_map_v2.parquet" if packed else "shard_map.parquet"
    with pq.ParquetWriter(os.path.join(meta, smap_name),
                          smap.schema) as w:
        for tree in sorted(set(smap.column("tree").to_pylist())):
            w.write_table(smap.filter(pc.equal(smap.column("tree"), tree)))

    with open(os.path.join(root, "manifest.json"), "w") as f:
        json.dump({"version": "test",
                   **({"sporc_min_version": "1.4.1"} if packed else {}),
                   "segments": SEGMENTS_BLOCK,
                   "record_counts": {
            "podcasts": 3, "episodes": 4}, "files": sorted(
                "metadata/" + n for n in os.listdir(meta))}, f)
    return root


@pytest.fixture(params=[False, True], ids=["one-per-group", "packed"])
def layout(tmp_path, request):
    return build_layout(str(tmp_path / "derived"), packed=request.param)


@pytest.fixture
def ds(layout):
    return SPORCDataset(parquet_dir=layout, allow_downloads=False)


def _ids(df, col="episode_id"):
    return sorted(df[col].tolist())


# ---------------------------------------------------------------------------
# Catalog filters
# ---------------------------------------------------------------------------

class TestWhere:
    def test_list_column_contains(self, ds):
        df = ds.episodes_frame(["episode_id"], where={"ep_subtopics": "sleep"})
        assert _ids(df) == sorted([E1, E4])

    def test_list_column_any_of(self, ds):
        df = ds.episodes_frame(["episode_id"], where={
            "ep_subtopics": ["mental_health", "nutrition_diet"]})
        assert _ids(df) == sorted([E1, E2])

    def test_list_column_none_of(self, ds):
        df = ds.episodes_frame(["episode_id"], where={
            "ep_subtopics": {"not_in": ["sleep"]}})
        assert _ids(df) == sorted([E2, E3])

    def test_scalar_and_range(self, ds):
        df = ds.episodes_frame(["episode_id"], where={
            "topic_type": "nutrition", "duration_seconds": (500, None)})
        assert _ids(df) == [E1]

    def test_null(self, ds):
        df = ds.episodes_frame(["episode_id"], where={"ep_subtopics": None})
        assert _ids(df) == [E3]

    def test_parse_dates_handles_iso(self, ds):
        df = ds.episodes_frame(["episode_id", "episode_date"])
        assert df.episode_date.notna().all()
        row = df.set_index("episode_id").loc[E3]
        assert str(row.day) == "2020-05-01"

    def test_project_extra_columns(self, ds):
        df = ds.turns_frame(["episode_id", "person_id", "attribution"],
                            episode_ids=[E1])
        assert {"person_id", "attribution"} <= set(df.columns)
        df = ds.episodes_frame(["episode_id", "topic_type"], parse_dates=False)
        assert set(df.topic_type) == {"nutrition", "mental_health"}

    def test_dates_inclusive_of_end_day(self, ds):
        # E3 is at 23:30 on the end day; a bare end date covers the whole day.
        df = ds.episodes_frame(["episode_id"], start_date="2020-03-01",
                               end_date="2020-05-01")
        assert _ids(df) == sorted([E1, E3])

    def test_podcast_where(self, ds):
        df = ds.episodes_frame(["episode_id"],
                               podcast_where={"derived_category": "fringe"})
        assert _ids(df) == [E3]

    def test_unknown_column_suggests(self, ds):
        with pytest.raises(ValueError, match="topic_type"):
            ds.episodes_frame(where={"topic_typ": "nutrition"})

    def test_search_episodes_objects_carry_extras(self, ds):
        eps = ds.search_episodes(where={"topic_type": "mental_health"})
        assert sorted(e.episode_id for e in eps) == sorted([E2, E4])
        assert {e.get("topic_type") for e in eps} == {"mental_health"}

    def test_iterate_episodes_takes_criteria(self, ds):
        got = [e.episode_id for e in ds.iterate_episodes(
            podcast_where={"derived_category": "core"})]
        assert sorted(got) == sorted([E1, E2, E4])

    def test_get_episode_and_podcast(self, ds):
        assert ds.get_episode(E3).podcast_id == P2
        assert ds.get_podcast(P2).title == "Fringe Show"
        with pytest.raises(NotFoundError):
            ds.get_episode("nope")

    def test_get_episode_respects_pin(self, layout):
        ds = SPORCDataset(parquet_dir=layout, allow_downloads=False,
                          subset=[P1])
        with pytest.raises(NotFoundError):
            ds.get_episode(E3)

    def test_search_podcasts(self, ds):
        pods = ds.search_podcasts(where={"derived_category": "core"})
        assert sorted(p.podcast_id for p in pods) == [P1, P3]
        assert pods[0].get("derived_category") == "core"

    def test_podcasts_frame_where(self, ds):
        df = ds.podcasts_frame(["podcast_id"],
                               where={"host_names": "Sam"})
        assert _ids(df, "podcast_id") == [P2]

    def test_pinned_subset_limits_everything(self, layout):
        ds = SPORCDataset(parquet_dir=layout, allow_downloads=False,
                          subset=[P1, P2])
        df = ds.episodes_frame(["episode_id"], where={"ep_subtopics": "sleep"})
        assert _ids(df) == [E1]
        assert sorted(p.podcast_id for p in ds.search_podcasts(
            where={"derived_category": "core"})) == [P1]


# ---------------------------------------------------------------------------
# Turns: extra columns, roles, content
# ---------------------------------------------------------------------------

class TestTurnExtras:
    def test_turn_carries_extra_columns(self, ds):
        ep = ds.get_episode(E1)
        kinds = [t.block_kind for t in ep.turns]
        assert kinds == ["show_intro", "content", "inserted_ad", "content"]
        assert ep.turns[3].get("attribution") == "name_match"
        assert ep.turns[1].person_id == "Guest Two"

    def test_content_turns_drop_intros_but_keep_inserted_ad(self, ds):
        from sporc import NON_CONTENT_BLOCK_KINDS
        ep = ds.search_episodes(episode_ids=[E1])[0]
        assert [t.text for t in ep.content_turns()] == [
            "eat more vegetables", "buy our sponsor", "and sleep well"]
        assert [t.text for t in ep.content_turns(
            NON_CONTENT_BLOCK_KINDS | {"inserted_ad"})] == [
            "eat more vegetables", "and sleep well"]

    def test_filtered_transcript_records_the_cut(self, ds):
        from sporc import NON_CONTENT_BLOCK_KINDS
        ep = ds.get_episode(E1)
        ft = ep.filtered_transcript()
        assert ft.labeled and ft.dropped_seconds == 5.0
        assert ft.speakers_shortened == {"Host One": (10.0, 5.0)}
        ft = ep.filtered_transcript(
            exclude=NON_CONTENT_BLOCK_KINDS | {"inserted_ad"})
        assert ft.speakers_removed == ["Host One"]
        assert ft.text(" ") == "eat more vegetables and sleep well"
        assert [s.kind for s in ep.segments()] == [
            "show_intro", "content", "inserted_ad", "content"]

    def test_segment_typology_comes_from_the_manifest(self, ds):
        typ = ds.segment_typology
        assert typ["parameters"]["rep_threshold"] == 0.94
        assert "inserted_ad" in typ["kinds"]

    def test_filter_segments_on_turns_frame(self, ds):
        from sporc import filter_segments
        df = ds.turns_frame(["episode_id", "block_kind", "duration",
                             "person_id", "speaker"])
        out = filter_segments(df, include="content")
        rec = out.attrs["segment_filter"]
        assert rec["turns_dropped"] == 2
        assert rec["appearances_removed"] == 1   # Host One in E1
        assert set(out.block_kind) == {"content"}

    def test_co_host_counts_as_host(self, ds):
        ep = ds.search_episodes(episode_ids=[E4])[0]
        assert [t.text for t in ep.get_host_turns()] == ["co host here"]
        assert [t.text for t in ep.get_guest_turns()] == [
            "sleep is underrated"]

    def test_episode_speakers(self, ds):
        ep = ds.search_episodes(episode_ids=[E3])[0]
        assert {s["person_id"] for s in ep.speakers} == {"Sam @1", "Host One"}

    def test_turns_frame_where(self, ds):
        df = ds.turns_frame(["episode_id", "block_kind"],
                            where={"block_kind": "content"})
        assert len(df) == sum(1 for ts in TURNS.values()
                              for t in ts if t[2] == "content")

    def test_turns_frame_where_on_list_column(self, ds):
        df = ds.turns_frame(["episode_id", "turn_text"],
                            where={"speaker": "SPEAKER_01"})
        assert len(df) == 4

    def test_turns_frame_episode_filter(self, ds):
        df = ds.turns_frame(["episode_id"], episode_filter={
            "where": {"topic_type": "nutrition"}})
        assert set(df.episode_id) == {E1, E3}

    def test_iter_turns_frames_by_podcast(self, ds):
        chunks = list(ds.iter_turns_frames(["episode_id"], by="podcast",
                                           where={"block_kind": "content"}))
        assert sorted(c.podcast_id.iloc[0] for c in chunks) == [P1, P2, P3]
        assert all(c.podcast_id.nunique() == 1 for c in chunks)

    def test_transcripts_frame(self, ds):
        df = ds.transcripts_frame(episode_filter={
            "podcast_where": {"derived_category": "fringe"}})
        assert _ids(df) == [E3]
        assert "ivermectin" in df.transcript.iloc[0]


class TestWords:
    def test_words_frame(self, ds):
        df = ds.words_frame(episode_ids=[E1])
        assert len(df) == sum(len(t[1].split()) for t in TURNS[E1])
        assert df.word.iloc[0] == "welcome"

    def test_episode_words(self, ds):
        ep = ds.search_episodes(episode_ids=[E2])[0]
        assert ep.words_frame().word.tolist()[:3] == ["today", "on", "my"]

    def test_no_words_tree(self, tmp_path):
        root = build_layout(str(tmp_path / "nowords"), words=False)
        ds = SPORCDataset(parquet_dir=root, allow_downloads=False)
        with pytest.raises(IndexNotBuiltError):
            ds.words_frame()


# ---------------------------------------------------------------------------
# People
# ---------------------------------------------------------------------------

class TestPersons:
    def test_derived_appearances(self, ds):
        app = ds.appearances_frame()
        host_one = app[app.person_id == "Host One"]
        assert sorted(host_one.episode_id) == sorted([E1, E2, E3])
        assert host_one.set_index("episode_id").role[E3] == "guest"
        # The unattributed voice in E1 is not anyone's appearance.
        assert app.person_id.notna().all()

    def test_shipped_appearances_win(self, tmp_path):
        root = build_layout(str(tmp_path / "apps"), appearances=True)
        ds = SPORCDataset(parquet_dir=root, allow_downloads=False)
        assert len(ds.appearances_frame()) == 7

    def test_get_person(self, ds):
        p = ds.get_person("Host One")
        assert (p.n_episodes, p.n_podcasts) == (3, 2)
        assert p.roles == {"host": 2, "guest": 1}
        assert p.scope == "cross_show" and p.is_corroborated
        assert sorted(p.podcast_ids) == [P1, P2]
        assert p.seconds == pytest.approx(950.0)

    def test_get_person_unknown(self, ds):
        with pytest.raises(NotFoundError):
            ds.get_person("Nobody")

    def test_search_persons_matches_variants(self, ds):
        assert [p.person_id for p in ds.search_persons("h. one")] == [
            "Host One"]
        assert [p.person_id for p in ds.search_persons("guest")] == [
            "Guest Two"]

    def test_without_persons_table(self, tmp_path):
        root = build_layout(str(tmp_path / "nopersons"), persons=False)
        ds = SPORCDataset(parquet_dir=root, allow_downloads=False)
        p = ds.get_person("Guest Two")
        assert p.name == "Guest Two" and p.scope is None

    @pytest.mark.parametrize("turn_person_id", [True, False])
    def test_person_turns(self, tmp_path, turn_person_id):
        root = build_layout(str(tmp_path / f"pt{turn_person_id}"),
                            turn_person_id=turn_person_id)
        ds = SPORCDataset(parquet_dir=root, allow_downloads=False)
        df = ds.person_turns("Guest Two", ["episode_id", "turn_text"])
        assert sorted(df.turn_text) == sorted([
            "eat more vegetables", "and sleep well", "sleep is underrated"])
        df = ds.person_turns(["Guest Two"], ["turn_text"],
                             where={"block_kind": "content"})
        assert len(df) == 3

    def test_network_host_guest_counts_co_hosts(self, ds):
        net = ds.person_network("host_guest")
        edges = set(zip(net.host, net.guest))
        assert edges == {("Co Host", "Guest Two"), ("Sam @1", "Host One"),
                         ("Host One", "Guest Two")}

    def test_network_shared_person_scope(self, ds):
        def pairs(df):
            return {tuple(sorted(r[:2])) for r in df.itertuples(index=False)}
        default = pairs(ds.person_network("shared_person"))
        assert default == {(P1, P2), (P1, P3)}
        strict = pairs(ds.person_network("shared_person",
                                         require_corroborated=True))
        assert strict == {(P1, P2)}

    def test_network_person_podcast_excludes_show_scope(self, ds):
        df = ds.person_network("person_podcast")
        assert "Sam @1" not in set(df.iloc[:, 0])
        df = ds.person_network("person_podcast", include_show_scoped=True)
        assert "Sam @1" in set(df.iloc[:, 0])

    def test_speaker_embeddings(self, ds):
        keys, mat = ds.speaker_embeddings(person_ids=["Guest Two"],
                                          normalize=True)
        assert mat.shape == (2, EMBED_DIM) and mat.dtype == np.float32
        assert sorted(keys.episode_id) == sorted([E1, E4])
        assert np.allclose(np.linalg.norm(mat, axis=1), 1.0, atol=1e-5)
        # Same person across episodes is closer than two different people.
        _, other = ds.speaker_embeddings(person_ids=["Host One"],
                                         normalize=True)
        assert mat[0] @ mat[1] > mat[0] @ other[0]

    def test_layer_has_no_problems(self, ds):
        assert ds._parquet_backend.person_layer_problems() == []


# ---------------------------------------------------------------------------
# SQL
# ---------------------------------------------------------------------------

class TestSQL:
    @pytest.fixture(autouse=True)
    def _duckdb(self):
        pytest.importorskip("duckdb")

    def test_views(self, ds):
        n = ds.sql("SELECT count(*) AS n FROM turns "
                   "WHERE block_kind = 'content'").n.iloc[0]
        assert n == 8
        df = ds.sql("SELECT e.topic_type, count(*) AS n FROM turns t "
                    "JOIN episodes e USING (episode_id) GROUP BY 1 ORDER BY 1")
        assert df.n.sum() == sum(len(t) for t in TURNS.values())
        assert ds.sql("SELECT count(*) AS n FROM persons").n.iloc[0] == 4
        assert ds.sql("SELECT count(*) AS n FROM words").n.iloc[0] > 0

    def test_pinned_views(self, layout):
        ds = SPORCDataset(parquet_dir=layout, allow_downloads=False,
                          subset=[P3])
        assert ds.sql("SELECT count(*) AS n FROM episodes").n.iloc[0] == 1
        assert ds.sql("SELECT count(*) AS n FROM turns").n.iloc[0] == 2
        assert ds.sql(
            "SELECT count(*) AS n FROM episode_catalog").n.iloc[0] == 4


# ---------------------------------------------------------------------------
# Caches and building blocks
# ---------------------------------------------------------------------------

class TestCatalogCache:
    def test_read_only_dataset_caches_elsewhere(self, tmp_path, monkeypatch):
        root = build_layout(str(tmp_path / "ro"))
        meta = os.path.join(root, "metadata")
        cache = tmp_path / "cache"
        monkeypatch.setenv("SPORC_CACHE_DIR", str(cache))
        first = SPORCDataset(parquet_dir=root, allow_downloads=False)
        first.episodes_frame(["episode_id"])
        assert not any(n.startswith("_") for n in os.listdir(meta))
        (sub,) = os.listdir(cache)
        cached = set(os.listdir(cache / sub))
        assert "_episode_catalog.arrow" in cached
        second = SPORCDataset(parquet_dir=root, allow_downloads=False)
        assert len(second) == 4
        assert _ids(second.episodes_frame(
            ["episode_id"], where={"topic_type": "nutrition"})) == \
            sorted([E1, E3])

    def test_resolve_cache_dir_writable(self, tmp_path, monkeypatch):
        monkeypatch.delenv("SPORC_CACHE_DIR", raising=False)
        assert resolve_cache_dir(str(tmp_path)) == str(tmp_path)

    def test_stale_cache_rebuilt(self, tmp_path):
        root = build_layout(str(tmp_path / "stale"))
        SPORCDataset(parquet_dir=root, allow_downloads=False) \
            .episodes_frame(["episode_id"])
        path = os.path.join(root, "metadata", "episode_catalog.parquet")
        t = pq.read_table(path)
        pq.write_table(t.slice(0, 2), path)
        ds = SPORCDataset(parquet_dir=root, allow_downloads=False)
        assert len(ds.episodes_frame(["episode_id"])) == 2


    def test_lookup_maps_load_on_first_use(self, tmp_path):
        from sporc.parquet_backend import ParquetBackend
        root = build_layout(str(tmp_path / "lazy"))
        ParquetBackend(root)                      # cold: writes both caches
        meta = os.path.join(root, "metadata")
        side = os.path.join(meta, "_index_cache.lookups.pkl")
        assert os.path.exists(side)
        warm = ParquetBackend(root)
        assert "_lookups" not in warm.__dict__
        assert warm._hostname_to_pids["h1.example.com"] == {P2}
        assert warm.get_podcast_by_name("sleep show")["podcast_id"] == P3
        # A missing side file is rebuilt rather than breaking name lookups.
        os.remove(side)
        again = ParquetBackend(root)
        assert again.get_podcast_by_name("Food Show")["podcast_id"] == P1
        assert os.path.exists(side)


class TestKeyIndex:
    def test_lookup(self):
        idx = KeyIndex.build(pa.array(["b", "a", None, "c", "a"]))
        assert idx.get("c") == 3
        assert idx.get("zz") is None
        assert sorted(idx.rows_for("a")) == [1, 4] if hasattr(
            idx, "rows_for") else True
        got = idx.get_many(["a", "b", "nope"])
        assert got[1] == 0 and got[2] in (-1, None)

    def test_long_keys(self):
        keys = ["x" * 100 + str(i) for i in range(5)]
        idx = KeyIndex.build(pa.array(keys))
        assert idx.get(keys[3]) == 3

    def test_save_load(self, tmp_path):
        idx = KeyIndex.build(pa.array(["k1", "k2", "k3"]))
        prefix = str(tmp_path / "ix")
        idx.save(prefix)
        again = KeyIndex.load(prefix)
        assert again.get("k2") == 1


class TestFilterLanguage:
    def test_normalize(self):
        assert filters.normalize("x") == {"eq": "x"}
        assert filters.normalize(["x", "y"]) == {"in": ["x", "y"]}
        assert filters.normalize((1, None)) == {"ge": 1}
        assert filters.normalize(None) == {"is_null": True}
        with pytest.raises(ValueError):
            filters.normalize((1, 2, 3))
        with pytest.raises(ValueError):
            filters.normalize({"like": "x"})

    def test_contains_is_case_insensitive(self):
        col = pa.array(["Vitamin D", "zinc", None])
        assert filters.column_mask(col, {"contains": "vitamin"}).tolist() == \
            [True, False, False]

    def test_not_in_excludes_nulls(self):
        col = pa.array(["a", "b", None])
        assert filters.column_mask(col, {"not_in": ["a"]}).tolist() == \
            [False, True, False]

    def test_expression_split(self):
        schema = pa.schema([("a", pa.string()), ("b", pa.list_(pa.string())),
                            ("c", pa.float64())])
        expr, rest = filters.to_expression(
            {"a": "x", "b": "y", "c": (1, 2), "a2": 1}, schema)
        assert expr is not None
        assert set(rest) == {"b", "a2"}

    def test_dates(self):
        col = pa.array(["1577836800000", "2020-01-01T00:00:00Z", None])
        ms = parse_dates_ms(col)
        assert ms[0] == ms[1] == 1577836800000
        assert np.isnan(ms[2])


# ---------------------------------------------------------------------------
# The layout validator
# ---------------------------------------------------------------------------

def _validate(root):
    return subprocess.run(
        [sys.executable, "-I", os.path.join(REPO, "scripts",
                                            "validate_layout.py"), root],
        capture_output=True, text=True)


class TestValidator:
    def test_passes(self, layout):
        r = _validate(layout)
        assert r.returncode == 0, r.stdout + r.stderr

    def test_duplicate_person(self, layout):
        path = os.path.join(layout, "metadata", "persons.parquet")
        t = pq.read_table(path)
        pq.write_table(pa.concat_tables([t, t.slice(0, 1)]), path)
        r = _validate(layout)
        assert r.returncode == 1 and "person_id" in r.stdout

    def test_show_scope_on_two_podcasts(self, layout):
        path = os.path.join(layout, "metadata", "speakers.parquet")
        t = pq.read_table(path).to_pydict()
        i = t["person_id"].index("Host One")
        t["person_id"][i] = "Sam @1"
        pq.write_table(pa.table(t), path)
        r = _validate(layout)
        assert r.returncode == 1 and "scope 'show'" in r.stdout

    def test_dangling_episode_in_tree(self, layout):
        path = os.path.join(layout, "metadata", "episode_catalog.parquet")
        t = pq.read_table(path)
        pq.write_table(t.filter(pc.not_equal(t.column("episode_id"), E4)),
                       path)
        r = _validate(layout)
        assert r.returncode == 1 and "episode_catalog" in r.stdout


class TestPackedRowGroups:
    """Several podcasts in one row group, told apart by ``row_offset``."""

    @pytest.fixture
    def packed(self, tmp_path):
        return build_layout(str(tmp_path / "packed"), packed=True)

    def test_each_podcast_reads_only_its_rows(self, packed):
        ds = SPORCDataset(parquet_dir=packed, allow_downloads=False)
        for pid in (P1, P2):
            df = ds.turns_frame(["podcast_id"], podcast_ids=[pid])
            assert set(df.podcast_id) == {pid}
        assert [t.text for t in ds.get_episode(E3).turns] == [
            t[1] for t in TURNS[E3]]

    def test_validator_catches_a_wrong_offset(self, packed):
        path = os.path.join(packed, "metadata", "shard_map_v2.parquet")
        t = pq.read_table(path).to_pydict()
        i = next(i for i, (p, tree) in enumerate(zip(t["podcast_id"],
                                                       t["tree"]))
                 if p == P2 and tree == "turns_text")
        t["row_offset"][i] -= 1
        pq.write_table(pa.table(t), path)
        r = _validate(packed)
        assert r.returncode == 1 and "overlaps" in r.stdout


class TestPeerReportFixes:
    def test_id_index_persists_when_built_first(self, tmp_path, monkeypatch):
        # Looking an episode up before anything groups the catalog used to
        # leave the id index unsaved, so every process rebuilt it.
        root = build_layout(str(tmp_path / "ix"))
        monkeypatch.setenv("SPORC_CACHE_DIR", str(tmp_path / "cache"))
        ds = SPORCDataset(parquet_dir=root, allow_downloads=False)
        ds.turns_frame(["episode_id"], episode_ids=[E3])
        saved = [f for _d, _s, fs in os.walk(tmp_path / "cache") for f in fs]
        assert any(f.startswith("_episode_index.ids") for f in saved)

    def test_add_speaker_columns_counts_co_hosts(self, ds):
        df = ds.turns_frame(["episode_id", "speaker", "inferred_speaker_role"],
                            episode_ids=[E4], speakers=True)
        co = df[df.inferred_speaker_role == "co_host"]
        assert len(co) and co.is_host.all()

    def test_concordance_scan_stops_at_limit(self, ds, monkeypatch):
        backend = ds._parquet_backend
        seen = {}
        real = backend._scan_turns

        def spy(*a, **kw):
            seen.update(kw)
            return real(*a, **kw)

        monkeypatch.setattr(backend, "_scan_turns", spy)
        ds.concordance("sleep", limit=1)
        assert seen.get("stop_after") == 1

    def test_regex_is_case_sensitive_unless_asked(self, ds):
        assert ds.search_turns("Eat", mode="regex") == []
        assert ds.search_turns("(?i)Eat", mode="regex")

    def test_subset_list_accepts_ids_of_another_shape(self, tmp_path):
        root = build_layout(str(tmp_path / "odd"))
        meta = os.path.join(root, "metadata")
        for name in ("podcast_catalog", "episode_catalog", "category_index",
                     "hostname_index", "shard_map", "speakers",
                     "person_shows", "speaker_embeddings"):
            path = os.path.join(meta, f"{name}.parquet")
            t = pq.read_table(path)
            if "podcast_id" in t.column_names:
                col = pc.replace_substring(t.column("podcast_id"), P3,
                                           "pi12345")
                t = t.set_column(t.column_names.index("podcast_id"),
                                 "podcast_id", col)
                pq.write_table(t, path)
        ds = SPORCDataset(parquet_dir=root, allow_downloads=False,
                          subset=["pi12345"])
        assert [p.podcast_id for p in ds.search_podcasts()] == ["pi12345"]


class TestLayoutFormat2:
    """The reference writer, the repack script and the old-reader guard."""

    def _frames(self, root):
        ds = SPORCDataset(parquet_dir=root, allow_downloads=False)
        tx = ds.transcripts_frame(episode_ids=[E1, E2, E3, E4])
        turns = ds.turns_frame(["episode_id", "turn_count", "turn_text"])
        objs = {e: ds.get_episode(e).transcript for e in (E1, E2, E3, E4)}
        return (tx.sort_values("episode_id").reset_index(drop=True),
                turns.sort_values(["episode_id", "turn_count"])
                .reset_index(drop=True), objs)

    def test_repack_keeps_content_and_validates(self, tmp_path):
        src = build_layout(str(tmp_path / "v1"))
        dest = str(tmp_path / "v2")
        r = subprocess.run(
            [sys.executable, "-I", os.path.join(REPO, "scripts",
                                                "repack_layout.py"),
             src, dest, "--version", "test.1", "--trees", "episodes",
             "turns_text"], capture_output=True, text=True)
        assert r.returncode == 0, r.stdout + r.stderr
        assert "identical in order" in r.stdout
        meta = os.path.join(dest, "metadata")
        assert os.path.exists(os.path.join(meta, "shard_map_v2.parquet"))
        assert not os.path.exists(os.path.join(meta, "shard_map.parquet"))
        manifest = json.load(open(os.path.join(dest, "manifest.json")))
        assert manifest["layout"]["format"] == 2
        assert manifest["sporc_min_version"] == "1.4.1"
        smap = pq.read_table(os.path.join(meta, "shard_map_v2.parquet"))
        ep = smap.filter(pc.equal(smap.column("tree"), "episodes"))
        # Repacking ignores the source's part boundaries: three small
        # podcasts fill one row group of one part.
        assert set(zip(ep.column("part").to_pylist(),
                       ep.column("row_group").to_pylist())) == {
            ("part-0000.parquet", 0)}
        assert ep.column("row_offset").to_pylist() == [0, 2, 3]
        v = _validate(dest)
        assert v.returncode == 0, v.stdout
        a, b = self._frames(src), self._frames(dest)
        assert a[0].equals(b[0]) and a[1].equals(b[1]) and a[2] == b[2]

    def test_source_files_are_linked_not_rewritten(self, tmp_path):
        src = build_layout(str(tmp_path / "v1"))
        dest = str(tmp_path / "v2")
        from importlib import util
        spec = util.spec_from_file_location(
            "repack_layout", os.path.join(REPO, "scripts", "repack_layout.py"))
        mod = util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        assert mod.main([src, dest]) == 0
        a = os.path.join(src, "turns", "text", "part-000.parquet")
        b = os.path.join(dest, "turns", "text", "part-000.parquet")
        assert os.path.samefile(a, b)
        assert sorted(os.listdir(os.path.join(dest, "episodes"))) == [
            "part-0000.parquet"]

    def test_pack_sorted_groups_and_offsets(self, tmp_path):
        from sporc import layout
        src = str(tmp_path / "sorted.parquet")
        pids = ["a"] * 3 + ["b"] * 2 + ["c"] * 6 + ["d"]
        pq.write_table(pa.table({"podcast_id": pids,
                                 "episode_id": [str(i) for i in range(12)]}),
                       src)
        rows = layout.pack_sorted(src, str(tmp_path / "tree"), "episodes",
                                  target=(5, 1 << 20))
        got = [(r["podcast_id"], r["row_group"], r["row_offset"],
                r["num_rows"]) for r in rows]
        # a+b fill a group; c alone exceeds the target and is not split.
        assert got == [("a", 0, 0, 3), ("b", 0, 3, 2), ("c", 1, 0, 6),
                       ("d", 2, 0, 1)]

    def test_pack_sorted_refuses_unsorted_input(self, tmp_path):
        from sporc import layout
        src = str(tmp_path / "unsorted.parquet")
        pq.write_table(pa.table({"podcast_id": ["a", "b", "a"]}), src)
        with pytest.raises(ValueError):
            layout.pack_sorted(src, str(tmp_path / "tree"), "episodes")

    def test_old_name_with_packed_groups_fails_validation(self, tmp_path):
        root = build_layout(str(tmp_path / "bad"), packed=True)
        meta = os.path.join(root, "metadata")
        os.rename(os.path.join(meta, "shard_map_v2.parquet"),
                  os.path.join(meta, "shard_map.parquet"))
        r = _validate(root)
        assert r.returncode == 1 and "shard_map_v2" in r.stdout

    def test_newer_dataset_is_refused(self, tmp_path):
        from sporc.exceptions import DatasetAccessError
        root = build_layout(str(tmp_path / "future"))
        path = os.path.join(root, "manifest.json")
        m = json.load(open(path))
        m["sporc_min_version"] = "99.0"
        json.dump(m, open(path, "w"))
        with pytest.raises(DatasetAccessError, match="99.0"):
            SPORCDataset(parquet_dir=root, allow_downloads=False)


def test_repack_keeps_tree_docs_and_layout_details(tmp_path):
    src = build_layout(str(tmp_path / "v1"))
    with open(os.path.join(src, "episodes", "README.md"), "w") as f:
        f.write("episodes docs")
    path = os.path.join(src, "manifest.json")
    m = json.load(open(path))
    m["layout"] = {"style": "one row group per podcast", "note": "old",
                   "ordering": "category, podcast_id",
                   "trees": {"episodes": {"files": 2, "row_groups": 3,
                                          "description": "kept"}}}
    json.dump(m, open(path, "w"))
    dest = str(tmp_path / "v2")
    r = subprocess.run([sys.executable, "-I", os.path.join(
        REPO, "scripts", "repack_layout.py"), src, dest],
        capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr
    assert open(os.path.join(dest, "episodes", "README.md")).read() == \
        "episodes docs"
    lay = json.load(open(os.path.join(dest, "manifest.json")))["layout"]
    assert lay["format"] == 2 and "note" not in lay
    assert lay["ordering"] == "category, podcast_id"
    assert lay["trees"]["episodes"] == dict(
        lay["trees"]["episodes"], files=1, row_groups=1, description="kept")
