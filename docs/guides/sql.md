# SQL with DuckDB

For a question that spans the corpus, one SQL query is often shorter than a
loop over frames. `ds.duckdb()` returns a DuckDB connection with a view for
every table, and `ds.sql()` runs a query and returns a DataFrame. DuckDB is
optional (`pip install duckdb`).

```python
ds.sql("""
    SELECT e.topic_type, count(*) AS turns
    FROM turns t JOIN episodes e USING (episode_id)
    WHERE t.block_kind = 'content'
    GROUP BY 1 ORDER BY 2 DESC
""")
```

## The views

| View | Over |
|---|---|
| `episodes`, `podcasts` | the catalogs, limited to the loaded view when the dataset is pinned with `subset=` |
| `episode_catalog`, `podcast_catalog` | the same files, unrestricted |
| `turns`, `turn_metrics`, `acoustics`, `episode_text`, `words` | the trees, over the part files that cover the view |
| anything else in `metadata/` | under its file name: `speakers`, `persons`, `appearances`, `guest_index`, ... |

A tree view reads only part files already on disk unless the connection was
made with `ds.duckdb(download=True, fresh=True)`. Against the Hub that matters,
since a `turns` view over the whole corpus is tens of gigabytes. Which parts
were left out is logged.

The connection is made once and reused. `fresh=True` makes a new one, which
you need after pinning the dataset to a different subset.

## Parameters

Pass values separately rather than formatting them into the query:

```python
ds.sql("SELECT * FROM appearances WHERE person_id = ?", ["Dave Asprey"])
```
