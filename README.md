# Reddit Data Pipeline

A Reddit archive can contain broken JSON, duplicate records, and comments whose parent posts are missing. This pipeline loads Reddit-format archives into PostgreSQL 16, records why it rejects a row, and produces a report of what happened during the run.

Python streams and validates the input; PostgreSQL handles staging, merges, and integrity checks.

## Run locally

```bash
make generate SCALE=small
make load
make report
make test
```

Setup notes, configuration and input formats: [Local run notes in GUIDE](GUIDE.md#local-run-notes).

## Real data

The pipeline has also been run on real data: the r/dataengineering posts and comments that the [Arctic Shift](https://github.com/ArthurHeitmann/arctic_shift) Reddit archive API returned, with timestamps from February 2015 to November 7, 2026. These commands download and load a subreddit:

```bash
make fetch SUBREDDIT=dataengineering
make load-real
```

The run read 708,040 lines (72,558 posts, 635,481 comments and one community record; 1.39 GB) and accepted 707,830 of them, with all 13 quality checks passing. The recorded load took 15.6 seconds; repeat loads of the same files on the same machine took 22 to 40 seconds. The 210 rejected comments belong to 22 posts that are missing from the archive. The [run report](results/dataengineering.md) has the full numbers.

That download was made over several sessions with earlier versions of `fetch`, before it had a fixed snapshot end and a completeness check, so it is not certified complete; the [guide](GUIDE.md#how-complete-is-it) sets out what is known. Download and load details: [Download and load notes in GUIDE](GUIDE.md#download-and-load-notes).

## How it works

Python reads the archive line by line, validates each record, and sends valid ones to staging tables with PostgreSQL’s bulk `COPY` command. SQL then excludes duplicates and records whose parents are missing, and inserts or updates the rest. Communities and authors load before posts and comments, unless authors are derived from them. An existing row is replaced only by a record with a later retrieval time, or by one that has a retrieval time when the row has none, and a database lock keeps two runs from using staging at once.

Merge, bulk-load and test details: [How it works: merge and tests in GUIDE](GUIDE.md#how-it-works-merge-and-tests).

## Main limits

- The published 18.9-million-line benchmark uses generated data.
- Each record type commits separately, so a failed comment load can leave communities, authors and posts already loaded.
- The Compose configuration favors local bulk loading, not production durability or replication, and it publishes PostgreSQL on all host interfaces with default credentials.

Full list: [Boundaries](GUIDE.md#boundaries)

Released under the [MIT License](LICENSE).

[Full guide and benchmark](GUIDE.md) · [Example queries](sql/example_queries.sql) · [Pipeline code](pipeline/)
