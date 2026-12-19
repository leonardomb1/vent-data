# vent-data

The data library vent serves: basalt pipelines that pull public sources into
Cloudflare R2 (bucket `vent-data`), and the catalog that says what each dataset
is, where it comes from and whether it may be sold.

- `pipelines/<name>.sql`: one basalt script per dataset. It merges the source
  into a Delta table `s3://vent-data/lake/<table>/` (UPSERT on the table's key,
  so a revised value replaces the old one), then rewrites the serving snapshot
  `s3://vent-data/serve/<table>.parquet`, the one file vent reads.
- `catalog/datasets.csv`: every dataset, live or planned, with its source,
  licence, `commercial` (`yes`, `attribution`, `check`, `no`), refresh cadence
  and status. A dataset whose `commercial` is `no` or `check` is not sold until
  its licence is settled.
- `run.sh NAME [-p k=v ...]`: runs one pipeline from this host with the R2
  writer's keys from `../vent-sample/r2/writer.env` in the environment.

Pipelines started as `vent-sample/ingest` (2026-12-17).
