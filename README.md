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
  writer's keys from `r2/writer.env` (not in git) in the environment.
- `windmill/`: the scheduled jobs. `jobs.json` lists them, `gen.py` writes `jobs/`
  from the pipelines, and `fetch/` downloads what basalt cannot read by itself.

The tables are served by [vent-api](https://github.com/leonardomb1/vent-api), with
[vent](https://github.com/leonardomb1/vent) and
[basalt](https://github.com/leonardomb1/basalt). How to change things here:
[CONTRIBUTING.md](CONTRIBUTING.md).

## Licence

The code is MIT ([LICENSE](LICENSE)). The data is not covered by it: each dataset keeps its
publisher's licence, listed in `catalog/datasets.csv`. Some ask for credit, some for
derived data to be shared alike, and some allow no commercial use.
