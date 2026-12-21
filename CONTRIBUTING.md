# Contributing

How changes are named follows [basalt's](https://github.com/leonardomb1/basalt/blob/main/CONTRIBUTING.md).

## Commit subjects

One line, `type(area): what changed`, lowercase, no body:

```
feat(pipelines): highway accidents since 2017, from the PRF
fix(pipelines): a revised contract replaces the one it amends
feat(catalog)!: company_sanctions is now sanctions
```

The area is the part of vent-data the change is about (`pipelines`, `catalog`, `windmill`, ...). The types:

| type | for |
|---|---|
| `feat` | a new table, column or source |
| `fix` | a wrong or missing value |
| `perf` | a table that loads or reads faster |
| `!` before the colon, any type | a change that breaks whoever uses it |
| `docs`, `refactor`, `test`, `ci`, `build`, `style`, `chore` | what no user of the data sees |

## A new dataset

1. Its row in `catalog/datasets.csv`, with the licence read at the source. What
   may not be republished is `excluded`, with the reason in `notes`.
2. `pipelines/<name>.sql`, and `windmill/fetch/<name>.ts` when basalt cannot read
   the source itself. Identifiers such as CNPJ stay text.
3. Its job in `windmill/jobs.json`, then `python3 -I windmill/gen.py`. The files in
   `windmill/jobs/` are generated: never edit them.
4. Its line in `pipelines/sources.sql`, so its age shows.

## Rules

- Comments are English and only head a file or a step, when needed.
- No key, token or server address goes in the repository: keys are read from the
  environment or from Windmill's secrets.
- CI runs `basalt check` on every pipeline, and fails when `windmill/jobs/` is not
  what `gen.py` writes.
