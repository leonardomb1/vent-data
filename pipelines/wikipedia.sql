-- The most-read pt.wikipedia articles of one day (yesterday by default, UTC), the
-- site's own pages (Especial:, Wikipédia:, ...) left out, merged by day and
-- article. Data from the Wikimedia pageviews API.

-- The day, as YYYY/MM/DD; empty for yesterday.
PARAM day STRING DEFAULT '';

LET d = CASE WHEN $day = '' THEN strftime(current_date - INTERVAL 1 DAY, '%Y/%m/%d') ELSE $day END;

LOAD INTO 's3://vent-data/lake/wikipedia_top/' WITH (format = 'delta') UPSERT ON (day, article) AS
SELECT CAST(strptime($d, '%Y/%m/%d') AS DATE) AS day,
       CAST(json_get(a, 'rank') AS INT) AS rank,
       replace(json_get(a, 'article'), '_', ' ') AS article,
       CAST(json_get(a, 'views') AS INT) AS views,
       now() AS fetched_at
FROM HTTP('https://wikimedia.org/api/rest_v1/metrics/pageviews/top/pt.wikipedia/all-access/' || $d) WITH (items = 'items', header = 'User-Agent: vent-sample-ingest/0.1 (public data demo)')
CROSS JOIN UNNEST(JSON_EACH(articles)) AS t(a)
WHERE json_get(a, 'article') NOT LIKE '%:%'
  AND json_get(a, 'article') <> 'Wikipédia:Página_principal';

-- The serving snapshot vent reads: one Parquet file a table, rewritten whole
-- after the merge (an R2 object is replaced at once, so a reader sees the old
-- file or the new one).
LOAD INTO 's3://vent-data/serve/wikipedia_top.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/wikipedia_top/';
