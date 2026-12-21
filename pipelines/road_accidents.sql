-- Accidents on Brazil's federal highways the highway police (PRF) attended, one
-- row an accident, from 2017: where (highway, km, city, coordinates), when, the
-- cause and kind, weather and road, and how many were killed, hurt or unhurt.
-- `municipality_id` is IBGE's code, found by the city's name and state,
-- accents, spaces and hyphens aside; null where the PRF's spelling fits none. A year is republished as it grows and is
-- replaced by its rows (`accident_id`). Data from the PRF's open data.

-- The folder of <year>.zip files, and the years in it.
PARAM dir STRING;
PARAM first INT;
PARAM last INT;

FOR EACH ROW OF (SELECT CAST(range AS VARCHAR) AS year FROM RANGE($first, $last + 1)) AS (year)
  SEQUENTIAL ON ERROR CONTINUE
  LOAD INTO 's3://vent-data/lake/road_accidents/' WITH (format = 'delta', table_properties = 'delta.enableDeletionVectors=true') UPSERT ON (accident_id) AS
  WITH m AS (
    SELECT municipality_id, uf, municipality, translate(upper(strip_accents(municipality)), ' ''-', '') AS name FROM 's3://vent-data/serve/municipalities.parquet'
  ), other_names AS (
    SELECT uf, prf, ibge FROM (VALUES
      ('MT', 'SANTOANTONIODOLEVERGER', 'SANTOANTONIODELEVERGER'), ('RS', 'SANTANADOLIVRAMENTO', 'SANTANADOLIVRAMENTO'),
      ('BA', 'MUQUEMDESAOFRANCISCO', 'MUQUEMDOSAOFRANCISCO'), ('RN', 'ACU', 'ASSU'), ('TO', 'FORTALEZADOTABOCAO', 'TABOCAO'),
      ('PE', 'BELEMDESAOFRANCISCO', 'BELEMDOSAOFRANCISCO'), ('BA', 'SANTATERESINHA', 'SANTATEREZINHA'), ('MT', 'POXOREO', 'POXOREU')
    ) AS v(uf, prf, ibge)
  ), a AS (
    SELECT * FROM IDENTIFIER($dir || '/' || $year || '.zip :: datatran' || $year || '.csv') WITH (format = 'csv', encoding = 'latin1', delimiter = ';', all_varchar = true)
  )
  SELECT CAST(CAST(a.id AS DOUBLE) AS BIGINT) AS accident_id,
         CAST(a.data_inversa || ' ' || a.horario AS TIMESTAMP) AS happened_at,
         CAST(a.data_inversa AS DATE) AS date,
         a.uf,
         m.municipality_id,
         COALESCE(m.municipality, a.municipio) AS municipality,
         try_cast(a.br AS INT) AS highway,
         try_cast(replace(a.km, ',', '.') AS DOUBLE) AS km,
         try_cast(replace(a.latitude, ',', '.') AS DOUBLE) AS lat,
         try_cast(replace(a.longitude, ',', '.') AS DOUBLE) AS lon,
         a.causa_acidente AS cause,
         a.tipo_acidente AS kind,
         NULLIF(a.classificacao_acidente, 'NA') AS severity,
         a.fase_dia AS daylight,
         a.condicao_metereologica AS weather,
         a.tipo_pista AS lanes,
         a.tracado_via AS road_shape,
         a.uso_solo = 'Sim' AS urban,
         CAST(a.pessoas AS INT) AS people,
         CAST(a.mortos AS INT) AS killed,
         CAST(a.feridos_graves AS INT) AS badly_hurt,
         CAST(a.feridos_leves AS INT) AS lightly_hurt,
         CAST(a.ilesos AS INT) AS unhurt,
         CAST(a.veiculos AS INT) AS vehicles,
         now() AS fetched_at
  FROM a
  LEFT JOIN other_names o ON o.uf = a.uf AND o.prf = translate(upper(strip_accents(a.municipio)), ' ''-', '')
  LEFT JOIN m ON m.uf = a.uf AND m.name = COALESCE(o.ibge, translate(upper(strip_accents(a.municipio)), ' ''-', ''))
  WHERE a.id IS NOT NULL AND a.id <> 'NA'
  QUALIFY row_number() OVER (PARTITION BY a.id ORDER BY a.horario) = 1;
END FOR;

-- The serving snapshot vent reads: one Parquet file, replaced at once.
LOAD INTO 's3://vent-data/serve/road_accidents.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/road_accidents/' ORDER BY uf, date, accident_id;
