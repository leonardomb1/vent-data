-- 2022 Census: the homes of each municipality by how they are held (owned and
-- paid, owned with a loan running, rented, lent) or, for the ones nobody lives
-- in, why (vacant, seasonal), and by type (house, house in a condominium,
-- flat; `all` counts every type). IBGE, SIDRA tables 9928 and 9866, one state a
-- request. The census is done once a decade: run by hand, no schedule.
FOR EACH ROW OF (
  SELECT DISTINCT CAST(substr(CAST(municipality_id AS VARCHAR), 1, 2) AS VARCHAR) AS st
  FROM 's3://vent-data/lake/municipalities/'
) AS (st)
  SEQUENTIAL ON ERROR CONTINUE
  LOAD INTO 's3://vent-data/lake/census_housing/' WITH (format = 'delta') UPSERT ON (municipality_id, situation, home_type) AS
  SELECT CAST(D1C AS INT) AS municipality_id,
         CASE D5C WHEN '73126' THEN 'owned, paid' WHEN '4343' THEN 'owned, paying' WHEN '1055' THEN 'rented' WHEN '73553' THEN 'lent' ELSE 'other' END AS situation,
         CASE D6C WHEN '2932' THEN 'all' WHEN '6815' THEN 'house' WHEN '121264' THEN 'condominium house' ELSE 'flat' END AS home_type,
         CASE V WHEN '-' THEN 0 ELSE try_cast(V AS INT) END AS homes,
         now() AS fetched_at
  FROM 'https://servicodados.ibge.gov.br/api/v3/agregados/9928/periodos/2022/variaveis/381?localidades=N6%5BN3%5B${st}%5D%5D&classificacao=137%5B13233%5D%7C63%5B73126,4343,1055,73553,1058%5D%7C125%5B2932,6815,121264,3247%5D&view=flat' WITH (format = 'json')
  WHERE NC = '6'
  UNION ALL
  SELECT CAST(D1C AS INT),
         CASE D4C WHEN '486' THEN 'seasonal' ELSE 'vacant' END,
         CASE D5C WHEN '2932' THEN 'all' WHEN '6815' THEN 'house' WHEN '121264' THEN 'condominium house' ELSE 'flat' END,
         CASE V WHEN '-' THEN 0 ELSE try_cast(V AS INT) END,
         now()
  FROM 'https://servicodados.ibge.gov.br/api/v3/agregados/9866/periodos/2022/variaveis/13063?localidades=N6%5BN3%5B${st}%5D%5D&classificacao=3%5B486,487%5D%7C125%5B2932,6815,121264,3247%5D&view=flat' WITH (format = 'json')
  WHERE NC = '6';
END FOR;

-- The serving snapshot vent reads: one Parquet file, replaced at once.
LOAD INTO 's3://vent-data/serve/census_housing.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/census_housing/' ORDER BY municipality_id, situation, home_type;
