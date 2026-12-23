-- Brazil's national holidays and the federal government's optional days off, 2003 to
-- 2060, worked out from the laws and the date of Easter: Lei 662/1949 (as Lei
-- 10.607/2002 left it), Lei 6.802/1980, Lei 9.093/1995 and, from 2024 on, Lei
-- 14.759/2023. `type` is `national`, a holiday for all, or `optional` (ponto
-- facultativo), which binds the federal civil service alone though banks and many
-- others stop at Carnival and Corpus Christi too. The government's yearly order may add
-- bridge days or move the 28th of October. Checked against its order for 2026 (Portaria
-- MGI 11.460/2025). States and cities have holidays of their own, not here.
-- Loaded by hand, when a law changes.

LOAD INTO 's3://vent-data/serve/holidays.parquet' REPLACE AS
WITH y AS (SELECT CAST(range AS INT) + 2003 AS y FROM RANGE(58)),
a AS (SELECT y, y % 19 AS a, CAST(floor(y / 100.0) AS INT) AS b, y % 100 AS c FROM y),
d AS (SELECT y, a, b, c, CAST(floor(b / 4.0) AS INT) AS d, b % 4 AS e, CAST(floor((b - CAST(floor((b + 8) / 25.0) AS INT) + 1) / 3.0) AS INT) AS g, CAST(floor(c / 4.0) AS INT) AS i, c % 4 AS k FROM a),
h AS (SELECT y, a, e, i, k, (19 * a + b - d - g + 15) % 30 AS h FROM d),
l AS (SELECT y, a, h, (32 + 2 * e + 2 * i - h - k) % 7 AS l FROM h),
m AS (SELECT y, h + l - 7 * CAST(floor((a + 11 * h + 22 * l) / 451.0) AS INT) + 114 AS p FROM l),
easter AS (SELECT y, make_date(y, CAST(floor(p / 31.0) AS INT), p % 31 + 1) AS sunday FROM m),
fixed (month, day, name, type, law, since) AS (
  VALUES (1, 1, 'Confraternização Universal', 'national', 'Lei 662/1949', 2003), (4, 21, 'Tiradentes', 'national', 'Lei 662/1949', 2003), (5, 1, 'Dia Mundial do Trabalho', 'national', 'Lei 662/1949', 2003),
         (9, 7, 'Independência do Brasil', 'national', 'Lei 662/1949', 2003), (10, 12, 'Nossa Senhora Aparecida', 'national', 'Lei 6.802/1980', 2003), (10, 28, 'Dia do Servidor Público', 'optional', 'Lei 8.112/1990', 2003),
         (11, 2, 'Finados', 'national', 'Lei 662/1949', 2003), (11, 15, 'Proclamação da República', 'national', 'Lei 662/1949', 2003), (11, 20, 'Dia Nacional de Zumbi e da Consciência Negra', 'national', 'Lei 14.759/2023', 2024),
         (12, 24, 'Véspera do Natal (à tarde)', 'optional', NULL, 2003), (12, 25, 'Natal', 'national', 'Lei 662/1949', 2003), (12, 31, 'Véspera do Ano Novo (à tarde)', 'optional', NULL, 2003)
),
moving (days, name, type, law) AS (
  VALUES (-48, 'Carnaval', 'optional', NULL), (-47, 'Carnaval', 'optional', NULL), (-46, 'Quarta-Feira de Cinzas (até as 14 horas)', 'optional', NULL), (-2, 'Paixão de Cristo', 'national', 'Lei 9.093/1995'), (60, 'Corpus Christi', 'optional', NULL)
)
SELECT make_date(e.y, f.month, f.day) AS date, f.name, f.type, f.law, now() AS fetched_at FROM easter e CROSS JOIN fixed f WHERE e.y >= f.since
UNION ALL SELECT CAST(e.sunday + INTERVAL (m.days) DAY AS DATE), m.name, m.type, m.law, now() FROM easter e CROSS JOIN moving m
ORDER BY date;
