-- The 27 state capitals, which the weather and air-quality loads fetch, in the order
-- (`pos`) their multi-location requests list the coordinates: do not reorder them.
-- `municipality_id` is IBGE's code; `lat` and `lon` are the city's middle, within 8 km of
-- the seat IBGE's list of localities (2022) gives, but for Porto Velho, whose seat that
-- list has 98 km too far south. Loaded by hand.

LOAD INTO 's3://vent-data/serve/capitals.parquet' REPLACE AS
SELECT pos, city, uf, region, lat, lon, municipality_id
FROM (VALUES
  (0, 'Rio Branco', 'AC', 'Norte', -9.9754, -67.8249, 1200401),
  (1, 'Maceió', 'AL', 'Nordeste', -9.6658, -35.7353, 2704302),
  (2, 'Macapá', 'AP', 'Norte', 0.0349, -51.0694, 1600303),
  (3, 'Manaus', 'AM', 'Norte', -3.1190, -60.0217, 1302603),
  (4, 'Salvador', 'BA', 'Nordeste', -12.9714, -38.5014, 2927408),
  (5, 'Fortaleza', 'CE', 'Nordeste', -3.7319, -38.5267, 2304400),
  (6, 'Brasília', 'DF', 'Centro-Oeste', -15.7939, -47.8828, 5300108),
  (7, 'Vitória', 'ES', 'Sudeste', -20.3155, -40.3128, 3205309),
  (8, 'Goiânia', 'GO', 'Centro-Oeste', -16.6869, -49.2648, 5208707),
  (9, 'São Luís', 'MA', 'Nordeste', -2.5307, -44.3068, 2111300),
  (10, 'Cuiabá', 'MT', 'Centro-Oeste', -15.6014, -56.0979, 5103403),
  (11, 'Campo Grande', 'MS', 'Centro-Oeste', -20.4697, -54.6201, 5002704),
  (12, 'Belo Horizonte', 'MG', 'Sudeste', -19.9167, -43.9345, 3106200),
  (13, 'Belém', 'PA', 'Norte', -1.4558, -48.4902, 1501402),
  (14, 'João Pessoa', 'PB', 'Nordeste', -7.1195, -34.8450, 2507507),
  (15, 'Curitiba', 'PR', 'Sul', -25.4284, -49.2733, 4106902),
  (16, 'Recife', 'PE', 'Nordeste', -8.0476, -34.8770, 2611606),
  (17, 'Teresina', 'PI', 'Nordeste', -5.0920, -42.8038, 2211001),
  (18, 'Rio de Janeiro', 'RJ', 'Sudeste', -22.9068, -43.1729, 3304557),
  (19, 'Natal', 'RN', 'Nordeste', -5.7945, -35.2110, 2408102),
  (20, 'Porto Alegre', 'RS', 'Sul', -30.0346, -51.2177, 4314902),
  (21, 'Porto Velho', 'RO', 'Norte', -8.7612, -63.9004, 1100205),
  (22, 'Boa Vista', 'RR', 'Norte', 2.8235, -60.6758, 1400100),
  (23, 'Florianópolis', 'SC', 'Sul', -27.5954, -48.5480, 4205407),
  (24, 'São Paulo', 'SP', 'Sudeste', -23.5505, -46.6333, 3550308),
  (25, 'Aracaju', 'SE', 'Nordeste', -10.9472, -37.0731, 2800308),
  (26, 'Palmas', 'TO', 'Norte', -10.2491, -48.3243, 1721000)
) AS c(pos, city, uf, region, lat, lon, municipality_id)
ORDER BY pos;
