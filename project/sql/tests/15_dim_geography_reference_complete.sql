-- Every state code in the data has a reference row (name, region, type).
SELECT count(*) AS failing_rows, 'state codes without a reference row in dim_geography' AS detail
FROM marts.dim_geography
WHERE state_name IS NULL OR census_region IS NULL OR geography_type IS NULL;
