-- marts.dim_geography
-- Grain        : one row per state code present in the data, plus one "Not provided" member
--                (geography_key = 0) for complaints without a state (3,078 in the 2026-12-01 snapshot).
-- Business key : state_code as published (USPS code, or one long-form value the CFPB uses).
-- Primary key  : geography_key; 0 = not provided, otherwise row_number() over the sorted codes.
-- Attributes   : state name, U.S. Census Bureau region, geography type. ZIP codes are NOT used
--                (data minimisation, decision D9). A model test fails if a code has no reference row.
-- SCD          : Type 0 (static reference data).
CREATE OR REPLACE TABLE marts.dim_geography AS
WITH ref(state_code, state_name, census_region, geography_type) AS (VALUES
    ('AL','Alabama','South','State'), ('AK','Alaska','West','State'), ('AZ','Arizona','West','State'),
    ('AR','Arkansas','South','State'), ('CA','California','West','State'), ('CO','Colorado','West','State'),
    ('CT','Connecticut','Northeast','State'), ('DE','Delaware','South','State'), ('FL','Florida','South','State'),
    ('GA','Georgia','South','State'), ('HI','Hawaii','West','State'), ('ID','Idaho','West','State'),
    ('IL','Illinois','Midwest','State'), ('IN','Indiana','Midwest','State'), ('IA','Iowa','Midwest','State'),
    ('KS','Kansas','Midwest','State'), ('KY','Kentucky','South','State'), ('LA','Louisiana','South','State'),
    ('ME','Maine','Northeast','State'), ('MD','Maryland','South','State'), ('MA','Massachusetts','Northeast','State'),
    ('MI','Michigan','Midwest','State'), ('MN','Minnesota','Midwest','State'), ('MS','Mississippi','South','State'),
    ('MO','Missouri','Midwest','State'), ('MT','Montana','West','State'), ('NE','Nebraska','Midwest','State'),
    ('NV','Nevada','West','State'), ('NH','New Hampshire','Northeast','State'), ('NJ','New Jersey','Northeast','State'),
    ('NM','New Mexico','West','State'), ('NY','New York','Northeast','State'), ('NC','North Carolina','South','State'),
    ('ND','North Dakota','Midwest','State'), ('OH','Ohio','Midwest','State'), ('OK','Oklahoma','South','State'),
    ('OR','Oregon','West','State'), ('PA','Pennsylvania','Northeast','State'), ('RI','Rhode Island','Northeast','State'),
    ('SC','South Carolina','South','State'), ('SD','South Dakota','Midwest','State'), ('TN','Tennessee','South','State'),
    ('TX','Texas','South','State'), ('UT','Utah','West','State'), ('VT','Vermont','Northeast','State'),
    ('VA','Virginia','South','State'), ('WA','Washington','West','State'), ('WV','West Virginia','South','State'),
    ('WI','Wisconsin','Midwest','State'), ('WY','Wyoming','West','State'),
    ('DC','District of Columbia','South','Federal district'),
    ('PR','Puerto Rico','Territory','Territory'), ('GU','Guam','Territory','Territory'),
    ('VI','U.S. Virgin Islands','Territory','Territory'), ('MP','Northern Mariana Islands','Territory','Territory'),
    ('AS','American Samoa','Territory','Territory'),
    ('UNITED STATES MINOR OUTLYING ISLANDS','United States Minor Outlying Islands','Territory','Territory'),
    ('FM','Micronesia','Freely associated state','Freely associated state'),
    ('MH','Marshall Islands','Freely associated state','Freely associated state'),
    ('PW','Palau','Freely associated state','Freely associated state'),
    ('AA','Armed Forces Americas','Military','Military post'),
    ('AE','Armed Forces Europe/Middle East/Africa/Canada','Military','Military post'),
    ('AP','Armed Forces Pacific','Military','Military post')
), present AS (
    SELECT DISTINCT state_code FROM staging.stg_complaints WHERE state_code IS NOT NULL
)
SELECT 0 AS geography_key, CAST(NULL AS VARCHAR) AS state_code, 'Not provided' AS state_name,
       'Not provided' AS census_region, 'Not provided' AS geography_type
UNION ALL
SELECT
    CAST(row_number() OVER (ORDER BY p.state_code) AS INTEGER),
    p.state_code,
    r.state_name,          -- NULL here makes the model test `dim_geography_reference_complete` fail
    r.census_region,
    r.geography_type
FROM present p
LEFT JOIN ref r USING (state_code)
ORDER BY geography_key;
