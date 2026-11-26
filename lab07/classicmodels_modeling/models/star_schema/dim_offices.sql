-- ✏️ YOUR TURN: 1 place to fill in, marked TODO 1. Then run the cell.
-- The office dimension: where the sales representatives work.
SELECT
    {{ dbt_utils.generate_surrogate_key(['officeCode']) }} as office_key,  -- ✏️ TODO 1: the surrogate key from officeCode
    postalCode as postal_code,
    city as city,
    state as state,
    country as country,
    territory as territory
FROM {{var("source_schema")}}.offices
