-- ✏️ YOUR TURN: 1 place to fill in, marked TODO 1. Then run the cell.
-- The date dimension: the columns we need from the dates model.
with date_dimension as (
    select * from {{ ref('dates') }}  -- ✏️ TODO 1: the model dates, through ref()
)

SELECT
    date_day,
    day_of_week,
    day_of_month,
    day_of_year,
    week_of_year,
    month_of_year,
    month_name,
    quarter_of_year,
    year_number
FROM
    date_dimension d
