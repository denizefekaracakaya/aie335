-- ✏️ YOUR TURN: 1 place to fill in, marked TODO 1. Then run the cell.
-- The employee dimension: the sales representatives.
SELECT
    {{ dbt_utils.generate_surrogate_key(['employeeNumber']) }} as employee_key,
    lastName as employee_last_name,
    firstName as employee_first_name,
    jobTitle as job_title,
    email as email
FROM {{var("source_schema")}}.employees  -- ✏️ TODO 1: the employees table, through the variable source_schema
