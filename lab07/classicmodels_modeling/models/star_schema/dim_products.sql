-- ✏️ YOUR TURN: 1 place to fill in, marked TODO 1. Then run the cell.
-- The product dimension, with its product line's description: a dimension is denormalized.
SELECT
    {{ dbt_utils.generate_surrogate_key(['productCode']) }} as product_key,
    productName as product_name,
    products.productLine as product_line,
    productScale as product_scale,
    productVendor as product_vendor,
    productDescription as product_description,
    textDescription as product_line_description
FROM {{var("source_schema")}}.products
JOIN {{var("source_schema")}}.productlines ON products.productLine = productlines.productLine  -- ✏️ TODO 1: the productlines table, through the variable
