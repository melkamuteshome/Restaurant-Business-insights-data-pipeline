USE restaurant_db;
GO

-- =============================================
-- RESTAURANT DATA QUALITY VALIDATION
-- Test 01: Missing critical values
-- =============================================

SELECT
    'Missing date keys' AS quality_check,
    COUNT(*) AS issue_count
FROM staging.date_dimension
WHERE date_key IS NULL

UNION ALL

SELECT
    'Missing order IDs',
    COUNT(*)
FROM staging.order_items_enriched
WHERE ORDER_ID IS NULL
   OR LTRIM(RTRIM(ORDER_ID)) = ''

UNION ALL

SELECT
    'Missing line item IDs',
    COUNT(*)
FROM staging.order_items_enriched
WHERE LINEITEM_ID IS NULL
   OR LTRIM(RTRIM(LINEITEM_ID)) = ''

UNION ALL

SELECT
    'Missing restaurant IDs',
    COUNT(*)
FROM staging.order_items_enriched
WHERE RESTAURANT_ID IS NULL
   OR LTRIM(RTRIM(RESTAURANT_ID)) = ''

UNION ALL

SELECT
    'Missing item prices',
    COUNT(*)
FROM staging.order_items_enriched
WHERE ITEM_PRICE IS NULL

UNION ALL

SELECT
    'Missing item quantities',
    COUNT(*)
FROM staging.order_items_enriched
WHERE ITEM_QUANTITY IS NULL

UNION ALL

SELECT
    'Missing option relationship keys',
    COUNT(*)
FROM staging.order_item_options
WHERE ORDER_ID IS NULL
   OR LINEITEM_ID IS NULL
   OR LTRIM(RTRIM(ORDER_ID)) = ''
   OR LTRIM(RTRIM(LINEITEM_ID)) = '';

-- =============================================
-- Test 02: Uniqueness and duplicate detection
-- =============================================

SELECT
    'Duplicate date keys' AS quality_check,
    COUNT(*) AS issue_count
FROM (
    SELECT date_key
    FROM staging.date_dimension
    GROUP BY date_key
    HAVING COUNT(*) > 1
) AS duplicates

UNION ALL

SELECT
    'Duplicate order line item keys',
    COUNT(*)
FROM (
    SELECT ORDER_ID, LINEITEM_ID
    FROM staging.order_items_enriched
    GROUP BY ORDER_ID, LINEITEM_ID
    HAVING COUNT(*) > 1
) AS duplicates

UNION ALL

SELECT
    'Potential duplicate option groups',
    COUNT(*)
FROM (
    SELECT
        ORDER_ID,
        LINEITEM_ID,
        OPTION_GROUP_NAME,
        OPTION_NAME,
        OPTION_PRICE,
        OPTION_QUANTITY,
        OPTION_AMOUNT
    FROM staging.order_item_options
    GROUP BY
        ORDER_ID,
        LINEITEM_ID,
        OPTION_GROUP_NAME,
        OPTION_NAME,
        OPTION_PRICE,
        OPTION_QUANTITY,
        OPTION_AMOUNT
    HAVING COUNT(*) > 1
) AS duplicates

UNION ALL

SELECT
    'Previously flagged duplicate option rows',
    COUNT(*)
FROM staging.order_item_options
WHERE IS_POTENTIAL_DUPLICATE = 1;