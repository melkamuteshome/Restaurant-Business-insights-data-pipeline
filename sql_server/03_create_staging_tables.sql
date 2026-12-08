USE restaurant_db;
GO

-- ============================================
-- TABLE 1: DATE DIMENSION
-- ============================================

IF OBJECT_ID('staging.date_dimension', 'U') IS NULL
BEGIN
    CREATE TABLE staging.date_dimension (
        full_date       DATE NOT NULL,
        date_key        INT NOT NULL,
        year            SMALLINT NOT NULL,
        quarter         TINYINT NOT NULL,
        month           TINYINT NOT NULL,
        month_name      NVARCHAR(15),
        week            TINYINT,
        day_of_month    TINYINT,
        day_of_week     NVARCHAR(15),
        is_weekend      BIT,

        CONSTRAINT PK_staging_date_dimension
            PRIMARY KEY (date_key)
    );
END;
GO

-- ============================================
-- TABLE 2: ENRICHED ORDER ITEMS
-- ============================================

IF OBJECT_ID('staging.order_items_enriched', 'U') IS NULL
BEGIN
    CREATE TABLE staging.order_items_enriched (
        APP_NAME                 NVARCHAR(100),
        RESTAURANT_ID            NVARCHAR(100),
        CREATION_TIME_UTC        DATETIME2(7),
        ORDER_ID                 NVARCHAR(100),
        USER_ID                  NVARCHAR(100),
        PRINTED_CARD_NUMBER      NVARCHAR(100),
        IS_LOYALTY               BIT,
        CURRENCY                 NVARCHAR(10),
        LINEITEM_ID              NVARCHAR(100),
        ITEM_CATEGORY            NVARCHAR(255),
        ITEM_NAME                NVARCHAR(500),
        ITEM_PRICE               DECIMAL(19,4),
        ITEM_QUANTITY            INT,
        ITEM_AMOUNT              DECIMAL(19,4),
        OPTION_COUNT             INT,
        TOTAL_OPTION_AMOUNT      DECIMAL(19,4),
        UNIT_PRICE               DECIMAL(19,4),
        BASE_ITEM_AMOUNT         DECIMAL(19,4),
        IS_PRICING_ANOMALY       BIT,
        PRICING_QUALITY_STATUS   NVARCHAR(100)
    );
END;
GO

-- ============================================
-- TABLE 3: ORDER ITEM OPTIONS
-- ============================================

IF OBJECT_ID('staging.order_item_options', 'U') IS NULL
BEGIN
    CREATE TABLE staging.order_item_options (
        ORDER_ID                 NVARCHAR(100),
        LINEITEM_ID              NVARCHAR(100),
        OPTION_GROUP_NAME        NVARCHAR(255),
        OPTION_NAME              NVARCHAR(500),
        OPTION_PRICE             DECIMAL(19,4),
        OPTION_QUANTITY          INT,
        OPTION_AMOUNT            DECIMAL(19,4),
        IS_POTENTIAL_DUPLICATE   BIT
    );
END;
GO