-- =====================================================
-- Project   : Retail Data Engineering Platform
-- Migration : 004
-- Purpose   : Initialize version 1 Data Quality rules
-- =====================================================

MERGE INTO ${catalog}.metadata.dq_rules AS target
USING (
    SELECT
        rule_id,
        1 AS rule_version,
        dataset_name,
        column_name,
        rule_type,
        operator,
        rule_value,
        description,
        true AS is_active,
        current_timestamp() AS created_at
    FROM VALUES

        -- =============================================
        -- CUSTOMERS: Completeness
        -- =============================================

        ('CUS_001', 'customers', 'CustomerID',
         'NOT_NULL', NULL, NULL,
         'Customer ID is required'),

        ('CUS_002', 'customers', 'CustomerName',
         'NOT_NULL', NULL, NULL,
         'Customer name is required'),

        ('CUS_003', 'customers', 'City',
         'NOT_NULL', NULL, NULL,
         'Customer city is required'),

        ('CUS_004', 'customers', 'Email',
         'NOT_NULL', NULL, NULL,
         'Customer email is required'),

        ('CUS_005', 'customers', 'RegistrationDate',
         'NOT_NULL', NULL, NULL,
         'Registration date is required'),

        ('CUS_006', 'customers', 'UpdatedAt',
         'NOT_NULL', NULL, NULL,
         'Event timestamp is required'),

        -- =============================================
        -- CUSTOMERS: Validity
        -- =============================================

        ('CUS_007', 'customers', 'CustomerID',
         'COMPARISON', 'GT', '0',
         'Customer ID must be positive'),

        ('CUS_008', 'customers', 'CustomerName',
         'NOT_EMPTY', NULL, NULL,
         'Customer name must not be blank'),

        ('CUS_009', 'customers', 'City',
         'NOT_EMPTY', NULL, NULL,
         'Customer city must not be blank'),

        ('CUS_010', 'customers', 'Email',
         'NOT_EMPTY', NULL, NULL,
         'Customer email must not be blank'),

        ('CUS_011', 'customers', 'Email',
         'REGEX', NULL, r'^[^@ ]+@[^@ ]+\.[^@ ]+$$',
         'Customer email must match the supported format'),

        -- =============================================
        -- PRODUCTS: Completeness
        -- =============================================

        ('PRD_001', 'products', 'ProductID',
         'NOT_NULL', NULL, NULL,
         'Product ID is required'),

        ('PRD_002', 'products', 'ProductName',
         'NOT_NULL', NULL, NULL,
         'Product name is required'),

        ('PRD_003', 'products', 'Category',
         'NOT_NULL', NULL, NULL,
         'Product category is required'),

        ('PRD_004', 'products', 'Price',
         'NOT_NULL', NULL, NULL,
         'Product price is required'),

        ('PRD_005', 'products', 'UpdatedAt',
         'NOT_NULL', NULL, NULL,
         'Event timestamp is required'),

        -- =============================================
        -- PRODUCTS: Validity
        -- =============================================

        ('PRD_006', 'products', 'ProductID',
         'COMPARISON', 'GT', '0',
         'Product ID must be positive'),

        ('PRD_007', 'products', 'ProductName',
         'NOT_EMPTY', NULL, NULL,
         'Product name must not be blank'),

        ('PRD_008', 'products', 'Category',
         'NOT_EMPTY', NULL, NULL,
         'Product category must not be blank'),

        ('PRD_009', 'products', 'Price',
         'COMPARISON', 'GT', '0',
         'Product price must be positive'),

        ('PRD_010', 'products', 'Price',
         'NOT_NAN', NULL, NULL,
         'Product price must not be NaN'),

        ('PRD_011', 'products', 'Price',
         'IS_FINITE', NULL, NULL,
         'Product price must be finite'),

        -- =============================================
        -- SALES: Completeness
        -- =============================================

        ('SAL_001', 'sales', 'SaleID',
         'NOT_NULL', NULL, NULL,
         'Sale ID is required'),

        ('SAL_002', 'sales', 'CustomerID',
         'NOT_NULL', NULL, NULL,
         'Customer reference is required'),

        ('SAL_003', 'sales', 'ProductID',
         'NOT_NULL', NULL, NULL,
         'Product reference is required'),

        ('SAL_004', 'sales', 'Quantity',
         'NOT_NULL', NULL, NULL,
         'Sale quantity is required'),

        ('SAL_005', 'sales', 'SaleDate',
         'NOT_NULL', NULL, NULL,
         'Sale date is required'),

        ('SAL_006', 'sales', 'UpdatedAt',
         'NOT_NULL', NULL, NULL,
         'Event timestamp is required'),

        -- =============================================
        -- SALES: Validity
        -- =============================================

        ('SAL_007', 'sales', 'SaleID',
         'COMPARISON', 'GT', '0',
         'Sale ID must be positive'),

        ('SAL_008', 'sales', 'CustomerID',
         'COMPARISON', 'GT', '0',
         'Customer reference must be positive'),

        ('SAL_009', 'sales', 'ProductID',
         'COMPARISON', 'GT', '0',
         'Product reference must be positive'),

        ('SAL_010', 'sales', 'Quantity',
         'COMPARISON', 'GT', '0',
         'Sale quantity must be positive')

    AS rules (
        rule_id,
        dataset_name,
        column_name,
        rule_type,
        operator,
        rule_value,
        description
    )
) AS source
ON target.rule_id = source.rule_id
AND target.rule_version = source.rule_version

WHEN NOT MATCHED THEN INSERT (
    rule_id,
    rule_version,
    dataset_name,
    column_name,
    rule_type,
    operator,
    rule_value,
    description,
    is_active,
    created_at
)
VALUES (
    source.rule_id,
    source.rule_version,
    source.dataset_name,
    source.column_name,
    source.rule_type,
    source.operator,
    source.rule_value,
    source.description,
    source.is_active,
    source.created_at
);