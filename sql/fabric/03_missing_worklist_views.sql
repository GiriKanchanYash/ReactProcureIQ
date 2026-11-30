/* ============================================================================
   Procure2Pay - the two worklist views missing from ReactProcureIQ_DW.

   Run in the Warehouse ReactProcureIQ_DW (New SQL query). Safe to re-run.

   Built only on objects that already exist in INFORMATION_MART:
     PO_RECEIPT_PERFORMANCE_VW, DIM_VENDOR_VW, INVOICE_360_VW

   Codes and formulas follow what the ProcureSpendIQ UI expects and documents:
     age bands      UNDER_30 / 31_60 / 61_90 / OVER_90
     imbalance      GR_WITHOUT_INVOICE (received, not invoiced)
                    RECEIPT_PENDING    (invoiced, not received)
     priority       ACT_NOW / PLAN_THIS_WEEK / MONITOR
     blocked        IS_OPEN = 1 AND EXCEPTION_CODE <> 'NONE'
     capturable     live discount window (deadline today or later)
     commitment     open invoices by due week; week one carries everything overdue

   These are reconstructions: column names and codes match the app, but the
   Snowflake originals (not available) may weight priority slightly differently.
   ========================================================================== */

DROP VIEW IF EXISTS INFORMATION_MART.GRIR_RECONCILIATION_WORKLIST_VW;
GO

CREATE VIEW INFORMATION_MART.GRIR_RECONCILIATION_WORKLIST_VW AS
WITH lines AS (
    SELECT
        p.PURCHASE_ORDER_NUMBER,
        p.PO_ITEM,
        p.VENDOR_ID,
        v.VENDOR_NAME,
        p.COMPANY_CODE,
        p.PURCHASING_ORG,
        p.PO_DATE,
        p.SCHEDULED_DELIVERY_DATE,
        TRY_CAST(p.FIRST_GR_DATE AS date)                       AS FIRST_GR_DATE,
        CAST(p.PO_AMOUNT AS float)                              AS PO_AMOUNT,
        CAST(COALESCE(p.GR_AMOUNT, 0) AS float)                 AS GR_AMOUNT,
        CAST(COALESCE(p.IR_AMOUNT, 0) AS float)                 AS IR_AMOUNT,
        CAST(p.GRIR_BALANCE AS float)                           AS GRIR_BALANCE,
        ABS(CAST(COALESCE(p.GR_AMOUNT, 0) AS float)
            - CAST(COALESCE(p.IR_AMOUNT, 0) AS float))          AS GRIR_EXPOSURE,
        COALESCE(p.GRIR_AGE_DAYS, 0)                            AS GRIR_AGE_DAYS
    FROM INFORMATION_MART.PO_RECEIPT_PERFORMANCE_VW p
    LEFT JOIN INFORMATION_MART.DIM_VENDOR_VW v
           ON v.VENDOR_ID = p.VENDOR_ID
),
scored AS (
    SELECT
        l.*,
        CASE
            WHEN l.GRIR_AGE_DAYS <= 30 THEN 'UNDER_30'
            WHEN l.GRIR_AGE_DAYS <= 60 THEN '31_60'
            WHEN l.GRIR_AGE_DAYS <= 90 THEN '61_90'
            ELSE 'OVER_90'
        END AS AGE_BUCKET,
        CASE
            WHEN l.GR_AMOUNT > l.IR_AMOUNT THEN 'GR_WITHOUT_INVOICE'
            ELSE 'RECEIPT_PENDING'
        END AS IMBALANCE_TYPE,
        /* 0-100: age carries 60 points (capped at 180 days), exposure 40
           points (capped at 100,000). */
        ROUND(
              60.0 * (CASE WHEN l.GRIR_AGE_DAYS > 180 THEN 180 ELSE l.GRIR_AGE_DAYS END) / 180.0
            + 40.0 * (CASE WHEN l.GRIR_EXPOSURE > 100000 THEN 100000 ELSE l.GRIR_EXPOSURE END) / 100000.0
        , 1) AS PRIORITY_SCORE
    FROM lines l
    WHERE l.GRIR_EXPOSURE >= 0.01          -- only PO lines where GR and IR disagree
)
SELECT
    PURCHASE_ORDER_NUMBER,
    PO_ITEM,
    VENDOR_ID,
    VENDOR_NAME,
    COMPANY_CODE,
    PURCHASING_ORG,
    PO_DATE,
    SCHEDULED_DELIVERY_DATE,
    FIRST_GR_DATE,
    PO_AMOUNT,
    GR_AMOUNT,
    IR_AMOUNT,
    COALESCE(GRIR_BALANCE, GR_AMOUNT - IR_AMOUNT) AS GRIR_BALANCE,
    GRIR_EXPOSURE,
    GRIR_AGE_DAYS,
    AGE_BUCKET,
    IMBALANCE_TYPE,
    CASE
        WHEN GRIR_AGE_DAYS > 90 THEN 'ACT_NOW'
        WHEN GRIR_AGE_DAYS > 30 THEN 'PLAN_THIS_WEEK'
        ELSE 'MONITOR'
    END AS PRIORITY_BAND,
    PRIORITY_SCORE,
    CASE IMBALANCE_TYPE
        WHEN 'GR_WITHOUT_INVOICE' THEN
            CONCAT('Goods received but not invoiced: GR ', CAST(ROUND(GR_AMOUNT, 2) AS varchar(32)),
                   ' vs IR ', CAST(ROUND(IR_AMOUNT, 2) AS varchar(32)),
                   ', open ', CAST(GRIR_AGE_DAYS AS varchar(12)), ' days. Chase the vendor invoice',
                   CASE WHEN GRIR_AGE_DAYS > 90 THEN ' or write back the accrual.' ELSE '.' END)
        ELSE
            CONCAT('Invoiced but goods receipt missing or short: IR ', CAST(ROUND(IR_AMOUNT, 2) AS varchar(32)),
                   ' vs GR ', CAST(ROUND(GR_AMOUNT, 2) AS varchar(32)),
                   ', open ', CAST(GRIR_AGE_DAYS AS varchar(12)), ' days. Confirm receipt with the plant',
                   ' or correct the quantity before payment.')
    END AS FINDING
FROM scored;
GO


DROP VIEW IF EXISTS INFORMATION_MART.CASH_COMMITMENT_SCHEDULE_VW;
GO

CREATE VIEW INFORMATION_MART.CASH_COMMITMENT_SCHEDULE_VW AS
WITH anchor AS (
    -- Monday of the current week (1900-01-01 was a Monday; independent of DATEFIRST)
    SELECT DATEADD(day,
                   (DATEDIFF(day, CAST('19000101' AS date), CAST(GETDATE() AS date)) / 7) * 7,
                   CAST('19000101' AS date)) AS THIS_WEEK
),
open_inv AS (
    SELECT
        i.VENDOR_ID,
        CAST(COALESCE(i.INVOICE_AMOUNT_LOCAL, 0) AS float) AS AMOUNT,
        CASE WHEN i.DISCOUNT_PERCENT > 0
                  AND i.DISCOUNT_DEADLINE >= CAST(GETDATE() AS date)
             THEN CAST(COALESCE(i.DISCOUNT_VALUE, 0) AS float) ELSE 0 END AS DISCOUNT_LIVE,
        CASE WHEN i.EXCEPTION_CODE <> 'NONE'
             THEN CAST(COALESCE(i.INVOICE_AMOUNT_LOCAL, 0) AS float) ELSE 0 END AS BLOCKED,
        DATEADD(day,
                (DATEDIFF(day, CAST('19000101' AS date), i.DUE_DATE) / 7) * 7,
                CAST('19000101' AS date)) AS DUE_WEEK,
        a.THIS_WEEK
    FROM INFORMATION_MART.INVOICE_360_VW i
    CROSS JOIN anchor a
    WHERE i.IS_OPEN = 1
      AND i.DUE_DATE IS NOT NULL
),
bucketed AS (
    SELECT
        CASE WHEN DUE_WEEK < THIS_WEEK THEN THIS_WEEK ELSE DUE_WEEK END AS WEEK_START,
        CASE WHEN DUE_WEEK < THIS_WEEK THEN 1 ELSE 0 END             AS IS_OVERDUE_CARRYOVER,
        VENDOR_ID, AMOUNT, DISCOUNT_LIVE, BLOCKED
    FROM open_inv
)
SELECT
    WEEK_START,
    IS_OVERDUE_CARRYOVER,
    COUNT(*)                         AS INVOICE_COUNT,
    COUNT(DISTINCT VENDOR_ID)        AS VENDOR_COUNT,
    ROUND(SUM(AMOUNT), 2)            AS COMMITTED_AMOUNT,
    ROUND(SUM(DISCOUNT_LIVE), 2)     AS DISCOUNT_CAPTURABLE,
    ROUND(SUM(BLOCKED), 2)           AS BLOCKED_AMOUNT
FROM bucketed
GROUP BY WEEK_START, IS_OVERDUE_CARRYOVER;
GO


/* Quick checks after creating the views */
SELECT TOP (10) * FROM INFORMATION_MART.GRIR_RECONCILIATION_WORKLIST_VW ORDER BY PRIORITY_SCORE DESC;
SELECT TOP (14) * FROM INFORMATION_MART.CASH_COMMITMENT_SCHEDULE_VW ORDER BY WEEK_START, IS_OVERDUE_CARRYOVER DESC;
