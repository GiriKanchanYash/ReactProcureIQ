/* Run in the Warehouse (ReactProcureIQ_DW). Lists every object the app
   needs and whether it exists (name match is case-insensitive). */
WITH required (object_name, object_kind, used_by) AS (
    SELECT * FROM (VALUES
        ('INVOICE_360_VW',                      'VIEW', 'Control Tower, Invoice Desk, Vendor 360'),
        ('INVOICE_EXCEPTION_WORKLIST_VW',       'VIEW', 'Filters, exception mix, Agent Console'),
        ('THREE_WAY_MATCH_EXCEPTION_VW',        'VIEW', 'Invoice detail'),
        ('DISCOUNT_CAPTURE_WORKLIST_VW',        'VIEW', 'Cash & Discounts, Payment agent'),
        ('PAYMENT_RUN_WORKLIST_VW',             'VIEW', 'Cash overview, payment run'),
        ('CASH_COMMITMENT_SCHEDULE_VW',         'VIEW', 'Cash overview (13-week commitment)'),
        ('DUPLICATE_INVOICE_RISK_VW',           'VIEW', 'Invoice/vendor detail, Duplicate agent'),
        ('GRIR_RECONCILIATION_WORKLIST_VW',     'VIEW', 'Cash GR/IR tab, GR/IR agent, Agent Console snapshot'),
        ('VENDOR_RISK_PROFILE_VW',              'VIEW', 'Vendor 360, Vendor agent'),
        ('VENDOR_SPEND_CONCENTRATION_VW',       'VIEW', 'Vendor concentration'),
        ('SPEND_COMPLIANCE_WORKLIST_VW',        'VIEW', 'Compliance'),
        ('INVOICE_STATUS_HISTORY_VW',           'VIEW', 'Invoice detail'),
        ('WEIGHTED_DAYS_PAYABLE_OUTSTANDING_VW','VIEW', 'DPO trend'),
        ('PO_RECEIPT_PERFORMANCE_VW',           'VIEW', 'Vendor delivery history'),
        ('SAVED_INSIGHTS',                      'TABLE','Copilot saved insights'),
        ('GENIE_QUESTION_HISTORY',              'TABLE','Copilot frequent questions'),
        ('AGENT_ACTION_LOG',                    'TABLE','Agent Console actions (or AGENT_REVIEW_LOG)'),
        ('INVOICE_EXCEPTION_NOTE',              'TABLE','Invoice notes'),
        ('VENDOR_WATCHLIST',                    'TABLE','Vendor watchlist'),
        ('P_PROCESS_INVOICE_PAYMENT',           'PROC', 'Pay invoice'),
        ('P_LOAD_FULL_DATA_PIPELINE',           'PROC', 'Refresh pipeline')
    ) v (object_name, object_kind, used_by)
),
existing AS (
    SELECT TABLE_SCHEMA AS s, TABLE_NAME AS n FROM INFORMATION_SCHEMA.TABLES
    UNION ALL
    SELECT ROUTINE_SCHEMA, ROUTINE_NAME FROM INFORMATION_SCHEMA.ROUTINES
)
SELECT r.object_kind,
       r.object_name,
       CASE WHEN e.n IS NULL THEN 'MISSING' ELSE 'OK' END AS status,
       e.s AS found_in_schema,
       r.used_by
FROM required r
LEFT JOIN existing e
       ON UPPER(e.n) = r.object_name
      AND UPPER(e.s) IN ('INFORMATION_MART', 'DBO')
ORDER BY CASE WHEN e.n IS NULL THEN 0 ELSE 1 END, r.object_kind, r.object_name;
