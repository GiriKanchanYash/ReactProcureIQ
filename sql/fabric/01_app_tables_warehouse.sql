/* ============================================================================
   Procure2Pay - application tables for a Microsoft Fabric WAREHOUSE.

   Fabric counterpart of the Snowflake app tables (SAVED_INSIGHTS,
   GENIE_QUESTION_HISTORY, AGENT_ACTION_LOG, INVOICE_EXCEPTION_NOTE,
   VENDOR_WATCHLIST) and P2P_AGENT.POLICY_KB.

   Fabric Warehouse differences handled by the app (app/services/app_state.py):
   * no DEFAULT constraints  -> ids and timestamps are supplied by the app
   * no nvarchar             -> varchar (UTF-8 collation)
   * case-sensitive names    -> the app resolves names case-insensitively

   Idempotent: safe to re-run. Replace INFORMATION_MART / P2P_AGENT if you set
   FABRIC_SCHEMA / FABRIC_AGENT_SCHEMA to other values.

   Using a LAKEHOUSE for these tables instead? See 02_app_tables_lakehouse.sql
   and set the ONELAKE_*_PATH variables.
   ========================================================================== */

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'INFORMATION_MART')
    EXEC('CREATE SCHEMA INFORMATION_MART');
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'P2P_AGENT')
    EXEC('CREATE SCHEMA P2P_AGENT');
GO

IF OBJECT_ID('INFORMATION_MART.SAVED_INSIGHTS') IS NULL
CREATE TABLE INFORMATION_MART.SAVED_INSIGHTS (
    INSIGHT_ID          BIGINT          NOT NULL,
    CREATED_AT          DATETIME2(6)    NOT NULL,
    CREATED_BY          VARCHAR(256)    NULL,
    PERSONA             VARCHAR(64)     NULL,
    PAGE                VARCHAR(64)     NULL,
    TITLE               VARCHAR(512)    NULL,
    QUESTION            VARCHAR(8000)   NULL,
    VERIFIED_QUERY_NAME VARCHAR(256)    NULL,
    SQL_TEXT            VARCHAR(8000)   NULL,
    TAGS                VARCHAR(1024)   NULL
);
GO

/* "USER" in Snowflake is a reserved word in T-SQL; the app accepts USER_NAME
   (preferred), USER or USERNAME. */
IF OBJECT_ID('INFORMATION_MART.GENIE_QUESTION_HISTORY') IS NULL
CREATE TABLE INFORMATION_MART.GENIE_QUESTION_HISTORY (
    NORMALIZED_QUERY    VARCHAR(4000)   NOT NULL,
    TYPE                VARCHAR(64)     NULL,
    PERSONA             VARCHAR(64)     NULL,
    USER_NAME           VARCHAR(256)    NULL,
    FREQUENCY           INT             NULL,
    LAST_ASKED_AT       DATETIME2(6)    NULL
);
GO

IF OBJECT_ID('INFORMATION_MART.AGENT_ACTION_LOG') IS NULL
CREATE TABLE INFORMATION_MART.AGENT_ACTION_LOG (
    ACTION_ID           BIGINT          NOT NULL,
    AGENT_KEY           VARCHAR(64)     NOT NULL,
    ENTITY_TYPE         VARCHAR(64)     NULL,
    ENTITY_ID           VARCHAR(128)    NULL,
    COMPANY_CODE        VARCHAR(32)     NULL,
    ACTION_TAKEN        VARCHAR(80)     NULL,
    EXPOSURE_AMOUNT     DECIMAL(18, 2)  NULL,
    RECOMMENDATION      VARCHAR(4000)   NULL,
    NOTES               VARCHAR(4000)   NULL,
    SOURCE              VARCHAR(128)    NULL,
    ACTED_BY            VARCHAR(256)    NULL,
    ACTED_AT            DATETIME2(6)    NOT NULL
);
GO

IF OBJECT_ID('INFORMATION_MART.INVOICE_EXCEPTION_NOTE') IS NULL
CREATE TABLE INFORMATION_MART.INVOICE_EXCEPTION_NOTE (
    NOTE_ID             BIGINT          NOT NULL,
    INVOICE_NUMBER      VARCHAR(64)     NOT NULL,
    COMPANY_CODE        VARCHAR(32)     NULL,
    FISCAL_YEAR         VARCHAR(8)      NULL,
    EXCEPTION_CODE      VARCHAR(64)     NULL,
    RESOLUTION          VARCHAR(128)    NULL,
    NOTES               VARCHAR(4000)   NULL,
    CREATED_BY          VARCHAR(256)    NULL,
    CREATED_AT          DATETIME2(6)    NOT NULL
);
GO

IF OBJECT_ID('INFORMATION_MART.VENDOR_WATCHLIST') IS NULL
CREATE TABLE INFORMATION_MART.VENDOR_WATCHLIST (
    WATCH_ID            BIGINT          NOT NULL,
    VENDOR_ID           VARCHAR(64)     NOT NULL,
    REASON_CODE         VARCHAR(64)     NULL,
    RISK_SCORE          DECIMAL(9, 2)   NULL,
    NOTES               VARCHAR(4000)   NULL,
    STATUS              VARCHAR(32)     NULL,      -- app writes P2P_WATCHLIST_DEFAULT_STATUS (ACTIVE)
    ADDED_BY            VARCHAR(256)    NULL,
    ADDED_AT            DATETIME2(6)    NOT NULL
);
GO

IF OBJECT_ID('P2P_AGENT.POLICY_KB') IS NULL
CREATE TABLE P2P_AGENT.POLICY_KB (
    CLAUSE_ID           VARCHAR(32)     NOT NULL,
    POLICY_DOMAIN       VARCHAR(32)     NOT NULL,  -- INVOICE / PAYMENT / DUPLICATE / GRIR / VENDOR
    CLAUSE_TITLE        VARCHAR(256)    NULL,
    CLAUSE_TEXT         VARCHAR(8000)   NULL,
    THRESHOLD_VALUE     VARCHAR(128)    NULL,
    OWNER_ROLE          VARCHAR(64)     NULL
);
GO

/* Copy the policy clauses from Snowflake (PROCURE2PAY.P2P_AGENT.POLICY_KB),
   e.g. with a Fabric Data pipeline / Copy job, or INSERT them here. The Agent
   Console works without them but cites "(no policy excerpts available)". */
