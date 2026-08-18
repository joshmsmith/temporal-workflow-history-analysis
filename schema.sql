-- Fleet Analyzer — PostgreSQL schema
-- Run once after provisioning the Aurora cluster:
--   psql "$PG_DSN" -f schema.sql
--
-- wf_analysis_by_day stores one row per (workflow execution, billing day),
-- distributing each workflow's metrics across the calendar days it was alive
-- rather than bucketing everything at the workflow's end date.
--
-- Replaces three DynamoDB tables:
--   fleet-analyzer-wf       → wf_analysis_by_day (table)
--   fleet-analyzer-by-day   → wf_by_day          (materialized view)
--   fleet-analyzer-by-month → wf_by_month         (materialized view)

-- ── Core tables ───────────────────────────────────────────────────────────────

-- Legacy per-workflow table — retained for reference, no longer written to.
CREATE TABLE IF NOT EXISTS wf_analysis (
    wf_id              TEXT             NOT NULL,
    wf_run_id          TEXT             NOT NULL,
    namespace          TEXT             NOT NULL DEFAULT '',
    customertype       TEXT             NOT NULL DEFAULT '',
    workflow_type      TEXT             NOT NULL DEFAULT '',
    wf_start_date      DATE             NOT NULL,
    wf_end_date        DATE             NOT NULL,
    date_loaded        DATE             NOT NULL,
    billable_actions   BIGINT           NOT NULL DEFAULT 0,
    active_byte_secs   DOUBLE PRECISION NOT NULL DEFAULT 0,
    retained_byte_secs DOUBLE PRECISION NOT NULL DEFAULT 0,
    PRIMARY KEY (wf_id, wf_run_id)
);

CREATE INDEX IF NOT EXISTS idx_wf_analysis_end
    ON wf_analysis (wf_end_date, namespace, workflow_type, customertype);

-- One row per (workflow execution, billing day). A workflow active across N
-- days contributes N rows, each holding metrics for that slice of the day.
CREATE TABLE IF NOT EXISTS wf_analysis_by_day (
    wf_id              TEXT             NOT NULL,
    wf_run_id          TEXT             NOT NULL,
    billing_day        DATE             NOT NULL,
    namespace          TEXT             NOT NULL DEFAULT '',
    customertype       TEXT             NOT NULL DEFAULT '',
    workflow_type      TEXT             NOT NULL DEFAULT '',
    wf_start_date      DATE             NOT NULL,
    wf_end_date        DATE             NOT NULL,
    date_loaded        DATE             NOT NULL,
    billable_actions   BIGINT           NOT NULL DEFAULT 0,
    active_byte_secs   DOUBLE PRECISION NOT NULL DEFAULT 0,
    retained_byte_secs DOUBLE PRECISION NOT NULL DEFAULT 0,
    PRIMARY KEY (wf_id, wf_run_id, billing_day)
);

-- Covering index for the aggregation queries used by wf_by_day / wf_by_month
-- and for date-bounded reads. INCLUDE covers all columns read by GROUP BY so
-- REFRESH MATERIALIZED VIEW uses an index-only scan (no heap fetches).
CREATE INDEX IF NOT EXISTS idx_wf_analysis_by_day_billing
    ON wf_analysis_by_day (billing_day, namespace, workflow_type, customertype)
    INCLUDE (wf_id, wf_run_id, billable_actions, active_byte_secs, retained_byte_secs);

-- ── Materialized views ────────────────────────────────────────────────────────
-- Both views aggregate from wf_analysis_by_day so that QueryDayTable /
-- QueryMonthTable read pre-aggregated data instead of running a full GROUP BY.
-- period = billing_day for wf_by_day, TO_CHAR(...,'YYYY-MM') for wf_by_month.
-- total_workflows counts distinct executions active on each period, not
-- day-slices — a 30-day workflow contributes 1 to each of its 30 billing days.
-- CoordinatorWorkflow calls REFRESH MATERIALIZED VIEW CONCURRENTLY at the end
-- of each run so data stays current without blocking concurrent reads.

DROP MATERIALIZED VIEW IF EXISTS wf_by_day;
CREATE MATERIALIZED VIEW wf_by_day AS
SELECT
    billing_day                                AS period,
    namespace,
    workflow_type,
    customertype,
    -- PK uniqueness per (billing_day, wf_id, wf_run_id) makes DISTINCT redundant
    COUNT(*)                                   AS total_workflows,
    SUM(billable_actions)                      AS total_billable_actions,
    SUM(active_byte_secs)                      AS total_active_byte_secs,
    SUM(retained_byte_secs)                    AS total_retained_byte_secs
FROM wf_analysis_by_day
GROUP BY billing_day, namespace, workflow_type, customertype
WITH NO DATA;

-- Unique index required for REFRESH MATERIALIZED VIEW CONCURRENTLY.
-- Also serves as the primary lookup index for period-range queries.
CREATE UNIQUE INDEX idx_wf_by_day_pk
    ON wf_by_day (period, namespace, workflow_type, customertype)
    INCLUDE (total_workflows, total_billable_actions, total_active_byte_secs, total_retained_byte_secs);

-- Initial population so that subsequent REFRESH CONCURRENTLY calls from the
-- Lambda succeed (CONCURRENTLY requires a previously-populated view).
-- On large tables this may exceed the 45 s Data API limit and continue
-- server-side.
REFRESH MATERIALIZED VIEW wf_by_day;

DROP MATERIALIZED VIEW IF EXISTS wf_by_month;
CREATE MATERIALIZED VIEW wf_by_month AS
SELECT
    TO_CHAR(billing_day, 'YYYY-MM')            AS period,
    namespace,
    workflow_type,
    customertype,
    COUNT(DISTINCT (wf_id, wf_run_id))         AS total_workflows,
    SUM(billable_actions)                      AS total_billable_actions,
    SUM(active_byte_secs)                      AS total_active_byte_secs,
    SUM(retained_byte_secs)                    AS total_retained_byte_secs
FROM wf_analysis_by_day
GROUP BY TO_CHAR(billing_day, 'YYYY-MM'), namespace, workflow_type, customertype
WITH NO DATA;

-- Unique index required for REFRESH MATERIALIZED VIEW CONCURRENTLY.
-- period is TEXT ('YYYY-MM') — B-tree ordering lets BETWEEN range filters use it.
CREATE UNIQUE INDEX idx_wf_by_month_pk
    ON wf_by_month (period, namespace, workflow_type, customertype)
    INCLUDE (total_workflows, total_billable_actions, total_active_byte_secs, total_retained_byte_secs);

REFRESH MATERIALIZED VIEW wf_by_month;
