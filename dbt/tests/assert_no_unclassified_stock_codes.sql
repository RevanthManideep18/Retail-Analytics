-- Warn, don't fail: unclassified lines are kept OUT of net sales, so the
-- headline stays right; someone still has to classify them. Reconciliation
-- fails the run only when they are material (ADR 0015).
{{ config(severity = 'warn') }}
select * from {{ ref('unclassified_stock_codes') }}
