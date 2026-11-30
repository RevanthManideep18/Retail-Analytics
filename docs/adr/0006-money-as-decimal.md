# ADR 0006: Money is exact decimal; rounding happens only in reports

- **Status:** accepted (rounding rules to be finalized in Milestones 6 and 8)
- **Date:** 2026-11-30

## Context

Binary floating point can't represent most decimal fractions. Measured on 2026-11-30: `3 × 1.255` as DOUBLE gives `3.7649999999999997`, and `0.1 + 0.2 = 0.3` is `false`. DuckDB's CSV auto-detection reads `UnitPrice` as DOUBLE.

## Decision

- Prices are parsed with Python `Decimal` from the original text, never through `float`.
- A price must be a plain decimal (`-?digits(.digits)?`) with **at most 3 decimal places**. Currency symbols (`£1.25`) and extra precision (`1.2345`) are rejected, not cleaned.
- `line_amount = quantity × unit_price` is computed exactly, with no rounding in staging (DECIMAL(18,3)).
- Negative prices are allowed only on adjustment invoices (`A` prefix). Elsewhere they're rejected.
- Zero prices are accepted and flagged `zero_price`; prices with absolute value ≥ 1000.00 are flagged `price_outlier`.
- Preview files write decimals as JSON **strings** (`"3.765"`), so no reader can turn them into floats.
- **Planned (M6/M8):** reports round to pence (2 dp) once, on the final aggregate, using ROUND_HALF_UP. The exact rule will be documented in the reporting rules.

## Consequences

- Totals in staging are exact; any rounding difference in a report is explainable by one documented rounding step.
- Every later stage must declare DECIMAL types explicitly instead of trusting type detection.
