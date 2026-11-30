# Analytics and scientific contract

## Frozen identities

| Field | Verified value |
|---|---|
| Protocol | `T2H_LIVE_PROSPECTIVE_168H_V1` |
| Run / cohort | `20261010T111433Z-prospective-live-t2h-v1` / `prospective-t2h-20261010T120000Z` |
| Target interval | 2026-10-10 12:00 UTC through 2026-10-17 11:00 UTC, inclusive |
| Grid | 168 UTC hours × 63 locations = 10,584 slots |
| Evaluations | 10,584 `EVALUATED`; no missing or duplicate logical slots |
| Model SHA-256 | `bd5ee153b2709ac661557bdd11f8322b80de1264c65a27d1d6c79fbcf63ee66a` |
| Feature identity SHA-256 | `20a5d2fb56d9b7231f4c43b39ad7a833298d76b1bfd0f127b2b251c57e5d7fd2` |
| Features / provider / horizon | 73 / `ecmwf_ifs` / T+2h |

These are exporter assertions over source evidence, not values substituted for reading it. The browser never edits model, feature or protocol identity.

## Metric rules

- Paired denominator: rows where status is `EVALUATED`; XGBoost and Persistence always use the same rows.
- Signed error: `prediction - reference`; positive means warmer than the reference.
- MAE: mean absolute signed error. RMSE: square root of mean squared error. Bias: mean signed error. R² is undefined when fewer than two rows or the reference variance is zero.
- Improvement: Persistence error minus XGBoost error; positive is better for XGBoost. Percentage uses Persistence as denominator and is undefined at zero baseline.
- Interactive metrics recompute on exact, unsampled filtered rows. Chart points may use canvas rendering, but no chart-sampling path is used for official or exploratory statistics.

## Verified official result

| Metric | XGBoost | Persistence |
|---|---:|---:|
| MAE | 1.076518291 °C | 1.207388511 °C |
| RMSE | 1.331894174 °C | 1.629964363 °C |
| Bias | +0.897766949 °C | −0.006141345 °C |
| R² | 0.791667907 | 0.687986807 |

MAE improvement is 10.8391%; RMSE reduction is 18.2869%. XGBoost wins 44/63 location MAEs and 80/168 hourly MAEs. Issuance SLO at 60 seconds passes 0/168 cycles.

The reference is a later operational Open-Meteo ECMWF IFS forecast product, not station observations. This seven-day prospective evaluation does not establish long-term or nationwide superiority. Delayed ERA5 is `PREPARED_NOT_FETCHED` and is not represented as a result.

## Integrity exceptions

The original archive SHA-256 is `5162d960c89f9b944dc09c3e5ee46626ae766c5da8e26fe850f64d781eed0768`. All core scientific checksums pass; 202/204 declared entries pass. The two unchanged producer-runtime exceptions are `runtime/producer_cache/published_hours.json` and `runtime/producer_runtime.json`. They are not prediction errors and remain visible in the integrity/report section.

The exporter reconciles all 10,584 Parquet rows to all 10,584 state slots, including row content. It refuses any other checksum exception, archive mismatch, contract drift, duplicate, missing slot, invalid status/provenance, or metric parity failure.
