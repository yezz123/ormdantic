<!-- ormdantic-benchmark-report -->
## Ormdantic benchmark report

**sqlite / ci:** Ormdantic is 2.15x vs SQLAlchemy and 2.25x vs SQLModel (geometric mean of comparable cases).

| Case | Ormdantic | vs SQLAlchemy | vs SQLModel | Base/head | Scope |
| --- | ---: | ---: | ---: | ---: | --- |
| schema create/drop | 6.334 ms | 2.57x (2.22–2.83) | 2.52x (2.30–2.70) | 0.97x (0.89–1.03) | comparable |
| raw batch insert | 62.277 ms | 1.65x (1.59–1.72) | 1.64x (1.61–1.68) | 0.99x (0.97–1.00) | comparable |
| orm insert models | 193.687 ms | 1.55x (1.52–1.64) | 2.29x (2.15–2.31) | 1.00x (0.99–1.01) | comparable |
| orm update filtered | 3.999 ms | 1.11x (1.07–1.18) | 1.12x (1.08–1.13) | 1.03x (0.97–1.06) | comparable |
| orm upsert mixed | 22.232 ms | 36.80x (36.18–38.18) | 38.54x (38.06–40.68) | 0.99x (0.98–1.03) | comparable |
| orm delete filtered | 5.979 ms | 0.87x (0.60–1.26) | 0.86x (0.61–1.25) | 0.71x (0.50–1.75) | comparable |
| count all rows | 0.339 ms | 3.54x (3.24–3.96) | 3.64x (3.28–3.96) | 0.98x (0.88–1.24) | comparable |
| count equality filter | 0.353 ms | 3.79x (3.49–4.07) | 3.64x (3.37–4.03) | 0.98x (0.90–1.02) | comparable |
| count range filter | 0.416 ms | 3.23x (3.13–3.52) | 3.11x (2.92–3.29) | 0.98x (0.90–1.10) | comparable |
| aggregate filtered rows | 0.725 ms | 2.38x (2.06–2.51) | 2.27x (2.13–2.46) | 1.06x (1.00–1.12) | comparable |
| scalar projection read | 1.295 ms | 2.12x (2.08–2.19) | 2.16x (2.09–2.24) | 1.00x (0.95–1.12) | comparable |
| batched primary-key lookup | 92.784 ms | 2.17x (2.12–2.29) | 2.21x (2.17–2.41) | 1.02x (0.99–1.03) | comparable |
| paginated find_many | 2.098 ms | 1.70x (1.63–1.80) | 1.92x (1.82–1.97) | 1.02x (0.96–1.05) | comparable |
| ordered find_many | 2.866 ms | 1.52x (1.46–8.34) | 1.70x (1.60–1.76) | 1.01x (0.99–1.04) | comparable |
| hydrate flat rows | 2.044 ms | 1.67x (1.60–1.79) | 1.93x (1.87–2.01) | 1.04x (0.98–1.15) | comparable |
| serialize simple payloads | 0.503 ms | 0.84x (0.77–0.87) | 2.01x (1.84–2.05) | 0.99x (0.90–1.01) | diagnostic |
| serialize nested payloads | 0.261 ms | 0.94x (0.93–1.07) | 1.13x (1.12–1.25) | 0.98x (0.96–1.13) | diagnostic |
| hydrate relationship results | 5.700 ms | 1.02x (0.93–1.06) | 1.10x (1.04–1.12) | 1.00x (0.96–1.05) | comparable |
| one-to-many relationship loading | 2.265 ms | 1.79x (1.53–1.91) | 1.76x (1.72–1.88) | 1.01x (0.98–1.05) | comparable |
| many-to-one relationship loading | 2.276 ms | 1.55x (1.38–1.62) | 1.67x (1.49–1.76) | 1.06x (0.95–1.11) | comparable |
| nested relationship loading | 4.922 ms | 1.52x (1.39–1.61) | 1.59x (1.48–1.69) | 1.00x (0.95–1.06) | comparable |
