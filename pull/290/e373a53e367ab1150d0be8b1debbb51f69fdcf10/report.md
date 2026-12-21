<!-- ormdantic-benchmark-report -->
## Ormdantic benchmark report

**sqlite / ci:** Ormdantic is 2.27x vs SQLAlchemy and 2.39x vs SQLModel (geometric mean of comparable cases).

| Case | Ormdantic | vs SQLAlchemy | vs SQLModel | Base/head | Scope |
| --- | ---: | ---: | ---: | ---: | --- |
| schema create/drop | 5.754 ms | 3.08x (2.63–3.36) | 2.87x (2.59–3.25) | 1.03x (0.92–1.14) | comparable |
| raw batch insert | 78.383 ms | 1.62x (1.60–1.69) | 1.62x (1.60–1.65) | 1.00x (0.98–1.02) | comparable |
| orm insert models | 246.861 ms | 1.60x (1.51–1.62) | 2.51x (2.32–2.57) | 1.00x (0.94–1.01) | comparable |
| orm update filtered | 5.193 ms | 1.14x (1.10–1.18) | 1.13x (1.10–1.26) | 1.04x (0.99–1.11) | comparable |
| orm upsert mixed | 28.808 ms | 37.16x (35.68–38.08) | 38.72x (36.47–39.88) | 1.00x (0.96–1.10) | comparable |
| orm delete filtered | 5.646 ms | 1.26x (1.22–1.29) | 1.24x (1.22–1.28) | 1.02x (1.00–1.04) | comparable |
| count all rows | 0.354 ms | 3.64x (3.45–3.82) | 3.75x (3.54–3.97) | 0.88x (0.85–1.03) | comparable |
| count equality filter | 0.374 ms | 4.31x (3.80–4.89) | 4.03x (3.58–4.71) | 1.01x (0.91–1.16) | comparable |
| count range filter | 0.394 ms | 3.93x (3.64–4.10) | 3.91x (3.66–4.05) | 1.05x (0.94–1.16) | comparable |
| aggregate filtered rows | 0.783 ms | 2.37x (2.33–2.45) | 2.43x (2.24–2.54) | 1.00x (0.94–1.04) | comparable |
| scalar projection read | 1.396 ms | 2.15x (2.01–2.25) | 2.14x (2.00–2.20) | 1.01x (0.93–1.04) | comparable |
| batched primary-key lookup | 112.339 ms | 2.56x (2.23–2.77) | 2.61x (2.24–2.68) | 1.01x (0.87–1.14) | comparable |
| paginated find_many | 2.545 ms | 1.68x (1.62–1.74) | 1.92x (1.84–2.05) | 1.03x (0.99–1.05) | comparable |
| ordered find_many | 3.539 ms | 1.42x (1.35–1.54) | 1.62x (1.54–1.65) | 1.00x (0.95–1.02) | comparable |
| hydrate flat rows | 2.581 ms | 1.60x (1.53–1.68) | 1.88x (1.80–2.01) | 1.01x (0.97–1.11) | comparable |
| serialize simple payloads | 0.653 ms | 0.99x (0.97–1.00) | 2.10x (2.06–2.12) | 1.00x (0.96–1.02) | diagnostic |
| serialize nested payloads | 0.325 ms | 1.07x (0.99–1.79) | 1.25x (1.15–1.44) | 0.98x (0.89–1.11) | diagnostic |
| hydrate relationship results | 7.316 ms | 1.05x (0.98–4.64) | 1.12x (1.06–1.15) | 1.00x (0.98–1.03) | comparable |
| one-to-many relationship loading | 2.697 ms | 1.72x (1.58–1.84) | 1.77x (1.68–1.91) | 1.00x (0.98–1.07) | comparable |
| many-to-one relationship loading | 2.736 ms | 1.56x (1.51–1.67) | 1.64x (1.54–1.68) | 1.04x (0.99–1.11) | comparable |
| nested relationship loading | 6.073 ms | 1.52x (1.47–6.68) | 1.66x (1.58–1.68) | 1.01x (0.97–1.06) | comparable |
