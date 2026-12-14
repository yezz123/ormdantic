<!-- ormdantic-benchmark-report -->
## Ormdantic benchmark report

**sqlite / ci:** Ormdantic is 2.30x vs SQLAlchemy and 2.43x vs SQLModel (geometric mean of comparable cases).

| Case | Ormdantic | vs SQLAlchemy | vs SQLModel | Base/head | Scope |
| --- | ---: | ---: | ---: | ---: | --- |
| schema create/drop | 2.753 ms | 3.34x (2.84–3.51) | 3.24x (2.84–3.50) | 1.10x (0.93–1.16) | comparable |
| raw batch insert | 55.707 ms | 1.51x (1.48–1.60) | 1.50x (1.47–1.57) | 0.99x (0.97–1.04) | comparable |
| orm insert models | 166.443 ms | 1.65x (1.59–1.73) | 2.34x (2.30–2.43) | 0.97x (0.96–1.01) | comparable |
| orm update filtered | 2.938 ms | 1.23x (1.14–1.30) | 1.25x (1.13–1.29) | 1.02x (0.93–1.30) | comparable |
| orm upsert mixed | 18.826 ms | 37.37x (34.56–38.65) | 38.62x (36.44–40.52) | 1.05x (0.98–1.08) | comparable |
| orm delete filtered | 3.280 ms | 1.44x (1.18–1.59) | 1.44x (1.17–1.52) | 1.19x (0.81–1.26) | comparable |
| count all rows | 0.341 ms | 3.61x (3.33–3.75) | 3.57x (3.31–3.72) | 0.99x (0.90–1.03) | comparable |
| count equality filter | 0.387 ms | 3.68x (3.47–4.11) | 3.69x (3.51–4.04) | 0.96x (0.91–1.13) | comparable |
| count range filter | 0.421 ms | 3.35x (3.04–3.71) | 3.41x (3.28–3.77) | 0.99x (0.93–1.09) | comparable |
| aggregate filtered rows | 0.717 ms | 2.38x (2.28–2.56) | 2.45x (2.33–2.56) | 1.00x (0.96–1.05) | comparable |
| scalar projection read | 1.233 ms | 2.24x (1.90–2.47) | 2.27x (1.92–2.53) | 1.10x (0.97–1.19) | comparable |
| batched primary-key lookup | 61.615 ms | 2.79x (2.47–3.12) | 2.91x (2.21–3.28) | 1.00x (0.94–1.18) | comparable |
| paginated find_many | 2.143 ms | 1.61x (1.52–1.71) | 1.80x (1.67–1.86) | 1.03x (0.94–1.09) | comparable |
| ordered find_many | 2.599 ms | 1.64x (1.50–9.89) | 1.83x (1.66–1.86) | 1.09x (0.95–1.12) | comparable |
| hydrate flat rows | 2.197 ms | 1.66x (1.53–1.89) | 1.78x (1.74–1.94) | 0.90x (0.86–1.01) | comparable |
| serialize simple payloads | 0.453 ms | 0.84x (0.83–0.86) | 2.02x (1.97–2.09) | 1.04x (0.99–1.08) | diagnostic |
| serialize nested payloads | 0.243 ms | 0.97x (0.85–1.06) | 1.11x (1.01–1.25) | 0.94x (0.88–1.04) | diagnostic |
| hydrate relationship results | 5.326 ms | 1.07x (0.98–1.11) | 1.15x (1.07–1.19) | 1.01x (0.93–1.05) | comparable |
| one-to-many relationship loading | 2.081 ms | 1.76x (1.70–1.99) | 1.89x (1.77–2.11) | 0.97x (0.93–1.04) | comparable |
| many-to-one relationship loading | 2.164 ms | 1.61x (1.54–1.70) | 1.74x (1.66–1.84) | 0.99x (0.98–1.02) | comparable |
| nested relationship loading | 4.415 ms | 1.57x (1.43–1.66) | 1.70x (1.53–1.76) | 1.03x (0.93–1.09) | comparable |
