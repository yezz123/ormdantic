<!-- ormdantic-benchmark-report -->
## Ormdantic benchmark report

**sqlite / ci:** Ormdantic is 2.29x vs SQLAlchemy and 2.38x vs SQLModel (geometric mean of comparable cases).

| Case | Ormdantic | vs SQLAlchemy | vs SQLModel | Base/head | Scope |
| --- | ---: | ---: | ---: | ---: | --- |
| schema create/drop | 3.018 ms | 3.17x (2.82–3.35) | 3.20x (2.90–3.35) | 0.90x (0.83–0.99) | comparable |
| raw batch insert | 55.294 ms | 1.53x (1.50–1.58) | 1.51x (1.48–1.56) | 0.99x (0.95–1.02) | comparable |
| orm insert models | 166.571 ms | 1.60x (1.45–1.63) | 2.30x (2.09–2.43) | 0.97x (0.88–1.00) | comparable |
| orm update filtered | 3.021 ms | 1.23x (1.18–1.27) | 1.23x (1.18–1.24) | 0.97x (0.93–1.00) | comparable |
| orm upsert mixed | 18.574 ms | 35.38x (33.20–36.71) | 37.32x (36.37–40.87) | 1.01x (0.96–1.05) | comparable |
| orm delete filtered | 3.643 ms | 1.30x (1.21–1.45) | 1.29x (1.20–1.43) | 0.84x (0.78–0.94) | comparable |
| count all rows | 0.332 ms | 3.69x (3.34–3.93) | 3.39x (3.19–3.77) | 0.87x (0.81–0.93) | comparable |
| count equality filter | 0.337 ms | 4.15x (3.65–4.36) | 4.22x (3.76–4.45) | 0.94x (0.84–1.03) | comparable |
| count range filter | 0.401 ms | 3.53x (3.16–3.68) | 3.55x (3.16–3.69) | 0.89x (0.78–0.93) | comparable |
| aggregate filtered rows | 0.703 ms | 2.56x (2.30–2.60) | 2.49x (2.21–2.58) | 0.96x (0.86–0.99) | comparable |
| scalar projection read | 1.376 ms | 2.00x (1.80–2.08) | 1.98x (1.74–2.07) | 0.94x (0.82–0.96) | comparable |
| batched primary-key lookup | 69.850 ms | 2.69x (2.49–2.87) | 2.27x (2.17–2.84) | 0.97x (0.86–1.01) | comparable |
| paginated find_many | 2.108 ms | 1.65x (1.54–1.75) | 1.90x (1.74–1.93) | 0.95x (0.88–1.00) | comparable |
| ordered find_many | 2.822 ms | 1.49x (1.46–1.52) | 1.66x (1.59–1.69) | 0.95x (0.93–0.97) | comparable |
| hydrate flat rows | 2.105 ms | 1.64x (1.55–1.67) | 1.77x (1.67–1.93) | 0.95x (0.90–1.00) | comparable |
| serialize simple payloads | 0.405 ms | 0.93x (0.88–0.98) | 2.09x (1.94–2.14) | 1.05x (0.95–1.08) | diagnostic |
| serialize nested payloads | 0.220 ms | 1.02x (0.92–1.22) | 1.23x (1.09–1.38) | 0.94x (0.82–1.08) | diagnostic |
| hydrate relationship results | 5.169 ms | 1.12x (1.03–6.72) | 1.18x (1.09–1.21) | 1.01x (0.96–1.04) | comparable |
| one-to-many relationship loading | 2.100 ms | 1.76x (1.54–1.96) | 1.85x (1.61–1.90) | 0.98x (0.94–1.02) | comparable |
| many-to-one relationship loading | 2.169 ms | 1.62x (1.50–1.74) | 1.73x (1.64–1.83) | 0.97x (0.94–1.12) | comparable |
| nested relationship loading | 4.372 ms | 1.66x (1.56–9.85) | 1.81x (1.73–1.86) | 1.00x (0.97–1.10) | comparable |
