<!-- ormdantic-benchmark-report -->
## Ormdantic benchmark report

**sqlite / ci:** Ormdantic is 2.17x vs SQLAlchemy and 2.32x vs SQLModel (geometric mean of comparable cases).

| Case | Ormdantic | vs SQLAlchemy | vs SQLModel | Base/head | Scope |
| --- | ---: | ---: | ---: | ---: | --- |
| schema create/drop | 4.940 ms | 2.60x (2.47–2.68) | 2.79x (2.54–3.34) | 1.02x (0.99–1.05) | comparable |
| raw batch insert | 61.651 ms | 1.61x (1.55–1.76) | 1.56x (1.53–1.58) | 0.97x (0.95–1.00) | comparable |
| orm insert models | 196.664 ms | 1.55x (1.51–1.66) | 2.27x (2.21–2.42) | 0.94x (0.92–1.00) | comparable |
| orm update filtered | 5.932 ms | 1.17x (0.98–1.24) | 1.18x (1.03–1.27) | 1.01x (0.99–1.01) | comparable |
| orm upsert mixed | 23.547 ms | 30.41x (30.12–31.92) | 30.76x (30.17–33.52) | 1.02x (1.00–1.10) | comparable |
| orm delete filtered | 7.821 ms | 1.20x (1.16–1.29) | 1.28x (1.20–1.31) | 1.01x (1.00–1.02) | comparable |
| count all rows | 0.323 ms | 3.57x (3.51–3.83) | 3.48x (3.43–3.58) | 0.95x (0.91–0.97) | comparable |
| count equality filter | 0.370 ms | 3.58x (3.49–3.74) | 3.79x (3.52–3.88) | 0.95x (0.92–1.01) | comparable |
| count range filter | 0.417 ms | 3.37x (3.26–3.75) | 3.44x (3.29–3.75) | 0.93x (0.89–1.03) | comparable |
| aggregate filtered rows | 0.716 ms | 2.35x (2.33–2.37) | 2.38x (2.36–2.48) | 1.03x (0.99–1.05) | comparable |
| scalar projection read | 1.237 ms | 2.13x (1.88–2.24) | 2.15x (1.92–2.21) | 1.00x (0.89–1.03) | comparable |
| batched primary-key lookup | 64.527 ms | 2.97x (2.41–3.28) | 3.16x (2.42–3.26) | 1.39x (1.14–1.42) | comparable |
| paginated find_many | 2.195 ms | 1.59x (1.50–1.66) | 1.82x (1.71–1.93) | 1.02x (0.96–1.04) | comparable |
| ordered find_many | 2.907 ms | 1.48x (1.39–1.51) | 1.65x (1.55–1.73) | 1.02x (0.96–1.03) | comparable |
| hydrate flat rows | 2.192 ms | 1.70x (1.57–1.74) | 1.92x (1.78–2.00) | 1.02x (0.95–1.10) | comparable |
| serialize simple payloads | 0.496 ms | 1.00x (0.98–1.06) | 2.18x (2.12–2.27) | 1.01x (0.99–1.05) | diagnostic |
| serialize nested payloads | 0.265 ms | 1.12x (0.99–1.23) | 1.21x (1.07–1.39) | 0.94x (0.82–1.08) | diagnostic |
| hydrate relationship results | 5.969 ms | 0.97x (0.93–1.02) | 1.03x (1.00–1.06) | 1.00x (0.98–1.04) | comparable |
| one-to-many relationship loading | 2.279 ms | 1.59x (1.49–1.71) | 1.73x (1.58–1.80) | 1.00x (0.96–1.09) | comparable |
| many-to-one relationship loading | 2.295 ms | 1.47x (1.40–1.50) | 1.59x (1.51–1.74) | 1.01x (0.99–1.12) | comparable |
| nested relationship loading | 4.896 ms | 1.52x (1.43–8.61) | 1.60x (1.52–1.65) | 1.00x (0.95–1.06) | comparable |
