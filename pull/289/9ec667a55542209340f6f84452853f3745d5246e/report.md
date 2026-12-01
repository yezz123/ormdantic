<!-- ormdantic-benchmark-report -->
## Ormdantic benchmark report

**sqlite / ci:** Ormdantic is 2.23x vs SQLAlchemy and 2.23x vs SQLModel (geometric mean of comparable cases).

| Case | Ormdantic | vs SQLAlchemy | vs SQLModel | Base/head | Scope |
| --- | ---: | ---: | ---: | ---: | --- |
| schema create/drop | 8.002 ms | 5.31x (0.86–9.62) | 1.93x (0.33–6.04) | 0.64x (0.11–1.16) | comparable |
| raw batch insert | 61.386 ms | 2.74x (1.45–5.46) | 3.22x (1.62–4.30) | 1.00x (0.56–1.80) | comparable |
| orm insert models | 330.976 ms | 2.59x (1.11–3.61) | 2.79x (1.39–3.88) | 0.96x (0.52–1.54) | comparable |
| orm update filtered | 8.004 ms | 0.96x (0.91–2.51) | 1.00x (0.87–5.30) | 0.98x (0.92–1.01) | comparable |
| orm upsert mixed | 41.229 ms | 17.10x (6.88–29.08) | 18.86x (7.52–31.13) | 0.65x (0.25–1.04) | comparable |
| orm delete filtered | 9.930 ms | 1.17x (1.09–1.33) | 1.15x (1.05–1.29) | 1.01x (0.94–12.89) | comparable |
| count all rows | 0.341 ms | 3.62x (3.26–3.86) | 3.37x (3.21–3.76) | 0.97x (0.92–1.03) | comparable |
| count equality filter | 0.354 ms | 4.07x (3.78–4.23) | 3.93x (3.81–4.15) | 1.08x (0.98–1.17) | comparable |
| count range filter | 0.420 ms | 3.41x (2.96–3.67) | 3.48x (2.94–3.92) | 1.06x (0.90–1.21) | comparable |
| aggregate filtered rows | 0.770 ms | 2.30x (2.19–2.41) | 2.29x (2.18–2.36) | 1.02x (0.94–1.10) | comparable |
| scalar projection read | 1.306 ms | 2.12x (1.90–2.20) | 2.07x (1.85–2.14) | 0.99x (0.89–1.11) | comparable |
| batched primary-key lookup | 92.881 ms | 2.12x (1.99–2.73) | 2.24x (2.01–2.84) | 0.99x (0.93–1.26) | comparable |
| paginated find_many | 2.258 ms | 1.58x (1.53–1.63) | 1.83x (1.78–1.88) | 1.03x (1.00–1.24) | comparable |
| ordered find_many | 3.112 ms | 1.44x (1.28–1.56) | 1.61x (1.41–1.68) | 0.97x (0.87–1.02) | comparable |
| hydrate flat rows | 2.437 ms | 1.47x (1.44–1.60) | 1.72x (1.67–1.87) | 0.96x (0.91–1.05) | comparable |
| serialize simple payloads | 0.513 ms | 0.98x (0.97–1.02) | 2.11x (2.10–2.16) | 1.09x (1.07–1.12) | diagnostic |
| serialize nested payloads | 0.282 ms | 0.93x (0.92–1.27) | 1.11x (1.09–1.35) | 1.00x (0.92–1.23) | diagnostic |
| hydrate relationship results | 5.896 ms | 1.04x (0.97–5.62) | 1.07x (1.06–1.12) | 1.03x (1.00–1.08) | comparable |
| one-to-many relationship loading | 2.288 ms | 1.55x (1.50–1.73) | 1.72x (1.66–2.07) | 1.01x (0.99–1.03) | comparable |
| many-to-one relationship loading | 2.334 ms | 1.43x (1.37–1.44) | 1.52x (1.47–1.52) | 1.02x (0.99–1.05) | comparable |
| nested relationship loading | 4.906 ms | 1.50x (1.46–8.11) | 1.60x (1.56–1.64) | 1.02x (1.00–1.09) | comparable |
