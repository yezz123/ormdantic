<!-- ormdantic-benchmark-report -->
## Ormdantic benchmark report

**sqlite / ci:** Ormdantic is 2.16x vs SQLAlchemy and 2.29x vs SQLModel (geometric mean of comparable cases).

| Case | Ormdantic | vs SQLAlchemy | vs SQLModel | Base/head | Scope |
| --- | ---: | ---: | ---: | ---: | --- |
| schema create/drop | 8.890 ms | 2.31x (2.00–2.67) | 2.67x (2.28–2.83) | 1.09x (0.92–1.17) | comparable |
| raw batch insert | 77.168 ms | 1.69x (1.63–1.86) | 1.67x (1.64–1.75) | 1.01x (0.98–1.03) | comparable |
| orm insert models | 242.527 ms | 1.55x (1.50–1.64) | 2.21x (2.15–2.29) | 1.01x (0.98–1.03) | comparable |
| orm update filtered | 8.178 ms | 1.12x (1.01–1.15) | 1.14x (1.04–1.28) | 1.01x (0.92–1.13) | comparable |
| orm upsert mixed | 30.145 ms | 31.62x (30.54–32.39) | 34.10x (32.40–35.03) | 1.02x (1.00–1.10) | comparable |
| orm delete filtered | 9.989 ms | 1.24x (1.21–1.37) | 1.13x (1.12–1.27) | 1.00x (0.99–1.11) | comparable |
| count all rows | 0.453 ms | 3.15x (3.10–3.85) | 3.31x (3.14–3.75) | 1.08x (1.00–1.26) | comparable |
| count equality filter | 0.480 ms | 3.74x (3.58–3.88) | 3.57x (3.47–3.84) | 1.00x (0.96–1.06) | comparable |
| count range filter | 0.529 ms | 3.22x (3.17–3.69) | 3.22x (3.12–3.47) | 1.01x (0.97–1.10) | comparable |
| aggregate filtered rows | 0.920 ms | 2.31x (2.21–2.45) | 2.32x (2.23–2.55) | 1.02x (0.98–1.07) | comparable |
| scalar projection read | 1.592 ms | 2.16x (2.07–2.19) | 2.17x (2.08–2.21) | 1.03x (0.99–1.06) | comparable |
| batched primary-key lookup | 113.669 ms | 2.26x (2.16–2.40) | 2.31x (2.16–2.45) | 0.99x (0.96–1.07) | comparable |
| paginated find_many | 2.599 ms | 1.72x (1.58–1.77) | 1.90x (1.78–1.97) | 1.00x (0.94–1.04) | comparable |
| ordered find_many | 3.562 ms | 1.51x (1.46–8.04) | 1.73x (1.64–1.76) | 1.02x (0.99–1.03) | comparable |
| hydrate flat rows | 2.624 ms | 1.65x (1.61–1.74) | 1.89x (1.85–1.96) | 1.00x (0.98–1.06) | comparable |
| serialize simple payloads | 0.608 ms | 0.85x (0.79–0.91) | 2.04x (1.88–2.08) | 1.00x (0.93–1.06) | diagnostic |
| serialize nested payloads | 0.312 ms | 0.95x (0.91–1.09) | 1.17x (1.14–1.29) | 1.02x (0.97–1.19) | diagnostic |
| hydrate relationship results | 6.867 ms | 1.04x (0.97–1.09) | 1.12x (1.07–1.16) | 0.99x (0.94–1.07) | comparable |
| one-to-many relationship loading | 2.746 ms | 1.79x (1.68–1.91) | 1.75x (1.71–2.01) | 0.94x (0.93–1.00) | comparable |
| many-to-one relationship loading | 2.733 ms | 1.56x (1.49–1.66) | 1.74x (1.64–1.88) | 1.00x (0.95–1.03) | comparable |
| nested relationship loading | 5.775 ms | 1.60x (1.40–1.67) | 1.70x (1.50–1.74) | 1.00x (0.93–1.03) | comparable |
