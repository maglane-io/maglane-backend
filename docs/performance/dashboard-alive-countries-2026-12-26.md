# Alive proxies per country in the dashboard scan

The dashboard summary counts the alive proxies of each country in the inventory
scan it already does: the country group gained one sum. No scan, join, index or
query was added.

| Added operation | Per proxy check | Per snapshot build |
| --- | --- | --- |
| Cryptographic operations | 0 | 0 |
| Redis commands | 0 | 0 |
| Database queries | 0 | 0 |

Measured on 26 December 2026 with PostgreSQL 17 in a local container: one
workspace with 1,000,000 active routes in 195 countries, 20 % of them alive,
nine runs of each query in alternating order after one warm-up run.

| Summary query | Median execution time |
| --- | --- |
| Without the alive sum | 2,014 ms |
| With the alive sum | 2,022 ms (+0.4 %) |

Single runs of either query took between 1.7 s and 2.1 s, so the difference is
within the noise of this host. Other work ran on it at the same time.
