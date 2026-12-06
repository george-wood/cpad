# CPAD pipeline diagnostics

_Assignment window: 2014-01-01 to 2020-12-13._

| source | rows | in timeframe | strict match | loose match |
|---|---:|---:|---:|---:|
| arrest | 3,629,104 | 70.6% | 87.7% | 1.0% |
| contact | 4,235,178 | 50.9% | 87.2% | 0.7% |
| force | 650,378 | 33.5% | 88.9% | 0.9% |
| stop | 1,725,729 | 96.6% | 89.7% | 1.1% |

## Badge fallback self-check

The star + date rule of `proc/badge.R` runs on each badge consumer's rows that the name key resolves and that have a star and a date, as if the name were not known. _One officer_ counts the rows where it returns exactly one officer and _agrees_ those where that officer is the name-key `uid`. Validation fails when precision is below the floor.

| consumer | rows | one officer | coverage | agrees | precision | floor |
|---|---:|---:|---:|---:|---:|---:|
| warrant | 290,970 | 247,912 | 85.20% | 247,524 | 99.84% | 99.50% |
