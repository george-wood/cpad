# CPAD pipeline diagnostics

_Assignment window: 2014-01-01 to 2020-12-13._

Among the rows in timeframe, those with a `uid` and a time in the assignment window, _no assignment records_ is the share whose officer has no eligible shift in the assignment table and _no shift near event_ the share whose officer has eligible shifts but none whose linkage window contains the event.

| source | rows | in timeframe | strict match | loose match | no assignment records | no shift near event |
|---|---:|---:|---:|---:|---:|---:|
| arrest | 3,629,104 | 70.6% | 87.7% | 1.0% | 7.9% | 3.2% |
| contact | 4,235,178 | 50.9% | 87.2% | 0.7% | 8.7% | 3.3% |
| force | 650,378 | 33.5% | 88.9% | 0.9% | 6.4% | 3.5% |
| stop | 1,725,729 | 96.6% | 89.7% | 1.1% | 3.8% | 5.2% |

## Badge fallback self-check

The star + date rule of `proc/badge.R` runs on each badge consumer's rows that the name key resolves and that have a star and a date, as if the name were not known. _One officer_ counts the rows where it returns exactly one officer and _agrees_ those where that officer is the name-key `uid`. Validation fails when precision is below the floor.

| consumer | rows | one officer | coverage | agrees | precision | floor |
|---|---:|---:|---:|---:|---:|---:|
| warrant | 290,970 | 247,912 | 85.20% | 247,524 | 99.84% | 99.50% |
