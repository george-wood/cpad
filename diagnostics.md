# CPAD pipeline diagnostics

_Assignment window: 2014-01-01 to 2020-12-13._

Among the rows in timeframe, those with a `uid` and a time in the assignment window, _no assignment records_ is the share whose officer has no eligible shift in the assignment table and _no shift near event_ the share whose officer has eligible shifts but none whose linkage window contains the event.

| source | rows | in timeframe | strict match | loose match | no assignment records | no shift near event |
|---|---:|---:|---:|---:|---:|---:|
| arrest | 3,629,088 | 70.6% | 88.1% | 1.0% | 7.5% | 3.2% |
| contact | 4,235,178 | 50.9% | 87.9% | 0.7% | 8.0% | 3.3% |
| force | 647,454 | 33.6% | 89.3% | 1.0% | 6.0% | 3.5% |
| stop | 1,725,729 | 96.6% | 89.7% | 1.1% | 3.8% | 5.2% |

_Tied candidates (`db/tie.parquet`): 13,855 rows for 6,901 officer-time pairs whose events are `ambiguous_assignment`. In 64.2% of the pairs, every candidate shift has the same start and end._

## Probable split identities

A candidate is a pair of UIDs that are the officer of one use-of-force report (force), that hold one star on overlapping days and agree on at least three of first name, last name, appointment date and birth year (star), or that share a first name, last name and birth year on one alias each, while the first shift or event of one falls before its earliest appointment date and on or after that of the other (activity) or otherwise (name). A pair found by more than one signal counts as combined. See [Split identities](README.md#split-identities): nothing is merged without a reviewed decision.

| differing field | star | force | activity | name | combined | total |
|---|---:|---:|---:|---:|---:|---:|
| `first_name` | 0 | 0 | 0 | 0 | 0 | 0 |
| `last_name` | 0 | 0 | 0 | 0 | 0 | 0 |
| `appointed` | 0 | 0 | 0 | 73 | 0 | 73 |
| `yob` | 0 | 0 | 0 | 0 | 0 | 0 |
| none | 0 | 0 | 0 | 1 | 0 | 1 |
| several | 0 | 3 | 0 | 0 | 0 | 3 |
| total | 0 | 3 | 0 | 74 | 0 | 77 |

_UIDs in a candidate pair: 154._
