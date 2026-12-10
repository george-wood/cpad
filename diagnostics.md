# CPAD pipeline diagnostics

_Assignment window: 2014-01-01 to 2020-12-13._

Among the rows in timeframe, those with a `uid` and a time in the assignment window, _no assignment records_ is the share whose officer has no eligible shift in the assignment table and _no shift near event_ the share whose officer has eligible shifts but none whose linkage window contains the event.

| source | rows | in timeframe | strict match | loose match | no assignment records | no shift near event |
|---|---:|---:|---:|---:|---:|---:|
| arrest | 3,629,088 | 70.6% | 88.1% | 1.0% | 7.5% | 3.2% |
| complaint_accused | 148,063 | 10.7% | 76.2% | 2.5% | 7.8% | 13.3% |
| contact | 4,235,178 | 50.9% | 87.9% | 0.7% | 8.0% | 3.3% |
| force | 647,454 | 33.6% | 89.3% | 1.0% | 6.0% | 3.5% |
| stop | 1,725,729 | 96.6% | 89.7% | 1.1% | 3.8% | 5.2% |

_Tied candidates (`db/tie.parquet`): 13,915 rows for 6,931 officer-time pairs whose events are `ambiguous_assignment`. In 64.2% of the pairs, every candidate shift has the same start and end._

## Accused officers of complaints

The rows of `db/complaint_accused.parquet` by system. _Unnamed_ counts the rows without a first and last name, placeholder names included. _By star + date_ counts the rows the fallback resolves (`badge_date`). Of the rows _without an event time_, _midnight rule_ counts those whose released time, exactly 00:00 in CLEAR, is taken as unknown. _Incident date in window_ counts the rows whose `incident_start` is in the assignment window.

| system | rows | unnamed | placeholder name | with uid | by star + date | without event time | midnight rule | incident date in window |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| clear | 142,232 | 34,582 | 0 | 104,185 | 15,881 | 15,958 | 14,304 | 15,334 |
| cms | 5,831 | 987 | 985 | 4,061 | 87 | 822 | 0 | 5,217 |

## Probable split identities

A candidate is a pair of UIDs that are the officer of one use-of-force report (force), that hold one star on overlapping days and agree on at least three of first name, last name, appointment date and birth year (star), that share a first name, last name and birth year on one alias each while the first shift or event of one falls before its earliest appointment date and on or after that of the other (activity), or that otherwise share a first name and last name with a birth year or an appointment date on one alias each (name). A pair found by more than one signal counts as combined. See [Split identities](README.md#split-identities): nothing is merged without a reviewed decision.

| differing field | star | force | activity | name | combined | total |
|---|---:|---:|---:|---:|---:|---:|
| `first_name` | 0 | 0 | 0 | 0 | 0 | 0 |
| `last_name` | 0 | 0 | 0 | 0 | 0 | 0 |
| `appointed` | 0 | 0 | 0 | 67 | 0 | 67 |
| `yob` | 0 | 0 | 0 | 22 | 0 | 22 |
| none | 0 | 0 | 0 | 1 | 0 | 1 |
| several | 0 | 3 | 0 | 0 | 0 | 3 |
| total | 0 | 3 | 0 | 90 | 0 | 93 |

_UIDs in a candidate pair: 183._
