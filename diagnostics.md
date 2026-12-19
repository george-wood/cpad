# CPAD pipeline diagnostics

_Assignment window: 2014-01-01 to 2026-11-21._

Among the rows in timeframe, those with a `uid` and a time in the assignment window, _no assignment records_ is the share whose officer has no eligible shift in the assignment table and _no shift near event_ the share whose officer has eligible shifts but none whose linkage window contains the event.

| source | rows | in timeframe | strict match | loose match | no assignment records | no shift near event |
|---|---:|---:|---:|---:|---:|---:|
| arrest | 4,821,794 | 81.1% | 89.9% | 1.1% | 0.7% | 8.2% |
| complaint_accused | 148,063 | 10.8% | 76.2% | 2.5% | 1.6% | 19.4% |
| contact | 4,235,178 | 50.9% | 87.9% | 0.7% | 1.3% | 10.0% |
| force | 84,584 | 34.8% | 89.2% | 1.0% | 1.2% | 8.4% |
| stop | 1,725,729 | 100.0% | 89.6% | 1.2% | 0.1% | 9.0% |
| ticket | 28,286,791 | 12.9% | 93.8% | 0.7% | 0.2% | 5.3% |

_Tied candidates (`db/tie.parquet`): 27,498 rows for 13,717 officer-time pairs whose events are `ambiguous_assignment`. In 63.9% of the pairs, every candidate shift has the same start and end._

_A force row is a report and its officer's `uid`, not an action (`db/force_action.parquet`). Reports in both p583646 and p456008, which holds them as copies under an ID 2,000,000 higher: 1,337. Reports of p456008 with an ID of 2,000,000 or more that are no copy: 4, of which 0 have a p583646 report at the ID 2,000,000 lower._

## Accused officers of complaints

The rows of `db/complaint_accused.parquet` by system. _Unnamed_ counts the rows without a first and last name, placeholder names included. _By star + date_ counts the rows the fallback resolves (`badge_date`). Of the rows _without an event time_, _midnight rule_ counts those whose released time, exactly 00:00 in CLEAR, is taken as unknown. _Incident date in window_ counts the rows whose `incident_start` is in the assignment window.

| system | rows | unnamed | placeholder name | with uid | by star + date | without event time | midnight rule | incident date in window |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| clear | 142,232 | 34,582 | 0 | 104,185 | 15,881 | 15,958 | 14,304 | 15,334 |
| cms | 5,831 | 987 | 985 | 4,062 | 111 | 822 | 0 | 5,339 |

## Parking tickets

The rows of `db/ticket.parquet` by year of issue and by agency. A ticket names its officer by star alone, so _with uid_ is the share that the star + date rule resolves (`badge_date`) and _ambiguous_ the share whose star two or more officers held on the day. _In timeframe_ counts the tickets with a `uid` and a time in the assignment window. Among them, _with aid_ is the share linked to a shift, which _strict match_ and _loose match_ split as in the first table, and _no assignment records_ and _no shift near ticket_ are the shares without a link, by cause.

| year | rows | with uid | ambiguous | in timeframe | with aid | strict match | loose match | no assignment records | no shift near ticket |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1996 | 26 | 50.0% | 0.0% | 0 | — | — | — | — | — |
| 1997 | 326 | 23.9% | 0.3% | 0 | — | — | — | — | — |
| 1998 | 473,476 | 86.1% | 0.1% | 0 | — | — | — | — | — |
| 1999 | 1,516,489 | 88.5% | 0.1% | 0 | — | — | — | — | — |
| 2000 | 1,607,706 | 89.3% | 0.1% | 0 | — | — | — | — | — |
| 2001 | 2,374,978 | 89.2% | 0.1% | 0 | — | — | — | — | — |
| 2002 | 2,196,954 | 88.9% | 0.1% | 0 | — | — | — | — | — |
| 2003 | 2,186,227 | 89.3% | 0.2% | 0 | — | — | — | — | — |
| 2004 | 2,089,389 | 89.5% | 0.2% | 0 | — | — | — | — | — |
| 2005 | 1,825,016 | 89.2% | 0.1% | 0 | — | — | — | — | — |
| 2006 | 1,746,799 | 90.6% | 0.1% | 0 | — | — | — | — | — |
| 2007 | 1,718,078 | 89.9% | 0.1% | 0 | — | — | — | — | — |
| 2008 | 1,514,710 | 88.8% | 0.1% | 0 | — | — | — | — | — |
| 2009 | 1,328,911 | 84.0% | 0.1% | 0 | — | — | — | — | — |
| 2010 | 1,070,469 | 81.7% | 0.1% | 0 | — | — | — | — | — |
| 2011 | 998,406 | 85.5% | 0.1% | 0 | — | — | — | — | — |
| 2012 | 859,674 | 95.8% | 0.1% | 0 | — | — | — | — | — |
| 2013 | 1,029,871 | 95.9% | 0.1% | 0 | — | — | — | — | — |
| 2014 | 1,013,452 | 96.5% | 0.2% | 977,544 | 93.6% | 92.9% | 0.8% | 0.2% | 6.0% |
| 2015 | 958,221 | 97.1% | 0.1% | 930,711 | 94.9% | 94.2% | 0.7% | 0.2% | 4.9% |
| 2016 | 805,259 | 98.6% | 0.1% | 793,946 | 94.4% | 93.7% | 0.7% | 0.2% | 5.4% |
| 2017 | 732,301 | 98.5% | 0.1% | 721,037 | 94.7% | 94.1% | 0.6% | 0.1% | 5.0% |
| 2018 | 240,053 | 98.7% | 0.2% | 236,853 | 95.2% | 94.8% | 0.4% | 0.1% | 4.1% |

| agency | rows | with uid | ambiguous | in timeframe | with aid | strict match | loose match | no assignment records | no shift near ticket |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| CPD | 27,669,739 | 90.0% | 0.1% | 3,359,575 | 94.7% | 94.1% | 0.6% | 0.1% | 5.0% |
| CPD-Airport | 259,054 | 93.9% | 0.0% | 78,278 | 93.7% | 93.1% | 0.5% | 0.0% | 6.1% |
| CPD-Other | 357,998 | 94.3% | 0.5% | 222,238 | 90.3% | 88.8% | 1.5% | 0.6% | 8.7% |

## Penalties of accused officers

The rows of `db/complaint_penalty.parquet` by system and stage, and by system and `penalty`. A null `stage` is a CLEAR record of log 1000001 or later, whose remark is left out, or of an earlier log without a `PENALTY_DESC`. A null `penalty` is a released outcome without a penalty code, such as `FINAL- No Penalty` in CLEAR or code 600 in CMS. _With a record_ and _with a penalty_ count the accused officers with at least one row and with at least one non-null `penalty`.

| system | stage | rows |
|---|---|---:|
| clear | final | 83,074 |
| clear | initial | 6,069 |
| clear | (null) | 7,773 |
| cms | final | 45 |
| cms | recommended | 332 |

| system | penalty | rows |
|---|---|---:|
| clear | REPRIMAND | 4,364 |
| clear | SEPARATION | 1,399 |
| clear | SUSPENSION | 11,513 |
| clear | VIOLATION NOTED | 1,699 |
| clear | WORK REGULAR DAY OFF | 1 |
| clear | (null) | 77,940 |
| cms | REPRIMAND | 14 |
| cms | SEPARATION | 9 |
| cms | SUSPENSION | 90 |
| cms | VIOLATION NOTED | 20 |
| cms | (null) | 244 |

| system | accused officers | with a record | with a penalty |
|---|---:|---:|---:|
| clear | 142,232 | 88,216 | 11,004 |
| cms | 5,831 | 332 | 88 |

## Complaints and force reports

The rows of `db/complaint_force.parquet` by `source` and system. _In force_ counts the rows whose `force_id` is a report in the force table, _`cb` an arrest_ those whose `cb` is an `arrest_id`, and _`rd` in arrest_ and _`rd` in stop_ those whose `rd` is an `rd` of the arrest and stop tables.

| source | system | rows | in force | `cb` an arrest | `rd` in arrest | `rd` in stop |
|---|---|---:|---:|---:|---:|---:|
| both | clear | 66 | 66 | 32 | 23 | 1 |
| complaint | clear | 640 | 490 | 196 | 210 | 14 |
| force | clear | 5,322 | 5,322 | 2,450 | 2,445 | 180 |
| force | cms | 85 | 85 | 61 | 69 | 17 |

_Force reports with a `cr` that is no `complaint_id`: 461 of the 5,934 reports with a `cr`._

## Probable split identities

A candidate is a pair of UIDs that are the officer of one use-of-force report (force), that hold one star on overlapping days and agree on at least three of first name, last name, appointment date and birth year (star), that share a first name, last name and birth year on one alias each while the first shift or event of one falls before its earliest appointment date and on or after that of the other (activity), that otherwise share a first name and last name with a birth year or an appointment date on one alias each (name), or one of which carries a star on rows of a badge consumer, resolved by name, on days when the badge history gives that star to the other alone, while they agree on at least two of the four fields (consumer). A pair found by more than one signal counts as combined. See [Split identities](README.md#split-identities): nothing is merged without a reviewed decision.

| differing field | star | force | activity | name | consumer | combined | total |
|---|---:|---:|---:|---:|---:|---:|---:|
| `first_name` | 7 | 0 | 0 | 0 | 4 | 13 | 24 |
| `last_name` | 61 | 1 | 0 | 0 | 81 | 137 | 280 |
| `appointed` | 0 | 0 | 8 | 76 | 0 | 121 | 205 |
| `yob` | 0 | 0 | 0 | 22 | 0 | 2 | 24 |
| none | 0 | 0 | 0 | 1 | 0 | 0 | 1 |
| several | 0 | 2 | 0 | 0 | 9 | 0 | 11 |
| total | 68 | 3 | 8 | 99 | 94 | 273 | 545 |

_UIDs in a candidate pair: 1,073._
