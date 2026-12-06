# CPAD build validation

All 135 checks pass.

`./make.sh` writes this report from the built files with `proc/integrity.R`, which takes
identifiers and unique keys from `proc/spec.R` and the event linkage window from `proc/aid.R`.
_checked_ counts the rows a check examines and _violations_ the rows that break it. For a
unique key, violations are the rows beyond one per distinct key value. For a row count,
they are the difference from the expected count.

## Checks

| table | check | checked | violations |
|---|---|---:|---:|
| db/stages/raw/arrest.parquet | identifier `uid_arrest` is never null | 3,629,106 | 0 |
| db/stages/keyed/arrest.parquet | `uid` is null or 16 lowercase hex characters | 3,629,106 | 0 |
| db/stages/keyed/arrest.parquet | `uid_status` is never null | 3,629,106 | 0 |
| db/stages/keyed/arrest.parquet | `uid_reason` is never null | 3,629,106 | 0 |
| db/stages/keyed/arrest.parquet | `uid` is non-null exactly when `uid_status` is resolved | 3,629,106 | 0 |
| db/stages/keyed/arrest.parquet | every `uid` is in the officer lookup | 3,628,342 | 0 |
| db/stages/keyed/arrest.parquet | identifier `uid_arrest` is never null | 3,629,106 | 0 |
| db/arrest.parquet | `uid` is null or 16 lowercase hex characters | 3,629,106 | 0 |
| db/arrest.parquet | `aid` is null or 24 lowercase hex characters | 3,629,106 | 0 |
| db/arrest.parquet | `uid_status` is never null | 3,629,106 | 0 |
| db/arrest.parquet | `uid_reason` is never null | 3,629,106 | 0 |
| db/arrest.parquet | `uid` is non-null exactly when `uid_status` is resolved | 3,629,106 | 0 |
| db/arrest.parquet | every `uid` is in the officer lookup | 3,628,342 | 0 |
| db/arrest.parquet | every non-null `aid` is a shift in db/assignment.parquet | 2,275,416 | 0 |
| db/arrest.parquet | the linked shift has the event's `uid` | 2,275,416 | 0 |
| db/arrest.parquet | the event time is inside the linkage window (1 h before the shift start to 3 h after its end) | 2,275,416 | 0 |
| db/arrest.parquet | `aid` is non-null exactly when `aid_match_status` is matched_loose or matched_strict | 3,629,106 | 0 |
| db/arrest.parquet | `aid_match_status` is one of ambiguous_assignment, matched_loose, matched_strict, missing_event_time, no_eligible_assignment or unresolved_uid | 3,629,106 | 0 |
| db/arrest.parquet | identifier `uid_arrest` is never null | 3,629,106 | 0 |
| arrest stages | row count is equal at the raw, keyed and event stages | 3,629,106 | 0 |
| db/stages/raw/assignment.parquet | `assignment_row_id` is 24 lowercase hex characters, never null | 30,142,817 | 0 |
| db/stages/raw/assignment.parquet | identifier `assignment_row_id` is never null | 30,142,817 | 0 |
| db/stages/raw/assignment.parquet | unique key assignment_row_id holds | 30,142,817 | 0 |
| db/stages/keyed/assignment.parquet | `uid` is null or 16 lowercase hex characters | 30,142,817 | 0 |
| db/stages/keyed/assignment.parquet | `aid` is null or 24 lowercase hex characters | 30,142,817 | 0 |
| db/stages/keyed/assignment.parquet | `assignment_row_id` is 24 lowercase hex characters, never null | 30,142,817 | 0 |
| db/stages/keyed/assignment.parquet | `uid_status` is never null | 30,142,817 | 0 |
| db/stages/keyed/assignment.parquet | `uid_reason` is never null | 30,142,817 | 0 |
| db/stages/keyed/assignment.parquet | `uid` is non-null exactly when `uid_status` is resolved | 30,142,817 | 0 |
| db/stages/keyed/assignment.parquet | every `uid` is in the officer lookup | 30,142,773 | 0 |
| db/stages/keyed/assignment.parquet | `aid` is null exactly when `uid` is null | 30,142,817 | 0 |
| db/stages/keyed/assignment.parquet | identifier `assignment_row_id` is never null | 30,142,817 | 0 |
| db/stages/keyed/assignment.parquet | unique key assignment_row_id holds | 30,142,817 | 0 |
| db/assignment.parquet | `uid` is null or 16 lowercase hex characters | 30,119,853 | 0 |
| db/assignment.parquet | `aid` is null or 24 lowercase hex characters | 30,119,853 | 0 |
| db/assignment.parquet | `uid_status` is never null | 30,119,853 | 0 |
| db/assignment.parquet | `uid_reason` is never null | 30,119,853 | 0 |
| db/assignment.parquet | `uid` is non-null exactly when `uid_status` is resolved | 30,119,853 | 0 |
| db/assignment.parquet | every `uid` is in the officer lookup | 30,119,809 | 0 |
| db/assignment.parquet | `aid` is null exactly when `uid` is null | 30,119,853 | 0 |
| db/assignment.parquet | `aid` is unique among non-null rows | 30,119,809 | 0 |
| assignment stages | row count is equal at the raw and keyed stages | 30,142,817 | 0 |
| assignment stages | the shift stage has one row per distinct keyed `aid` plus the keyed rows without one | 30,119,853 | 0 |
| db/stages/raw/award.parquet | identifier `uid_award` is never null | 114,027 | 0 |
| db/stages/raw/award.parquet | unique key uid_award holds | 114,027 | 0 |
| db/award.parquet | `uid` is null or 16 lowercase hex characters | 114,027 | 0 |
| db/award.parquet | `uid_status` is never null | 114,027 | 0 |
| db/award.parquet | `uid_reason` is never null | 114,027 | 0 |
| db/award.parquet | `uid` is non-null exactly when `uid_status` is resolved | 114,027 | 0 |
| db/award.parquet | every `uid` is in the officer lookup | 114,023 | 0 |
| db/award.parquet | identifier `uid_award` is never null | 114,027 | 0 |
| db/award.parquet | unique key uid_award holds | 114,027 | 0 |
| award stages | row count is equal at the raw and keyed stages | 114,027 | 0 |
| db/stages/raw/contact.parquet | identifier `uid_contact` is never null | 4,235,178 | 0 |
| db/stages/raw/contact.parquet | unique key (uid_contact, role) holds | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | `uid` is null or 16 lowercase hex characters | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | `uid_status` is never null | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | `uid_reason` is never null | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | `uid` is non-null exactly when `uid_status` is resolved | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | every `uid` is in the officer lookup | 4,226,961 | 0 |
| db/stages/keyed/contact.parquet | identifier `uid_contact` is never null | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | unique key (uid_contact, role) holds | 4,235,178 | 0 |
| db/contact.parquet | `uid` is null or 16 lowercase hex characters | 4,235,178 | 0 |
| db/contact.parquet | `aid` is null or 24 lowercase hex characters | 4,235,178 | 0 |
| db/contact.parquet | `uid_status` is never null | 4,235,178 | 0 |
| db/contact.parquet | `uid_reason` is never null | 4,235,178 | 0 |
| db/contact.parquet | `uid` is non-null exactly when `uid_status` is resolved | 4,235,178 | 0 |
| db/contact.parquet | every `uid` is in the officer lookup | 4,226,961 | 0 |
| db/contact.parquet | every non-null `aid` is a shift in db/assignment.parquet | 1,894,721 | 0 |
| db/contact.parquet | the linked shift has the event's `uid` | 1,894,721 | 0 |
| db/contact.parquet | the event time is inside the linkage window (1 h before the shift start to 3 h after its end) | 1,894,721 | 0 |
| db/contact.parquet | `aid` is non-null exactly when `aid_match_status` is matched_loose or matched_strict | 4,235,178 | 0 |
| db/contact.parquet | `aid_match_status` is one of ambiguous_assignment, matched_loose, matched_strict, missing_event_time, no_eligible_assignment or unresolved_uid | 4,235,178 | 0 |
| db/contact.parquet | identifier `uid_contact` is never null | 4,235,178 | 0 |
| db/contact.parquet | unique key (uid_contact, role) holds | 4,235,178 | 0 |
| contact stages | row count is equal at the raw, keyed and event stages | 4,235,178 | 0 |
| db/stages/raw/force.parquet | identifier `uid_force` is never null | 650,699 | 0 |
| db/stages/keyed/force.parquet | `uid` is null or 16 lowercase hex characters | 650,699 | 0 |
| db/stages/keyed/force.parquet | `uid_status` is never null | 650,699 | 0 |
| db/stages/keyed/force.parquet | `uid_reason` is never null | 650,699 | 0 |
| db/stages/keyed/force.parquet | `uid` is non-null exactly when `uid_status` is resolved | 650,699 | 0 |
| db/stages/keyed/force.parquet | every `uid` is in the officer lookup | 648,416 | 0 |
| db/stages/keyed/force.parquet | identifier `uid_force` is never null | 650,699 | 0 |
| db/force.parquet | `uid` is null or 16 lowercase hex characters | 650,699 | 0 |
| db/force.parquet | `aid` is null or 24 lowercase hex characters | 650,699 | 0 |
| db/force.parquet | `uid_status` is never null | 650,699 | 0 |
| db/force.parquet | `uid_reason` is never null | 650,699 | 0 |
| db/force.parquet | `uid` is non-null exactly when `uid_status` is resolved | 650,699 | 0 |
| db/force.parquet | every `uid` is in the officer lookup | 648,416 | 0 |
| db/force.parquet | every non-null `aid` is a shift in db/assignment.parquet | 196,176 | 0 |
| db/force.parquet | the linked shift has the event's `uid` | 196,176 | 0 |
| db/force.parquet | the event time is inside the linkage window (1 h before the shift start to 3 h after its end) | 196,176 | 0 |
| db/force.parquet | `aid` is non-null exactly when `aid_match_status` is matched_loose or matched_strict | 650,699 | 0 |
| db/force.parquet | `aid_match_status` is one of ambiguous_assignment, matched_loose, matched_strict, missing_event_time, no_eligible_assignment or unresolved_uid | 650,699 | 0 |
| db/force.parquet | identifier `uid_force` is never null | 650,699 | 0 |
| force stages | row count is equal at the raw, keyed and event stages | 650,699 | 0 |
| db/military.parquet | `uid` is null or 16 lowercase hex characters | 406 | 0 |
| db/military.parquet | `uid_status` is never null | 406 | 0 |
| db/military.parquet | `uid_reason` is never null | 406 | 0 |
| db/military.parquet | `uid` is non-null exactly when `uid_status` is resolved | 406 | 0 |
| db/military.parquet | every `uid` is in the officer lookup | 406 | 0 |
| military stages | row count is equal at the raw and keyed stages | 406 | 0 |
| db/stages/raw/stop.parquet | identifier `uid_contact` is never null | 1,729,582 | 0 |
| db/stages/keyed/stop.parquet | `uid` is null or 16 lowercase hex characters | 1,729,582 | 0 |
| db/stages/keyed/stop.parquet | `uid_status` is never null | 1,729,582 | 0 |
| db/stages/keyed/stop.parquet | `uid_reason` is never null | 1,729,582 | 0 |
| db/stages/keyed/stop.parquet | `uid` is non-null exactly when `uid_status` is resolved | 1,729,582 | 0 |
| db/stages/keyed/stop.parquet | every `uid` is in the officer lookup | 1,729,555 | 0 |
| db/stages/keyed/stop.parquet | identifier `uid_contact` is never null | 1,729,582 | 0 |
| db/stop.parquet | `uid` is null or 16 lowercase hex characters | 1,729,582 | 0 |
| db/stop.parquet | `aid` is null or 24 lowercase hex characters | 1,729,582 | 0 |
| db/stop.parquet | `uid_status` is never null | 1,729,582 | 0 |
| db/stop.parquet | `uid_reason` is never null | 1,729,582 | 0 |
| db/stop.parquet | `uid` is non-null exactly when `uid_status` is resolved | 1,729,582 | 0 |
| db/stop.parquet | every `uid` is in the officer lookup | 1,729,555 | 0 |
| db/stop.parquet | every non-null `aid` is a shift in db/assignment.parquet | 1,516,980 | 0 |
| db/stop.parquet | the linked shift has the event's `uid` | 1,516,980 | 0 |
| db/stop.parquet | the event time is inside the linkage window (1 h before the shift start to 3 h after its end) | 1,516,980 | 0 |
| db/stop.parquet | `aid` is non-null exactly when `aid_match_status` is matched_loose or matched_strict | 1,729,582 | 0 |
| db/stop.parquet | `aid_match_status` is one of ambiguous_assignment, matched_loose, matched_strict, missing_event_time, no_eligible_assignment or unresolved_uid | 1,729,582 | 0 |
| db/stop.parquet | identifier `uid_contact` is never null | 1,729,582 | 0 |
| stop stages | row count is equal at the raw, keyed and event stages | 1,729,582 | 0 |
| db/stages/raw/warrant.parquet | identifier `uid_warrant` is never null | 312,178 | 0 |
| db/warrant.parquet | `uid` is null or 16 lowercase hex characters | 312,178 | 0 |
| db/warrant.parquet | `uid_status` is never null | 312,178 | 0 |
| db/warrant.parquet | `uid_reason` is never null | 312,178 | 0 |
| db/warrant.parquet | `uid` is non-null exactly when `uid_status` is resolved | 312,178 | 0 |
| db/warrant.parquet | every `uid` is in the officer lookup | 291,115 | 0 |
| db/warrant.parquet | identifier `uid_warrant` is never null | 312,178 | 0 |
| warrant stages | row count is equal at the raw and keyed stages | 312,178 | 0 |
| private/officer.parquet | `uid` is null or 16 lowercase hex characters | 77,953 | 0 |
| private/officer.parquet | `uid_status` is never null | 77,953 | 0 |
| private/officer.parquet | `uid_reason` is never null | 77,953 | 0 |
| private/officer.parquet | `uid` is non-null exactly when `uid_status` is resolved | 77,953 | 0 |
| private/officer.parquet | unique key (first_name, middle_initial, last_name, appointed, yob) holds | 77,953 | 0 |

## Tables

Distinct identifiers count the declared identifier or, in the shift stage, `aid`.
Fully duplicate rows count the rows beyond the first of each set of identical rows.

| table | rows | distinct identifiers | null uid | null aid | fully duplicate rows |
|---|---:|---:|---:|---:|---:|
| db/stages/raw/arrest.parquet | 3,629,106 | 844,685 | — | — | 0 |
| db/stages/keyed/arrest.parquet | 3,629,106 | 844,685 | 764 | — | 2 |
| db/arrest.parquet | 3,629,106 | 844,685 | 764 | 1,353,690 | 2 |
| db/stages/raw/assignment.parquet | 30,142,817 | 30,142,817 | — | — | 0 |
| db/stages/keyed/assignment.parquet | 30,142,817 | 30,142,817 | 44 | 44 | 0 |
| db/assignment.parquet | 30,119,853 | 30,119,809 | 44 | 44 | 0 |
| db/stages/raw/award.parquet | 114,027 | 114,027 | — | — | 0 |
| db/award.parquet | 114,027 | 114,027 | 4 | — | 0 |
| db/beat.parquet | 47,063 | — | — | — | 0 |
| db/stages/raw/contact.parquet | 4,235,178 | 2,257,157 | — | — | 0 |
| db/stages/keyed/contact.parquet | 4,235,178 | 2,257,157 | 8,217 | — | 0 |
| db/contact.parquet | 4,235,178 | 2,257,157 | 8,217 | 2,340,457 | 0 |
| db/stages/raw/force.parquet | 650,699 | 85,901 | — | — | 0 |
| db/stages/keyed/force.parquet | 650,699 | 85,901 | 2,283 | — | 321 |
| db/force.parquet | 650,699 | 85,901 | 2,283 | 454,523 | 321 |
| db/stages/raw/military.parquet | 406 | — | — | — | 0 |
| db/military.parquet | 406 | — | 0 | — | 0 |
| db/roster.parquet | 39,518 | — | — | — | 0 |
| db/stages/raw/stop.parquet | 1,729,582 | 611,941 | — | — | 2,502 |
| db/stages/keyed/stop.parquet | 1,729,582 | 611,941 | 27 | — | 2,502 |
| db/stop.parquet | 1,729,582 | 611,941 | 27 | 212,602 | 2,502 |
| db/stages/raw/warrant.parquet | 312,178 | 21,045 | — | — | 0 |
| db/warrant.parquet | 312,178 | 21,045 | 21,063 | — | 0 |
| private/officer.parquet | 77,953 | — | 159 | — | 0 |
