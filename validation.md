# CPAD build validation

All 296 checks pass.

`./make.sh` writes this report from the built files with `proc/integrity.R`, which takes
identifiers and unique keys from `proc/spec.R` and the event linkage window from `proc/aid.R`.
_checked_ counts the rows a check examines and _violations_ the rows that break it. For a
unique key or exact repeats, violations are the rows beyond one per distinct value. For a
row count, they are the difference from the expected count, which subtracts the rows that
a source declared `distinct` removed as exact repeats or collapsed as variants.

## Checks

| table | check | checked | violations |
|---|---|---:|---:|
| db/stages/raw/arrest.parquet | identifier `arrest_id` is never null | 3,629,106 | 0 |
| db/stages/raw/arrest.parquet | no row repeats another row in every column | 3,629,106 | 0 |
| db/stages/keyed/arrest.parquet | `uid` is null or 16 lowercase hex characters | 3,629,088 | 0 |
| db/stages/keyed/arrest.parquet | `uid_status` is never null | 3,629,088 | 0 |
| db/stages/keyed/arrest.parquet | `uid_reason` is never null | 3,629,088 | 0 |
| db/stages/keyed/arrest.parquet | `uid` is non-null exactly when `uid_status` is resolved | 3,629,088 | 0 |
| db/stages/keyed/arrest.parquet | every `uid` is in the officer lookup | 3,628,324 | 0 |
| db/stages/keyed/arrest.parquet | identifier `arrest_id` is never null | 3,629,088 | 0 |
| db/stages/keyed/arrest.parquet | unique key (arrest_id, role, uid) holds among the rows with a non-null `uid` | 3,628,324 | 0 |
| db/stages/keyed/arrest.parquet | no row with a non-null `uid` repeats another row in every column | 3,628,324 | 0 |
| db/stages/keyed/arrest.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` and `race` | 3,628,324 | 0 |
| db/arrest.parquet | `uid` is null or 16 lowercase hex characters | 3,629,088 | 0 |
| db/arrest.parquet | `aid` is null or 24 lowercase hex characters | 3,629,088 | 0 |
| db/arrest.parquet | `uid_status` is never null | 3,629,088 | 0 |
| db/arrest.parquet | `uid_reason` is never null | 3,629,088 | 0 |
| db/arrest.parquet | `uid` is non-null exactly when `uid_status` is resolved | 3,629,088 | 0 |
| db/arrest.parquet | every `uid` is in the officer lookup | 3,628,324 | 0 |
| db/arrest.parquet | every non-null `aid` is a shift in db/assignment.parquet | 2,285,522 | 0 |
| db/arrest.parquet | the linked shift has the event's `uid` | 2,285,522 | 0 |
| db/arrest.parquet | the event time is inside the linkage window (1 h before the shift start to 3 h after its end) | 2,285,522 | 0 |
| db/arrest.parquet | `aid` is non-null exactly when `aid_match_status` is matched_loose or matched_strict | 3,629,088 | 0 |
| db/arrest.parquet | `aid_match_status` is one of ambiguous_assignment, matched_loose, matched_strict, missing_event_time, no_assignment_records, no_eligible_assignment or unresolved_uid | 3,629,088 | 0 |
| db/arrest.parquet | `aid_match_status` is no_assignment_records exactly on the rows with a `uid` that has no eligible shift in db/assignment.parquet, among the rows that are no_assignment_records or no_eligible_assignment | 1,339,214 | 0 |
| db/arrest.parquet | every no_eligible_assignment row has a `uid` with at least one eligible shift in db/assignment.parquet | 1,033,157 | 0 |
| db/arrest.parquet | every ambiguous_assignment row has `aid_candidate_count` rows in db/tie.parquet for its `uid` and `dt` | 3,588 | 0 |
| db/arrest.parquet | `strict` is true exactly on the matched_strict rows, false exactly on the matched_loose rows and null on the others | 3,629,088 | 0 |
| db/arrest.parquet | `strict` is true exactly when the event time is inside the strict window of the linked shift (1 h before the shift start to 1 h after its end) | 2,285,522 | 0 |
| db/arrest.parquet | `aid_candidate_count` is never null, and 1 exactly when `aid` is non-null | 3,629,088 | 0 |
| db/arrest.parquet | `aid_candidate_count` is above 1 exactly on the ambiguous_assignment rows | 3,629,088 | 0 |
| db/arrest.parquet | the linked shift is an eligible shift in db/assignment.parquet | 2,285,522 | 0 |
| db/arrest.parquet | identifier `arrest_id` is never null | 3,629,088 | 0 |
| db/arrest.parquet | unique key (arrest_id, role, uid) holds among the rows with a non-null `uid` | 3,628,324 | 0 |
| db/arrest.parquet | no row with a non-null `uid` repeats another row in every column | 3,628,324 | 0 |
| db/arrest.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` and `race` | 3,628,324 | 0 |
| arrest stages | the raw stage has the importer's rows less the exact repeats removed | 3,629,106 | 0 |
| arrest stages | row count is equal at the raw, keyed and event stages, net of the rows with a non-null `uid` that the keyed stage removed as exact repeats or collapsed as variants | 3,629,106 | 0 |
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
| assignment stages | the keyed stage has as many source references in `assignment_source_rows` as the raw stage | 30,219,280 | 0 |
| db/stages/raw/award.parquet | identifier `award_id` is never null | 114,027 | 0 |
| db/stages/raw/award.parquet | unique key award_id holds | 114,027 | 0 |
| db/award.parquet | `uid` is null or 16 lowercase hex characters | 114,027 | 0 |
| db/award.parquet | `uid_status` is never null | 114,027 | 0 |
| db/award.parquet | `uid_reason` is never null | 114,027 | 0 |
| db/award.parquet | `uid` is non-null exactly when `uid_status` is resolved | 114,027 | 0 |
| db/award.parquet | every `uid` is in the officer lookup | 114,023 | 0 |
| db/award.parquet | identifier `award_id` is never null | 114,027 | 0 |
| db/award.parquet | unique key award_id holds | 114,027 | 0 |
| award stages | row count is equal at the raw and keyed stages | 114,027 | 0 |
| db/complaint.parquet | identifier `complaint_id` is never null | 96,256 | 0 |
| db/complaint.parquet | unique key complaint_id holds | 96,256 | 0 |
| db/complaint.parquet | no row repeats another row in every column | 96,256 | 0 |
| db/complaint.parquet | no two rows agree in every column other than `city`, `state`, `beat`, `location_code`, `complainant_type`, `biased_language` and `current_status` | 96,256 | 0 |
| complaint stages | the raw stage has the importer's rows less the exact repeats removed and the rows collapsed as `city`, `state`, `beat`, `location_code`, `complainant_type`, `biased_language` and `current_status` variants | 162,653 | 0 |
| db/stages/raw/complaint_accused.parquet | identifier `accused_id` is never null | 148,063 | 0 |
| db/stages/raw/complaint_accused.parquet | unique key accused_id holds | 148,063 | 0 |
| db/stages/raw/complaint_accused.parquet | no row repeats another row in every column | 148,063 | 0 |
| db/stages/raw/complaint_accused.parquet | no two rows agree in every column other than `race`, `gender`, `unit_at_complaint`, `position_at_complaint`, `on_duty` and `finding` | 148,063 | 0 |
| db/stages/keyed/complaint_accused.parquet | `uid` is null or 16 lowercase hex characters | 148,063 | 0 |
| db/stages/keyed/complaint_accused.parquet | `uid_status` is never null | 148,063 | 0 |
| db/stages/keyed/complaint_accused.parquet | `uid_reason` is never null | 148,063 | 0 |
| db/stages/keyed/complaint_accused.parquet | `uid` is non-null exactly when `uid_status` is resolved | 148,063 | 0 |
| db/stages/keyed/complaint_accused.parquet | every `uid` is in the officer lookup | 108,246 | 0 |
| db/stages/keyed/complaint_accused.parquet | identifier `accused_id` is never null | 148,063 | 0 |
| db/stages/keyed/complaint_accused.parquet | unique key accused_id holds | 148,063 | 0 |
| db/stages/keyed/complaint_accused.parquet | no row with a non-null `uid` repeats another row in every column | 108,246 | 0 |
| db/stages/keyed/complaint_accused.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 108,246 | 0 |
| db/complaint_accused.parquet | `uid` is null or 16 lowercase hex characters | 148,063 | 0 |
| db/complaint_accused.parquet | `aid` is null or 24 lowercase hex characters | 148,063 | 0 |
| db/complaint_accused.parquet | `uid_status` is never null | 148,063 | 0 |
| db/complaint_accused.parquet | `uid_reason` is never null | 148,063 | 0 |
| db/complaint_accused.parquet | `uid` is non-null exactly when `uid_status` is resolved | 148,063 | 0 |
| db/complaint_accused.parquet | every `uid` is in the officer lookup | 108,246 | 0 |
| db/complaint_accused.parquet | every non-null `aid` is a shift in db/assignment.parquet | 11,547 | 0 |
| db/complaint_accused.parquet | the linked shift has the event's `uid` | 11,547 | 0 |
| db/complaint_accused.parquet | the event time is inside the linkage window (1 h before the shift start to 3 h after its end) | 11,547 | 0 |
| db/complaint_accused.parquet | `aid` is non-null exactly when `aid_match_status` is matched_loose or matched_strict | 148,063 | 0 |
| db/complaint_accused.parquet | `aid_match_status` is one of ambiguous_assignment, matched_loose, matched_strict, missing_event_time, no_assignment_records, no_eligible_assignment or unresolved_uid | 148,063 | 0 |
| db/complaint_accused.parquet | `aid_match_status` is no_assignment_records exactly on the rows with a `uid` that has no eligible shift in db/assignment.parquet, among the rows that are no_assignment_records or no_eligible_assignment | 85,269 | 0 |
| db/complaint_accused.parquet | every no_eligible_assignment row has a `uid` with at least one eligible shift in db/assignment.parquet | 62,779 | 0 |
| db/complaint_accused.parquet | every ambiguous_assignment row has `aid_candidate_count` rows in db/tie.parquet for its `uid` and `dt` | 34 | 0 |
| db/complaint_accused.parquet | `strict` is true exactly on the matched_strict rows, false exactly on the matched_loose rows and null on the others | 148,063 | 0 |
| db/complaint_accused.parquet | `strict` is true exactly when the event time is inside the strict window of the linked shift (1 h before the shift start to 1 h after its end) | 11,547 | 0 |
| db/complaint_accused.parquet | `aid_candidate_count` is never null, and 1 exactly when `aid` is non-null | 148,063 | 0 |
| db/complaint_accused.parquet | `aid_candidate_count` is above 1 exactly on the ambiguous_assignment rows | 148,063 | 0 |
| db/complaint_accused.parquet | the linked shift is an eligible shift in db/assignment.parquet | 11,547 | 0 |
| db/complaint_accused.parquet | identifier `accused_id` is never null | 148,063 | 0 |
| db/complaint_accused.parquet | unique key accused_id holds | 148,063 | 0 |
| db/complaint_accused.parquet | no row with a non-null `uid` repeats another row in every column | 108,246 | 0 |
| db/complaint_accused.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 108,246 | 0 |
| complaint_accused stages | the raw stage has the importer's rows less the exact repeats removed and the rows collapsed as `race`, `gender`, `unit_at_complaint`, `position_at_complaint`, `on_duty` and `finding` variants | 148,094 | 0 |
| complaint_accused stages | row count is equal at the raw, keyed and event stages, net of the rows with a non-null `uid` that the keyed stage removed as exact repeats or collapsed as variants | 148,063 | 0 |
| db/complaint_accused.parquet | every `complaint_id` is in db/complaint.parquet | 148,063 | 0 |
| db/complaint_allegation.parquet | unique key (accused_id, category_code, category) holds | 199,777 | 0 |
| db/complaint_allegation.parquet | no row repeats another row in every column | 199,777 | 0 |
| db/complaint_allegation.parquet | no two rows agree in every column other than `recommended_finding` | 199,777 | 0 |
| complaint_allegation stages | the raw stage has the importer's rows less the exact repeats removed and the rows collapsed as `recommended_finding` variants | 199,817 | 0 |
| db/complaint_allegation.parquet | every `complaint_id` is in db/complaint.parquet | 199,777 | 0 |
| db/complaint_allegation.parquet | every `accused_id` is in db/complaint_accused.parquet | 199,777 | 0 |
| db/complaint_force.parquet | unique key (complaint_id, force_id) holds | 2,627 | 0 |
| db/complaint_force.parquet | every `complaint_id` is in db/complaint.parquet | 2,627 | 0 |
| db/complaint_force.parquet | every `force_id` is in db/force.parquet, among the rows whose `source` is `force` or `both` | 1,987 | 0 |
| db/complaint_penalty.parquet | unique key (accused_id, complaint_id, system, stage, penalty, days, status, code) holds | 97,293 | 0 |
| db/complaint_penalty.parquet | no row repeats another row in every column | 97,293 | 0 |
| complaint_penalty stages | the raw stage has the importer's rows less the exact repeats removed | 97,293 | 0 |
| db/complaint_penalty.parquet | every `complaint_id` is in db/complaint.parquet | 97,293 | 0 |
| db/complaint_penalty.parquet | every `accused_id` is in db/complaint_accused.parquet | 97,293 | 0 |
| db/stages/raw/contact.parquet | identifier `contact_id` is never null | 4,235,178 | 0 |
| db/stages/raw/contact.parquet | unique key (contact_id, role) holds | 4,235,178 | 0 |
| db/stages/raw/contact.parquet | no row repeats another row in every column | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | `uid` is null or 16 lowercase hex characters | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | `uid_status` is never null | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | `uid_reason` is never null | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | `uid` is non-null exactly when `uid_status` is resolved | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | every `uid` is in the officer lookup | 4,229,824 | 0 |
| db/stages/keyed/contact.parquet | identifier `contact_id` is never null | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | unique key (contact_id, role) holds | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | no row with a non-null `uid` repeats another row in every column | 4,229,824 | 0 |
| db/stages/keyed/contact.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 4,229,824 | 0 |
| db/contact.parquet | `uid` is null or 16 lowercase hex characters | 4,235,178 | 0 |
| db/contact.parquet | `aid` is null or 24 lowercase hex characters | 4,235,178 | 0 |
| db/contact.parquet | `uid_status` is never null | 4,235,178 | 0 |
| db/contact.parquet | `uid_reason` is never null | 4,235,178 | 0 |
| db/contact.parquet | `uid` is non-null exactly when `uid_status` is resolved | 4,235,178 | 0 |
| db/contact.parquet | every `uid` is in the officer lookup | 4,229,824 | 0 |
| db/contact.parquet | every non-null `aid` is a shift in db/assignment.parquet | 1,911,117 | 0 |
| db/contact.parquet | the linked shift has the event's `uid` | 1,911,117 | 0 |
| db/contact.parquet | the event time is inside the linkage window (1 h before the shift start to 3 h after its end) | 1,911,117 | 0 |
| db/contact.parquet | `aid` is non-null exactly when `aid_match_status` is matched_loose or matched_strict | 4,235,178 | 0 |
| db/contact.parquet | `aid_match_status` is one of ambiguous_assignment, matched_loose, matched_strict, missing_event_time, no_assignment_records, no_eligible_assignment or unresolved_uid | 4,235,178 | 0 |
| db/contact.parquet | `aid_match_status` is no_assignment_records exactly on the rows with a `uid` that has no eligible shift in db/assignment.parquet, among the rows that are no_assignment_records or no_eligible_assignment | 2,316,535 | 0 |
| db/contact.parquet | every no_eligible_assignment row has a `uid` with at least one eligible shift in db/assignment.parquet | 1,975,643 | 0 |
| db/contact.parquet | every ambiguous_assignment row has `aid_candidate_count` rows in db/tie.parquet for its `uid` and `dt` | 2,172 | 0 |
| db/contact.parquet | `strict` is true exactly on the matched_strict rows, false exactly on the matched_loose rows and null on the others | 4,235,178 | 0 |
| db/contact.parquet | `strict` is true exactly when the event time is inside the strict window of the linked shift (1 h before the shift start to 1 h after its end) | 1,911,117 | 0 |
| db/contact.parquet | `aid_candidate_count` is never null, and 1 exactly when `aid` is non-null | 4,235,178 | 0 |
| db/contact.parquet | `aid_candidate_count` is above 1 exactly on the ambiguous_assignment rows | 4,235,178 | 0 |
| db/contact.parquet | the linked shift is an eligible shift in db/assignment.parquet | 1,911,117 | 0 |
| db/contact.parquet | identifier `contact_id` is never null | 4,235,178 | 0 |
| db/contact.parquet | unique key (contact_id, role) holds | 4,235,178 | 0 |
| db/contact.parquet | no row with a non-null `uid` repeats another row in every column | 4,229,824 | 0 |
| db/contact.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 4,229,824 | 0 |
| contact stages | the raw stage has the importer's rows less the exact repeats removed | 4,235,178 | 0 |
| contact stages | row count is equal at the raw, keyed and event stages, net of the rows with a non-null `uid` that the keyed stage removed as exact repeats or collapsed as variants | 4,235,178 | 0 |
| db/stages/raw/force.parquet | identifier `force_id` is never null | 650,699 | 0 |
| db/stages/raw/force.parquet | no row repeats another row in every column | 650,699 | 0 |
| db/stages/keyed/force.parquet | `uid` is null or 16 lowercase hex characters | 647,454 | 0 |
| db/stages/keyed/force.parquet | `uid_status` is never null | 647,454 | 0 |
| db/stages/keyed/force.parquet | `uid_reason` is never null | 647,454 | 0 |
| db/stages/keyed/force.parquet | `uid` is non-null exactly when `uid_status` is resolved | 647,454 | 0 |
| db/stages/keyed/force.parquet | every `uid` is in the officer lookup | 645,820 | 0 |
| db/stages/keyed/force.parquet | identifier `force_id` is never null | 647,454 | 0 |
| db/stages/keyed/force.parquet | no row with a non-null `uid` repeats another row in every column | 645,820 | 0 |
| db/stages/keyed/force.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 645,820 | 0 |
| db/force.parquet | `uid` is null or 16 lowercase hex characters | 647,454 | 0 |
| db/force.parquet | `aid` is null or 24 lowercase hex characters | 647,454 | 0 |
| db/force.parquet | `uid_status` is never null | 647,454 | 0 |
| db/force.parquet | `uid_reason` is never null | 647,454 | 0 |
| db/force.parquet | `uid` is non-null exactly when `uid_status` is resolved | 647,454 | 0 |
| db/force.parquet | every `uid` is in the officer lookup | 645,820 | 0 |
| db/force.parquet | every non-null `aid` is a shift in db/assignment.parquet | 196,527 | 0 |
| db/force.parquet | the linked shift has the event's `uid` | 196,527 | 0 |
| db/force.parquet | the event time is inside the linkage window (1 h before the shift start to 3 h after its end) | 196,527 | 0 |
| db/force.parquet | `aid` is non-null exactly when `aid_match_status` is matched_loose or matched_strict | 647,454 | 0 |
| db/force.parquet | `aid_match_status` is one of ambiguous_assignment, matched_loose, matched_strict, missing_event_time, no_assignment_records, no_eligible_assignment or unresolved_uid | 647,454 | 0 |
| db/force.parquet | `aid_match_status` is no_assignment_records exactly on the rows with a `uid` that has no eligible shift in db/assignment.parquet, among the rows that are no_assignment_records or no_eligible_assignment | 448,823 | 0 |
| db/force.parquet | every no_eligible_assignment row has a `uid` with at least one eligible shift in db/assignment.parquet | 374,876 | 0 |
| db/force.parquet | every ambiguous_assignment row has `aid_candidate_count` rows in db/tie.parquet for its `uid` and `dt` | 470 | 0 |
| db/force.parquet | `strict` is true exactly on the matched_strict rows, false exactly on the matched_loose rows and null on the others | 647,454 | 0 |
| db/force.parquet | `strict` is true exactly when the event time is inside the strict window of the linked shift (1 h before the shift start to 1 h after its end) | 196,527 | 0 |
| db/force.parquet | `aid_candidate_count` is never null, and 1 exactly when `aid` is non-null | 647,454 | 0 |
| db/force.parquet | `aid_candidate_count` is above 1 exactly on the ambiguous_assignment rows | 647,454 | 0 |
| db/force.parquet | the linked shift is an eligible shift in db/assignment.parquet | 196,527 | 0 |
| db/force.parquet | identifier `force_id` is never null | 647,454 | 0 |
| db/force.parquet | no row with a non-null `uid` repeats another row in every column | 645,820 | 0 |
| db/force.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 645,820 | 0 |
| force stages | the raw stage has the importer's rows less the exact repeats removed | 650,699 | 0 |
| force stages | row count is equal at the raw, keyed and event stages, net of the rows with a non-null `uid` that the keyed stage removed as exact repeats or collapsed as variants | 650,699 | 0 |
| db/military.parquet | `uid` is null or 16 lowercase hex characters | 406 | 0 |
| db/military.parquet | `uid_status` is never null | 406 | 0 |
| db/military.parquet | `uid_reason` is never null | 406 | 0 |
| db/military.parquet | `uid` is non-null exactly when `uid_status` is resolved | 406 | 0 |
| db/military.parquet | every `uid` is in the officer lookup | 406 | 0 |
| military stages | row count is equal at the raw and keyed stages | 406 | 0 |
| db/stages/keyed/star.parquet | `uid` is null or 16 lowercase hex characters | 148,872 | 0 |
| db/stages/keyed/star.parquet | `uid_status` is never null | 148,872 | 0 |
| db/stages/keyed/star.parquet | `uid_reason` is never null | 148,872 | 0 |
| db/stages/keyed/star.parquet | `uid` is non-null exactly when `uid_status` is resolved | 148,872 | 0 |
| db/stages/keyed/star.parquet | every `uid` is in the officer lookup | 148,853 | 0 |
| star stages | row count is equal at the raw and keyed stages | 148,872 | 0 |
| db/stages/raw/stop.parquet | identifier `stop_id` is never null | 1,725,729 | 0 |
| db/stages/raw/stop.parquet | unique key (stop_id, role) holds | 1,725,729 | 0 |
| db/stages/raw/stop.parquet | no row repeats another row in every column | 1,725,729 | 0 |
| db/stages/raw/stop.parquet | no two rows agree in every column other than `star` | 1,725,729 | 0 |
| db/stages/keyed/stop.parquet | `uid` is null or 16 lowercase hex characters | 1,725,729 | 0 |
| db/stages/keyed/stop.parquet | `uid_status` is never null | 1,725,729 | 0 |
| db/stages/keyed/stop.parquet | `uid_reason` is never null | 1,725,729 | 0 |
| db/stages/keyed/stop.parquet | `uid` is non-null exactly when `uid_status` is resolved | 1,725,729 | 0 |
| db/stages/keyed/stop.parquet | every `uid` is in the officer lookup | 1,725,702 | 0 |
| db/stages/keyed/stop.parquet | identifier `stop_id` is never null | 1,725,729 | 0 |
| db/stages/keyed/stop.parquet | unique key (stop_id, role) holds | 1,725,729 | 0 |
| db/stages/keyed/stop.parquet | no row with a non-null `uid` repeats another row in every column | 1,725,702 | 0 |
| db/stages/keyed/stop.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 1,725,702 | 0 |
| db/stop.parquet | `uid` is null or 16 lowercase hex characters | 1,725,729 | 0 |
| db/stop.parquet | `aid` is null or 24 lowercase hex characters | 1,725,729 | 0 |
| db/stop.parquet | `uid_status` is never null | 1,725,729 | 0 |
| db/stop.parquet | `uid_reason` is never null | 1,725,729 | 0 |
| db/stop.parquet | `uid` is non-null exactly when `uid_status` is resolved | 1,725,729 | 0 |
| db/stop.parquet | every `uid` is in the officer lookup | 1,725,702 | 0 |
| db/stop.parquet | every non-null `aid` is a shift in db/assignment.parquet | 1,514,339 | 0 |
| db/stop.parquet | the linked shift has the event's `uid` | 1,514,339 | 0 |
| db/stop.parquet | the event time is inside the linkage window (1 h before the shift start to 3 h after its end) | 1,514,339 | 0 |
| db/stop.parquet | `aid` is non-null exactly when `aid_match_status` is matched_loose or matched_strict | 1,725,729 | 0 |
| db/stop.parquet | `aid_match_status` is one of ambiguous_assignment, matched_loose, matched_strict, missing_event_time, no_assignment_records, no_eligible_assignment or unresolved_uid | 1,725,729 | 0 |
| db/stop.parquet | `aid_match_status` is no_assignment_records exactly on the rows with a `uid` that has no eligible shift in db/assignment.parquet, among the rows that are no_assignment_records or no_eligible_assignment | 208,327 | 0 |
| db/stop.parquet | every no_eligible_assignment row has a `uid` with at least one eligible shift in db/assignment.parquet | 145,078 | 0 |
| db/stop.parquet | every ambiguous_assignment row has `aid_candidate_count` rows in db/tie.parquet for its `uid` and `dt` | 3,036 | 0 |
| db/stop.parquet | `strict` is true exactly on the matched_strict rows, false exactly on the matched_loose rows and null on the others | 1,725,729 | 0 |
| db/stop.parquet | `strict` is true exactly when the event time is inside the strict window of the linked shift (1 h before the shift start to 1 h after its end) | 1,514,339 | 0 |
| db/stop.parquet | `aid_candidate_count` is never null, and 1 exactly when `aid` is non-null | 1,725,729 | 0 |
| db/stop.parquet | `aid_candidate_count` is above 1 exactly on the ambiguous_assignment rows | 1,725,729 | 0 |
| db/stop.parquet | the linked shift is an eligible shift in db/assignment.parquet | 1,514,339 | 0 |
| db/stop.parquet | identifier `stop_id` is never null | 1,725,729 | 0 |
| db/stop.parquet | unique key (stop_id, role) holds | 1,725,729 | 0 |
| db/stop.parquet | no row with a non-null `uid` repeats another row in every column | 1,725,702 | 0 |
| db/stop.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 1,725,702 | 0 |
| stop stages | the raw stage has the importer's rows less the exact repeats removed and the rows collapsed as `star` variants | 1,729,582 | 0 |
| stop stages | row count is equal at the raw, keyed and event stages, net of the rows with a non-null `uid` that the keyed stage removed as exact repeats or collapsed as variants | 1,725,729 | 0 |
| db/stages/raw/warrant.parquet | identifier `warrant_id` is never null | 312,178 | 0 |
| db/stages/raw/warrant.parquet | no row repeats another row in every column | 312,178 | 0 |
| db/warrant.parquet | `uid` is null or 16 lowercase hex characters | 311,313 | 0 |
| db/warrant.parquet | `uid_status` is never null | 311,313 | 0 |
| db/warrant.parquet | `uid_reason` is never null | 311,313 | 0 |
| db/warrant.parquet | `uid` is non-null exactly when `uid_status` is resolved | 311,313 | 0 |
| db/warrant.parquet | every `uid` is in the officer lookup | 290,267 | 0 |
| db/warrant.parquet | identifier `warrant_id` is never null | 311,313 | 0 |
| db/warrant.parquet | unique key (warrant_id, role, uid) holds among the rows with a non-null `uid` | 290,267 | 0 |
| db/warrant.parquet | no row with a non-null `uid` repeats another row in every column | 290,267 | 0 |
| db/warrant.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason`, `star`, `unit` and `beat_assignment` | 290,267 | 0 |
| warrant stages | the raw stage has the importer's rows less the exact repeats removed | 312,181 | 0 |
| warrant stages | row count is equal at the raw and keyed stages, net of the rows with a non-null `uid` that the keyed stage removed as exact repeats or collapsed as variants | 312,178 | 0 |
| db/tie.parquet | `uid` is null or 16 lowercase hex characters | 13,915 | 0 |
| db/tie.parquet | `aid` is null or 24 lowercase hex characters | 13,915 | 0 |
| db/tie.parquet | every `uid` is in the officer lookup | 13,915 | 0 |
| db/tie.parquet | `aid` is null exactly when `uid` is null | 13,915 | 0 |
| db/tie.parquet | unique key (uid, dt, aid) holds | 13,915 | 0 |
| db/tie.parquet | `uid`, `dt` and `aid` are never null | 13,915 | 0 |
| db/tie.parquet | every (`uid`, `dt`) pair is the `uid` and `dt` of an ambiguous_assignment row in an event table | 6,931 | 0 |
| db/tie.parquet | every `aid` is an eligible shift in db/assignment.parquet with the row's `uid`, and `dt` is inside its linkage window (1 h before the shift start to 3 h after its end) | 13,915 | 0 |
| db/badge.parquet | `uid` is null or 16 lowercase hex characters | 83,296 | 0 |
| db/badge.parquet | every `uid` is in the officer lookup | 83,279 | 0 |
| db/badge.parquet | unique key (star, dt_start, uid, badge_source, dt_end) holds | 83,296 | 0 |
| db/badge.parquet | `star` is a whole number without leading zeros, never null | 83,296 | 0 |
| db/badge.parquet | `dt_start` and `as_of` are never null | 83,296 | 0 |
| db/badge.parquet | `dt_end` is null or on or after `dt_start` | 83,296 | 0 |
| db/badge.parquet | `dt_start` and `dt_end` are on or before `as_of` | 83,296 | 0 |
| db/badge.parquet | `badge_source` is one of `p596580_star`, `p540798`, `p596580_title`, `assignment` or `stop` | 83,296 | 0 |
| db/badge.parquet | `uid` is never null on observed rows | 31,646 | 0 |
| db/badge.parquet | `days` is at least 1 exactly on observed rows, which have no `star_type` | 83,296 | 0 |
| db/badge.parquet | `overlap` is true exactly when a row of another holder for the same star overlaps in time | 83,296 | 0 |
| db/badge.parquet | roster rows are the keyed star rows less those without a star or start date, with an end before the start, repeated in one release, or superseded by a higher-ranked release | 148,872 | 0 |
| db/badge.parquet | observed rows are the distinct (`uid`, `star`) pairs of each observed source's rows resolved by name with a star and a date | 31,646 | 0 |
| db/stages/keyed/complaint_accused.parquet | `uid_reason` is `badge_date` exactly on the rows that the star + date rule resolves from the raw stage, with its `uid`, and `officer_aliases` where the keyed stage merges such a row with a row resolved by name | 148,063 | 0 |
| db/stages/keyed/complaint_accused.parquet | on rows resolved by name, the star + date rule returns the name-key `uid` on at least 99.5% of the rows where it returns one officer (violations: disagreements beyond 0.5%) | 84,122 | 0 |
| db/warrant.parquet | `uid_reason` is `badge_date` exactly on the rows that the star + date rule resolves from the raw stage, with its `uid`, and `officer_aliases` where the keyed stage merges such a row with a row resolved by name | 311,313 | 0 |
| db/warrant.parquet | on rows resolved by name, the star + date rule returns the name-key `uid` on at least 99.5% of the rows where it returns one officer (violations: disagreements beyond 0.5%) | 247,990 | 0 |
| private/officer.parquet | `uid` is null or 16 lowercase hex characters | 78,048 | 0 |
| private/officer.parquet | `uid_status` is never null | 78,048 | 0 |
| private/officer.parquet | `uid_reason` is never null | 78,048 | 0 |
| private/officer.parquet | `uid` is non-null exactly when `uid_status` is resolved | 78,048 | 0 |
| private/officer.parquet | unique key (first_name, middle_initial, last_name, appointed, yob) holds | 78,048 | 0 |
| private/officer.parquet | `sources` lists at least one source, or else only labels | 78,048 | 0 |
| private/officer.parquet | `sources` names only sources in `proc/spec.R` and the labels `clear`, `derived` and `registry`, sorted and each once | 78,048 | 0 |
| private/officer.parquet | `uid_sources` names only sources in `proc/spec.R`, sorted and each once | 78,048 | 0 |
| private/officer.parquet | `uid_sources` is the union of the source names in `sources` over the aliases with the row's `uid`, or in the row's `sources` when `uid` is null | 78,048 | 0 |

## Tables

Distinct identifiers count the declared identifier or, in the shift stage, `aid`.
Fully duplicate rows count the rows beyond the first of each set of identical rows.
Repeats removed count the rows that the stage of a source declared `distinct` dropped:
repeated source rows in the raw stage and repeated rows with a non-null `uid` in the
keyed stage. Variants collapsed count the further rows that the raw stage merged into a
row identical in every column outside the source's `vary` columns, and that the keyed
stage merged into a row with the same non-null `uid` identical in every column outside
`uid_reason` and the source's `keyed_vary` columns. Those columns keep their value where
the copies agree and are null where they disagree, and `uid_reason` keeps its value where
the copies agree and is `officer_aliases` where they differ.

| table | rows | distinct identifiers | null uid | null aid | fully duplicate rows | repeats removed | variants collapsed |
|---|---:|---:|---:|---:|---:|---:|---:|
| db/stages/raw/arrest.parquet | 3,629,106 | 844,685 | — | — | 0 | 0 | — |
| db/stages/keyed/arrest.parquet | 3,629,088 | 844,685 | 764 | — | 0 | 2 | 16 |
| db/arrest.parquet | 3,629,088 | 844,685 | 764 | 1,343,566 | 0 | — | — |
| db/stages/raw/assignment.parquet | 30,142,817 | 30,142,817 | — | — | 0 | — | — |
| db/stages/keyed/assignment.parquet | 30,142,817 | 30,142,817 | 44 | 44 | 0 | — | — |
| db/assignment.parquet | 30,119,853 | 30,119,809 | 44 | 44 | 0 | — | — |
| db/stages/raw/award.parquet | 114,027 | 114,027 | — | — | 0 | — | — |
| db/award.parquet | 114,027 | 114,027 | 4 | — | 0 | — | — |
| db/beat.parquet | 47,063 | — | — | — | 0 | — | — |
| db/complaint.parquet | 96,256 | 96,256 | — | — | 0 | 64,612 | 1,785 |
| db/stages/raw/complaint_accused.parquet | 148,063 | 148,063 | — | — | 0 | 0 | 31 |
| db/stages/keyed/complaint_accused.parquet | 148,063 | 148,063 | 39,817 | — | 0 | 0 | 0 |
| db/complaint_accused.parquet | 148,063 | 148,063 | 39,817 | 136,516 | 0 | — | — |
| db/complaint_allegation.parquet | 199,777 | — | — | — | 0 | 0 | 40 |
| db/complaint_force.parquet | 2,627 | — | — | — | 0 | — | — |
| db/complaint_penalty.parquet | 97,293 | — | — | — | 0 | 0 | — |
| db/stages/raw/contact.parquet | 4,235,178 | 2,257,157 | — | — | 0 | 0 | — |
| db/stages/keyed/contact.parquet | 4,235,178 | 2,257,157 | 5,354 | — | 0 | 0 | 0 |
| db/contact.parquet | 4,235,178 | 2,257,157 | 5,354 | 2,324,061 | 0 | — | — |
| db/stages/raw/force.parquet | 650,699 | 85,901 | — | — | 0 | 0 | — |
| db/stages/keyed/force.parquet | 647,454 | 85,901 | 1,634 | — | 0 | 2,609 | 636 |
| db/force.parquet | 647,454 | 85,901 | 1,634 | 450,927 | 0 | — | — |
| db/stages/raw/military.parquet | 406 | — | — | — | 0 | — | — |
| db/military.parquet | 406 | — | 0 | — | 0 | — | — |
| db/roster.parquet | 39,518 | — | — | — | 0 | — | — |
| db/stages/raw/star.parquet | 148,872 | — | — | — | 2 | — | — |
| db/stages/keyed/star.parquet | 148,872 | — | 19 | — | 2 | — | — |
| db/stages/raw/stop.parquet | 1,725,729 | 611,941 | — | — | 0 | 2,502 | 1,351 |
| db/stages/keyed/stop.parquet | 1,725,729 | 611,941 | 27 | — | 0 | 0 | 0 |
| db/stop.parquet | 1,725,729 | 611,941 | 27 | 211,390 | 0 | — | — |
| db/stages/raw/warrant.parquet | 312,178 | 21,045 | — | — | 0 | 3 | — |
| db/warrant.parquet | 311,313 | 21,045 | 21,046 | — | 0 | 0 | 865 |
| db/tie.parquet | 13,915 | — | 0 | 0 | 0 | — | — |
| db/badge.parquet | 83,296 | — | 17 | — | 0 | — | — |
| private/officer.parquet | 78,048 | — | 651 | — | 0 | — | — |

## Officer sources

`sources` in the officer lookup lists the sources whose raw stage has each alias. An alias in
no source has a label instead: `clear` or `registry` when it is in the CLEAR witness file or
the UID registry, and otherwise `derived`, for the alias without a middle initial that the
lookup adds to each profile. `uid_sources` lists the sources that support the officer: the
source names in `sources` over the aliases of one `uid`, without labels. Officers count
distinct `uid` values, and their supporting sources are the sources in `uid_sources`.

| fact | count |
|---|---:|
| officers (distinct `uid`) | 35,951 |
| officers with 0 supporting sources | 1 |
| officers with 1 supporting source | 16,862 |
| officers with 2 supporting sources | 1,502 |
| officers with 3 supporting sources | 1,566 |
| officers with 4 supporting sources | 3,057 |
| officers with 5 supporting sources | 3,052 |
| officers with 6 supporting sources | 4,137 |
| officers with 7 supporting sources | 5,719 |
| officers with 8 supporting sources | 55 |
| officers in `assignment` or `roster` | 34,978 |
| officers in neither `assignment` nor `roster`, only in other sources | 972 |
| aliases | 78,048 |
| aliases in no source, labelled `clear` | 16 |
| aliases in no source, labelled `derived` | 29,148 |
| aliases in no source, labelled `registry` | 0 |

## Several rows per event

A source that declares `actions` in `proc/spec.R` has one row per item of an event, such as
each reported action of a use-of-force report, and no unique key. These facts count the
identifiers with more than one `uid`, and those whose rows disagree in a column outside
the action columns and the linkage columns, `uid` and those that follow from it, with null
counting as a value.

| fact | value |
|---|---:|
| `force`: `force_id` values with more than one `uid` | 17 |
| `force`: `force_id` values whose rows disagree in a column other than `person`, `resistance_type`, `action`, `description` and the linkage columns | 601 |

## Badge history and fallback

The badge history has one row per released star interval, from the badge roster source,
or per officer, star and observed source, the span of the officer's observed use of the
star (`proc/badge.R`). For each officer and star, only the intervals of the highest-ranked
release that lists the pair are kept. Star-days count, per star, the days on which two or
more holders hold it, a null `uid` counting as one holder. For each badge consumer, the
star + date rule runs on the rows the name key leaves unresolved, and those it cannot
settle keep their name-key status and reason. On the rows resolved by name, coverage is
the share where the rule returns one officer, and precision the share of those where it
is the name-key `uid`.

| fact | value |
|---|---:|
| rows from `p596580_star` | 51,462 |
| rows from `p540798` | 122 |
| rows from `p596580_title` | 66 |
| rows from `assignment` | 18,693 |
| rows from `stop` | 12,953 |
| keyed star rows | 148,872 |
| roster rows left out: no star or no start date | 2 |
| roster rows left out: end before start | 131 |
| roster rows left out: repeated in one release | 3 |
| roster rows left out: superseded by a higher-ranked release | 97,086 |
| rows without a `uid` (an unknown holder) | 17 |
| rows with `overlap` | 1,693 |
| star-days held by two or more holders | 248,039 |
| `complaint_accused`: rows the name key leaves unresolved, with a star and a date | 17,228 |
| `complaint_accused`: resolved by star and date (`badge_date`) | 15,968 |
| `complaint_accused`: left unresolved: two or more holders | 14 |
| `complaint_accused`: left unresolved: a holder without a `uid` | 0 |
| `complaint_accused`: left unresolved: no holder | 792 |
| `complaint_accused`: left unresolved: no holder with the row's last name | 454 |
| `complaint_accused`: left unresolved: holder not among the name-key candidates | 0 |
| `complaint_accused`: rows resolved by name, with a star and a date | 89,810 |
| `complaint_accused`: the rule returns one officer (coverage) | 84,122 (93.67%) |
| `complaint_accused`: that officer is the name-key `uid` (precision) | 84,083 (99.95%) |
| `complaint_accused`: least precision (`floor` in `proc/spec.R`) | 99.50% |
| `warrant`: rows the name key leaves unresolved, with a star and a date | 0 |
| `warrant`: resolved by star and date (`badge_date`) | 0 |
| `warrant`: left unresolved: two or more holders | 0 |
| `warrant`: left unresolved: a holder without a `uid` | 0 |
| `warrant`: left unresolved: no holder | 0 |
| `warrant`: left unresolved: no holder with the row's last name | 0 |
| `warrant`: left unresolved: holder not among the name-key candidates | 0 |
| `warrant`: rows resolved by name, with a star and a date | 290,987 |
| `warrant`: the rule returns one officer (coverage) | 247,990 (85.22%) |
| `warrant`: that officer is the name-key `uid` (precision) | 247,990 (100.00%) |
| `warrant`: least precision (`floor` in `proc/spec.R`) | 99.50% |
