# CPAD build validation

All 504 checks pass.

`./make.sh` writes this report from the built files with `proc/integrity.R`, which takes
identifiers and unique keys from `proc/spec.R` and the event linkage window from `proc/aid.R`.
_checked_ counts the rows a check examines and _violations_ the rows that break it. For a
unique key or exact repeats, violations are the rows beyond one per distinct value. For a
row count, they are the difference from the expected count, which subtracts the rows that
a source declared `distinct` removed as exact repeats or collapsed as variants.

## Checks

| table | check | checked | violations |
|---|---|---:|---:|
| db/stages/raw/arrest.parquet | identifier `arrest_id` is never null | 4,821,970 | 0 |
| db/stages/raw/arrest.parquet | no row repeats another row in every column | 4,821,970 | 0 |
| db/stages/keyed/arrest.parquet | `uid` is null or 16 lowercase hex characters | 4,821,794 | 0 |
| db/stages/keyed/arrest.parquet | `uid_status` is never null | 4,821,794 | 0 |
| db/stages/keyed/arrest.parquet | `uid_reason` is never null | 4,821,794 | 0 |
| db/stages/keyed/arrest.parquet | `uid` is non-null exactly when `uid_status` is resolved | 4,821,794 | 0 |
| db/stages/keyed/arrest.parquet | every `uid` is in the officer lookup | 4,820,053 | 0 |
| db/stages/keyed/arrest.parquet | identifier `arrest_id` is never null | 4,821,794 | 0 |
| db/stages/keyed/arrest.parquet | unique key (arrest_id, role, uid) holds among the rows with a non-null `uid` | 4,820,053 | 0 |
| db/stages/keyed/arrest.parquet | no row with a non-null `uid` repeats another row in every column | 4,820,053 | 0 |
| db/stages/keyed/arrest.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason`, `race`, `star` and `beat_assignment` | 4,820,053 | 0 |
| db/arrest.parquet | `uid` is null or 16 lowercase hex characters | 4,821,794 | 0 |
| db/arrest.parquet | `aid` is null or 24 lowercase hex characters | 4,821,794 | 0 |
| db/arrest.parquet | `uid_status` is never null | 4,821,794 | 0 |
| db/arrest.parquet | `uid_reason` is never null | 4,821,794 | 0 |
| db/arrest.parquet | `uid` is non-null exactly when `uid_status` is resolved | 4,821,794 | 0 |
| db/arrest.parquet | every `uid` is in the officer lookup | 4,820,053 | 0 |
| db/arrest.parquet | every non-null `aid` is a shift in db/assignment.parquet | 3,559,577 | 0 |
| db/arrest.parquet | the linked shift has the event's `uid` | 3,559,577 | 0 |
| db/arrest.parquet | the event time is inside the linkage window (1 h before the shift start to 3 h after its end) | 3,559,577 | 0 |
| db/arrest.parquet | `aid` is non-null exactly when `aid_match_status` is matched_loose or matched_strict | 4,821,794 | 0 |
| db/arrest.parquet | `aid_match_status` is one of ambiguous_assignment, matched_loose, matched_strict, missing_event_time, no_assignment_records, no_eligible_assignment or unresolved_uid | 4,821,794 | 0 |
| db/arrest.parquet | `aid_match_status` is no_assignment_records exactly on the rows with a `uid` that has no eligible shift in db/assignment.parquet, among the rows that are no_assignment_records or no_eligible_assignment | 1,254,849 | 0 |
| db/arrest.parquet | every no_eligible_assignment row has a `uid` with at least one eligible shift in db/assignment.parquet | 1,197,494 | 0 |
| db/arrest.parquet | every ambiguous_assignment row has `aid_candidate_count` rows in db/tie.parquet for its `uid` and `dt` | 5,627 | 0 |
| db/arrest.parquet | `strict` is true exactly on the matched_strict rows, false exactly on the matched_loose rows and null on the others | 4,821,794 | 0 |
| db/arrest.parquet | `strict` is true exactly when the event time is inside the strict window of the linked shift (1 h before the shift start to 1 h after its end) | 3,559,577 | 0 |
| db/arrest.parquet | `aid_candidate_count` is never null, and 1 exactly when `aid` is non-null | 4,821,794 | 0 |
| db/arrest.parquet | `aid_candidate_count` is above 1 exactly on the ambiguous_assignment rows | 4,821,794 | 0 |
| db/arrest.parquet | the linked shift is an eligible shift in db/assignment.parquet | 3,559,577 | 0 |
| db/arrest.parquet | identifier `arrest_id` is never null | 4,821,794 | 0 |
| db/arrest.parquet | unique key (arrest_id, role, uid) holds among the rows with a non-null `uid` | 4,820,053 | 0 |
| db/arrest.parquet | no row with a non-null `uid` repeats another row in every column | 4,820,053 | 0 |
| db/arrest.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason`, `race`, `star` and `beat_assignment` | 4,820,053 | 0 |
| arrest stages | the raw stage has the importer's rows less the exact repeats removed | 4,826,969 | 0 |
| arrest stages | row count is equal at the raw, keyed and event stages, net of the rows with a non-null `uid` that the keyed stage removed as exact repeats or collapsed as variants | 4,821,970 | 0 |
| db/stages/raw/assignment.parquet | `assignment_row_id` is 24 lowercase hex characters, never null | 55,774,026 | 0 |
| db/stages/raw/assignment.parquet | identifier `assignment_row_id` is never null | 55,774,026 | 0 |
| db/stages/raw/assignment.parquet | unique key assignment_row_id holds | 55,774,026 | 0 |
| db/stages/keyed/assignment.parquet | `uid` is null or 16 lowercase hex characters | 55,774,026 | 0 |
| db/stages/keyed/assignment.parquet | `aid` is null or 24 lowercase hex characters | 55,774,026 | 0 |
| db/stages/keyed/assignment.parquet | `assignment_row_id` is 24 lowercase hex characters, never null | 55,774,026 | 0 |
| db/stages/keyed/assignment.parquet | `uid_status` is never null | 55,774,026 | 0 |
| db/stages/keyed/assignment.parquet | `uid_reason` is never null | 55,774,026 | 0 |
| db/stages/keyed/assignment.parquet | `uid` is non-null exactly when `uid_status` is resolved | 55,774,026 | 0 |
| db/stages/keyed/assignment.parquet | every `uid` is in the officer lookup | 55,773,714 | 0 |
| db/stages/keyed/assignment.parquet | `aid` is null exactly when `uid` is null | 55,774,026 | 0 |
| db/stages/keyed/assignment.parquet | identifier `assignment_row_id` is never null | 55,774,026 | 0 |
| db/stages/keyed/assignment.parquet | unique key assignment_row_id holds | 55,774,026 | 0 |
| db/assignment.parquet | `uid` is null or 16 lowercase hex characters | 55,740,314 | 0 |
| db/assignment.parquet | `aid` is null or 24 lowercase hex characters | 55,740,314 | 0 |
| db/assignment.parquet | `uid_status` is never null | 55,740,314 | 0 |
| db/assignment.parquet | `uid_reason` is never null | 55,740,314 | 0 |
| db/assignment.parquet | `uid` is non-null exactly when `uid_status` is resolved | 55,740,314 | 0 |
| db/assignment.parquet | every `uid` is in the officer lookup | 55,740,002 | 0 |
| db/assignment.parquet | `aid` is null exactly when `uid` is null | 55,740,314 | 0 |
| db/assignment.parquet | `aid` is unique among non-null rows | 55,740,002 | 0 |
| assignment stages | row count is equal at the raw and keyed stages | 55,774,026 | 0 |
| assignment stages | the shift stage has one row per distinct keyed `aid` plus the keyed rows without one | 55,740,314 | 0 |
| assignment stages | the keyed stage has as many source references in `assignment_source_rows` as the raw stage | 55,822,275 | 0 |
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
| db/complaint.parquet | identifier `complaint_id` is never null | 127,576 | 0 |
| db/complaint.parquet | unique key complaint_id holds | 127,576 | 0 |
| db/complaint.parquet | no row repeats another row in every column | 127,576 | 0 |
| db/complaint.parquet | no two rows agree in every column other than `city`, `state`, `beat`, `location_code`, `complainant_type`, `biased_language` and `current_status` | 127,576 | 0 |
| complaint stages | the raw stage has the importer's rows less the exact repeats removed and the rows collapsed as `city`, `state`, `beat`, `location_code`, `complainant_type`, `biased_language` and `current_status` variants | 193,973 | 0 |
| db/stages/raw/complaint_accused.parquet | identifier `accused_id` is never null | 148,063 | 0 |
| db/stages/raw/complaint_accused.parquet | unique key accused_id holds | 148,063 | 0 |
| db/stages/raw/complaint_accused.parquet | no row repeats another row in every column | 148,063 | 0 |
| db/stages/raw/complaint_accused.parquet | no two rows agree in every column other than `race`, `gender`, `unit_at_complaint`, `position_at_complaint`, `on_duty` and `finding` | 148,063 | 0 |
| db/stages/keyed/complaint_accused.parquet | `uid` is null or 16 lowercase hex characters | 148,063 | 0 |
| db/stages/keyed/complaint_accused.parquet | `uid_status` is never null | 148,063 | 0 |
| db/stages/keyed/complaint_accused.parquet | `uid_reason` is never null | 148,063 | 0 |
| db/stages/keyed/complaint_accused.parquet | `uid` is non-null exactly when `uid_status` is resolved | 148,063 | 0 |
| db/stages/keyed/complaint_accused.parquet | every `uid` is in the officer lookup | 108,247 | 0 |
| db/stages/keyed/complaint_accused.parquet | identifier `accused_id` is never null | 148,063 | 0 |
| db/stages/keyed/complaint_accused.parquet | unique key accused_id holds | 148,063 | 0 |
| db/stages/keyed/complaint_accused.parquet | no row with a non-null `uid` repeats another row in every column | 108,247 | 0 |
| db/stages/keyed/complaint_accused.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 108,247 | 0 |
| db/complaint_accused.parquet | `uid` is null or 16 lowercase hex characters | 148,063 | 0 |
| db/complaint_accused.parquet | `aid` is null or 24 lowercase hex characters | 148,063 | 0 |
| db/complaint_accused.parquet | `uid_status` is never null | 148,063 | 0 |
| db/complaint_accused.parquet | `uid_reason` is never null | 148,063 | 0 |
| db/complaint_accused.parquet | `uid` is non-null exactly when `uid_status` is resolved | 148,063 | 0 |
| db/complaint_accused.parquet | every `uid` is in the officer lookup | 108,247 | 0 |
| db/complaint_accused.parquet | every non-null `aid` is a shift in db/assignment.parquet | 11,615 | 0 |
| db/complaint_accused.parquet | the linked shift has the event's `uid` | 11,615 | 0 |
| db/complaint_accused.parquet | the event time is inside the linkage window (1 h before the shift start to 3 h after its end) | 11,615 | 0 |
| db/complaint_accused.parquet | `aid` is non-null exactly when `aid_match_status` is matched_loose or matched_strict | 148,063 | 0 |
| db/complaint_accused.parquet | `aid_match_status` is one of ambiguous_assignment, matched_loose, matched_strict, missing_event_time, no_assignment_records, no_eligible_assignment or unresolved_uid | 148,063 | 0 |
| db/complaint_accused.parquet | `aid_match_status` is no_assignment_records exactly on the rows with a `uid` that has no eligible shift in db/assignment.parquet, among the rows that are no_assignment_records or no_eligible_assignment | 85,199 | 0 |
| db/complaint_accused.parquet | every no_eligible_assignment row has a `uid` with at least one eligible shift in db/assignment.parquet | 68,355 | 0 |
| db/complaint_accused.parquet | every ambiguous_assignment row has `aid_candidate_count` rows in db/tie.parquet for its `uid` and `dt` | 38 | 0 |
| db/complaint_accused.parquet | `strict` is true exactly on the matched_strict rows, false exactly on the matched_loose rows and null on the others | 148,063 | 0 |
| db/complaint_accused.parquet | `strict` is true exactly when the event time is inside the strict window of the linked shift (1 h before the shift start to 1 h after its end) | 11,615 | 0 |
| db/complaint_accused.parquet | `aid_candidate_count` is never null, and 1 exactly when `aid` is non-null | 148,063 | 0 |
| db/complaint_accused.parquet | `aid_candidate_count` is above 1 exactly on the ambiguous_assignment rows | 148,063 | 0 |
| db/complaint_accused.parquet | the linked shift is an eligible shift in db/assignment.parquet | 11,615 | 0 |
| db/complaint_accused.parquet | identifier `accused_id` is never null | 148,063 | 0 |
| db/complaint_accused.parquet | unique key accused_id holds | 148,063 | 0 |
| db/complaint_accused.parquet | no row with a non-null `uid` repeats another row in every column | 108,247 | 0 |
| db/complaint_accused.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 108,247 | 0 |
| complaint_accused stages | the raw stage has the importer's rows less the exact repeats removed and the rows collapsed as `race`, `gender`, `unit_at_complaint`, `position_at_complaint`, `on_duty` and `finding` variants | 148,094 | 0 |
| complaint_accused stages | row count is equal at the raw, keyed and event stages, net of the rows with a non-null `uid` that the keyed stage removed as exact repeats or collapsed as variants | 148,063 | 0 |
| db/complaint_accused.parquet | every row with `uid_reason` `later_hires_ruled_out` is dated, by `incident_start`, on or after the first appointment date of its `uid` in private/officer.parquet | 16 | 0 |
| db/complaint_accused.parquet | every `complaint_id` is in db/complaint.parquet | 148,063 | 0 |
| db/complaint_allegation.parquet | unique key (accused_id, category_code, category) holds | 199,777 | 0 |
| db/complaint_allegation.parquet | no row repeats another row in every column | 199,777 | 0 |
| db/complaint_allegation.parquet | no two rows agree in every column other than `recommended_finding` | 199,777 | 0 |
| complaint_allegation stages | the raw stage has the importer's rows less the exact repeats removed and the rows collapsed as `recommended_finding` variants | 199,817 | 0 |
| db/complaint_allegation.parquet | every `complaint_id` is in db/complaint.parquet | 199,777 | 0 |
| db/complaint_allegation.parquet | every `accused_id` is in db/complaint_accused.parquet | 199,777 | 0 |
| db/complaint_civilian_witness.parquet | every `complaint_id` is in db/complaint.parquet | 21,999 | 0 |
| db/complaint_complainant.parquet | every `complaint_id` is in db/complaint.parquet | 73,332 | 0 |
| db/complaint_force.parquet | unique key (complaint_id, force_id) holds | 6,113 | 0 |
| db/complaint_force.parquet | every `complaint_id` is in db/complaint.parquet | 6,113 | 0 |
| db/complaint_force.parquet | every `force_id` is in db/force.parquet, among the rows whose `source` is `force` or `both` | 5,473 | 0 |
| db/stages/raw/complaint_investigator.parquet | no row repeats another row in every column | 227,510 | 0 |
| db/complaint_investigator.parquet | `uid` is null or 16 lowercase hex characters | 227,508 | 0 |
| db/complaint_investigator.parquet | `uid_status` is never null | 227,508 | 0 |
| db/complaint_investigator.parquet | `uid_reason` is never null | 227,508 | 0 |
| db/complaint_investigator.parquet | `uid` is non-null exactly when `uid_status` is resolved | 227,508 | 0 |
| db/complaint_investigator.parquet | every `uid` is in the officer lookup | 119,284 | 0 |
| db/complaint_investigator.parquet | unique key (complaint_id, uid, assigned, investigator_type) holds among the rows with a non-null `uid` | 119,284 | 0 |
| db/complaint_investigator.parquet | no row with a non-null `uid` repeats another row in every column | 119,284 | 0 |
| db/complaint_investigator.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` and `star` | 119,284 | 0 |
| complaint_investigator stages | the raw stage has the importer's rows less the exact repeats removed | 230,631 | 0 |
| complaint_investigator stages | row count is equal at the raw and keyed stages, net of the rows with a non-null `uid` that the keyed stage removed as exact repeats or collapsed as variants | 227,510 | 0 |
| db/complaint_investigator.parquet | every `complaint_id` is in db/complaint.parquet | 227,508 | 0 |
| db/complaint_penalty.parquet | unique key (accused_id, complaint_id, system, stage, penalty, days, status, code) holds | 97,293 | 0 |
| db/complaint_penalty.parquet | no row repeats another row in every column | 97,293 | 0 |
| complaint_penalty stages | the raw stage has the importer's rows less the exact repeats removed | 97,293 | 0 |
| db/complaint_penalty.parquet | every `complaint_id` is in db/complaint.parquet | 97,293 | 0 |
| db/complaint_penalty.parquet | every `accused_id` is in db/complaint_accused.parquet | 97,293 | 0 |
| db/complaint_subject.parquet | every `complaint_id` is in db/complaint.parquet | 73,238 | 0 |
| db/stages/raw/complaint_witness.parquet | no row repeats another row in every column | 26,108 | 0 |
| db/complaint_witness.parquet | `uid` is null or 16 lowercase hex characters | 26,108 | 0 |
| db/complaint_witness.parquet | `uid_status` is never null | 26,108 | 0 |
| db/complaint_witness.parquet | `uid_reason` is never null | 26,108 | 0 |
| db/complaint_witness.parquet | `uid` is non-null exactly when `uid_status` is resolved | 26,108 | 0 |
| db/complaint_witness.parquet | every `uid` is in the officer lookup | 24,833 | 0 |
| db/complaint_witness.parquet | unique key (complaint_id, uid) holds among the rows with a non-null `uid` | 24,833 | 0 |
| db/complaint_witness.parquet | no row with a non-null `uid` repeats another row in every column | 24,833 | 0 |
| db/complaint_witness.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 24,833 | 0 |
| complaint_witness stages | the raw stage has the importer's rows less the exact repeats removed | 26,110 | 0 |
| complaint_witness stages | row count is equal at the raw and keyed stages, net of the rows with a non-null `uid` that the keyed stage removed as exact repeats or collapsed as variants | 26,108 | 0 |
| db/complaint_witness.parquet | every row with `uid_reason` `later_hires_ruled_out` is dated, by the `complaint_date` of its record in `complaint`, on or after the first appointment date of its `uid` in private/officer.parquet | 11 | 0 |
| db/complaint_witness.parquet | every `complaint_id` is in db/complaint.parquet | 26,108 | 0 |
| db/stages/raw/contact.parquet | identifier `contact_id` is never null | 4,235,178 | 0 |
| db/stages/raw/contact.parquet | unique key (contact_id, role) holds | 4,235,178 | 0 |
| db/stages/raw/contact.parquet | no row repeats another row in every column | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | `uid` is null or 16 lowercase hex characters | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | `uid_status` is never null | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | `uid_reason` is never null | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | `uid` is non-null exactly when `uid_status` is resolved | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | every `uid` is in the officer lookup | 4,227,489 | 0 |
| db/stages/keyed/contact.parquet | identifier `contact_id` is never null | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | unique key (contact_id, role) holds | 4,235,178 | 0 |
| db/stages/keyed/contact.parquet | no row with a non-null `uid` repeats another row in every column | 4,227,489 | 0 |
| db/stages/keyed/contact.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 4,227,489 | 0 |
| db/contact.parquet | `uid` is null or 16 lowercase hex characters | 4,235,178 | 0 |
| db/contact.parquet | `aid` is null or 24 lowercase hex characters | 4,235,178 | 0 |
| db/contact.parquet | `uid_status` is never null | 4,235,178 | 0 |
| db/contact.parquet | `uid_reason` is never null | 4,235,178 | 0 |
| db/contact.parquet | `uid` is non-null exactly when `uid_status` is resolved | 4,235,178 | 0 |
| db/contact.parquet | every `uid` is in the officer lookup | 4,227,489 | 0 |
| db/contact.parquet | every non-null `aid` is a shift in db/assignment.parquet | 1,909,146 | 0 |
| db/contact.parquet | the linked shift has the event's `uid` | 1,909,146 | 0 |
| db/contact.parquet | the event time is inside the linkage window (1 h before the shift start to 3 h after its end) | 1,909,146 | 0 |
| db/contact.parquet | `aid` is non-null exactly when `aid_match_status` is matched_loose or matched_strict | 4,235,178 | 0 |
| db/contact.parquet | `aid_match_status` is one of ambiguous_assignment, matched_loose, matched_strict, missing_event_time, no_assignment_records, no_eligible_assignment or unresolved_uid | 4,235,178 | 0 |
| db/contact.parquet | `aid_match_status` is no_assignment_records exactly on the rows with a `uid` that has no eligible shift in db/assignment.parquet, among the rows that are no_assignment_records or no_eligible_assignment | 2,316,171 | 0 |
| db/contact.parquet | every no_eligible_assignment row has a `uid` with at least one eligible shift in db/assignment.parquet | 2,234,210 | 0 |
| db/contact.parquet | every ambiguous_assignment row has `aid_candidate_count` rows in db/tie.parquet for its `uid` and `dt` | 2,172 | 0 |
| db/contact.parquet | `strict` is true exactly on the matched_strict rows, false exactly on the matched_loose rows and null on the others | 4,235,178 | 0 |
| db/contact.parquet | `strict` is true exactly when the event time is inside the strict window of the linked shift (1 h before the shift start to 1 h after its end) | 1,909,146 | 0 |
| db/contact.parquet | `aid_candidate_count` is never null, and 1 exactly when `aid` is non-null | 4,235,178 | 0 |
| db/contact.parquet | `aid_candidate_count` is above 1 exactly on the ambiguous_assignment rows | 4,235,178 | 0 |
| db/contact.parquet | the linked shift is an eligible shift in db/assignment.parquet | 1,909,146 | 0 |
| db/contact.parquet | identifier `contact_id` is never null | 4,235,178 | 0 |
| db/contact.parquet | unique key (contact_id, role) holds | 4,235,178 | 0 |
| db/contact.parquet | no row with a non-null `uid` repeats another row in every column | 4,227,489 | 0 |
| db/contact.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 4,227,489 | 0 |
| contact stages | the raw stage has the importer's rows less the exact repeats removed | 4,235,178 | 0 |
| contact stages | row count is equal at the raw, keyed and event stages, net of the rows with a non-null `uid` that the keyed stage removed as exact repeats or collapsed as variants | 4,235,178 | 0 |
| db/contact.parquet | every row with `uid_reason` `later_hires_ruled_out` is dated, by `date`, on or after the first appointment date of its `uid` in private/officer.parquet | 9,397 | 0 |
| db/education.parquet | `uid` is null or 16 lowercase hex characters | 11,775 | 0 |
| db/education.parquet | `uid_status` is never null | 11,775 | 0 |
| db/education.parquet | `uid_reason` is never null | 11,775 | 0 |
| db/education.parquet | `uid` is non-null exactly when `uid_status` is resolved | 11,775 | 0 |
| db/education.parquet | every `uid` is in the officer lookup | 11,773 | 0 |
| db/education.parquet | unique key (uid, college, degree_type, major) holds among the rows with a non-null `uid` | 11,773 | 0 |
| education stages | row count is equal at the raw and keyed stages | 11,775 | 0 |
| db/stages/raw/force.parquet | identifier `force_id` is never null | 153,416 | 0 |
| db/stages/raw/force.parquet | no row repeats another row in every column | 153,416 | 0 |
| db/stages/keyed/force.parquet | `uid` is null or 16 lowercase hex characters | 84,584 | 0 |
| db/stages/keyed/force.parquet | `uid_status` is never null | 84,584 | 0 |
| db/stages/keyed/force.parquet | `uid_reason` is never null | 84,584 | 0 |
| db/stages/keyed/force.parquet | `uid` is non-null exactly when `uid_status` is resolved | 84,584 | 0 |
| db/stages/keyed/force.parquet | every `uid` is in the officer lookup | 84,371 | 0 |
| db/stages/keyed/force.parquet | identifier `force_id` is never null | 84,584 | 0 |
| db/stages/keyed/force.parquet | unique key (force_id, uid) holds among the rows with a non-null `uid` | 84,371 | 0 |
| db/stages/keyed/force.parquet | no row with a non-null `uid` repeats another row in every column | 84,371 | 0 |
| db/stages/keyed/force.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 84,371 | 0 |
| db/force.parquet | `uid` is null or 16 lowercase hex characters | 84,584 | 0 |
| db/force.parquet | `aid` is null or 24 lowercase hex characters | 84,584 | 0 |
| db/force.parquet | `uid_status` is never null | 84,584 | 0 |
| db/force.parquet | `uid_reason` is never null | 84,584 | 0 |
| db/force.parquet | `uid` is non-null exactly when `uid_status` is resolved | 84,584 | 0 |
| db/force.parquet | every `uid` is in the officer lookup | 84,371 | 0 |
| db/force.parquet | every non-null `aid` is a shift in db/assignment.parquet | 26,605 | 0 |
| db/force.parquet | the linked shift has the event's `uid` | 26,605 | 0 |
| db/force.parquet | the event time is inside the linkage window (1 h before the shift start to 3 h after its end) | 26,605 | 0 |
| db/force.parquet | `aid` is non-null exactly when `aid_match_status` is matched_loose or matched_strict | 84,584 | 0 |
| db/force.parquet | `aid_match_status` is one of ambiguous_assignment, matched_loose, matched_strict, missing_event_time, no_assignment_records, no_eligible_assignment or unresolved_uid | 84,584 | 0 |
| db/force.parquet | `aid_match_status` is no_assignment_records exactly on the rows with a `uid` that has no eligible shift in db/assignment.parquet, among the rows that are no_assignment_records or no_eligible_assignment | 57,713 | 0 |
| db/force.parquet | every no_eligible_assignment row has a `uid` with at least one eligible shift in db/assignment.parquet | 53,215 | 0 |
| db/force.parquet | every ambiguous_assignment row has `aid_candidate_count` rows in db/tie.parquet for its `uid` and `dt` | 53 | 0 |
| db/force.parquet | `strict` is true exactly on the matched_strict rows, false exactly on the matched_loose rows and null on the others | 84,584 | 0 |
| db/force.parquet | `strict` is true exactly when the event time is inside the strict window of the linked shift (1 h before the shift start to 1 h after its end) | 26,605 | 0 |
| db/force.parquet | `aid_candidate_count` is never null, and 1 exactly when `aid` is non-null | 84,584 | 0 |
| db/force.parquet | `aid_candidate_count` is above 1 exactly on the ambiguous_assignment rows | 84,584 | 0 |
| db/force.parquet | the linked shift is an eligible shift in db/assignment.parquet | 26,605 | 0 |
| db/force.parquet | identifier `force_id` is never null | 84,584 | 0 |
| db/force.parquet | unique key (force_id, uid) holds among the rows with a non-null `uid` | 84,371 | 0 |
| db/force.parquet | no row with a non-null `uid` repeats another row in every column | 84,371 | 0 |
| db/force.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 84,371 | 0 |
| force stages | the raw stage has the importer's rows less the exact repeats removed | 153,416 | 0 |
| force stages | row count is equal at the raw, keyed and event stages, net of the rows that the release rule superseded and the rows with a non-null `uid` that the keyed stage removed as exact repeats or collapsed as variants | 153,416 | 0 |
| db/stages/raw/force.parquet | `release` is one of `p583646`, `p461899`, `p456008` or `p046360` | 153,416 | 0 |
| db/stages/raw/force.parquet | (`force_id`, `release`) is unique | 153,416 | 0 |
| db/stages/raw/force.parquet | the rows of one `force_id` agree in `rd`, `cb`, `event`, `dt` and `beat`, null equal to null | 84,565 | 0 |
| db/stages/keyed/force.parquet | every `force_id` of db/stages/raw/force.parquet has a row | 84,565 | 0 |
| db/stages/keyed/force.parquet | a row with a null `uid` is the only row of its `force_id` | 213 | 0 |
| db/force.parquet | every `force_id` of db/stages/raw/force.parquet has a row | 84,565 | 0 |
| db/force.parquet | a row with a null `uid` is the only row of its `force_id` | 213 | 0 |
| db/force_action.parquet | unique key (force_id, person, resistance_type, action) holds | 636,639 | 0 |
| db/force_action.parquet | every `force_id` is in db/force.parquet | 636,639 | 0 |
| db/force_charge.parquet | unique key (force_id, statute, description) holds | 235,860 | 0 |
| db/force_charge.parquet | every `force_id` is in db/force.parquet | 235,860 | 0 |
| db/force_discharge.parquet | unique key (force_id, weapon_type, description, make, model, barrel_length, caliber, shots, reloaded, cartridges_reloaded, handgun_worn, handgun_drawn, reload_method, sight_used, protective_cover, distance, object_struck, position) holds | 10,525 | 0 |
| db/force_discharge.parquet | every `force_id` is in db/force.parquet | 10,525 | 0 |
| db/stages/raw/force_public.parquet | identifier `force_public_id` is never null | 63,212 | 0 |
| db/stages/raw/force_public.parquet | no row repeats another row in every column | 63,212 | 0 |
| db/stages/keyed/force_public.parquet | `uid` is null or 16 lowercase hex characters | 63,209 | 0 |
| db/stages/keyed/force_public.parquet | `uid_status` is never null | 63,209 | 0 |
| db/stages/keyed/force_public.parquet | `uid_reason` is never null | 63,209 | 0 |
| db/stages/keyed/force_public.parquet | `uid` is non-null exactly when `uid_status` is resolved | 63,209 | 0 |
| db/stages/keyed/force_public.parquet | every `uid` is in the officer lookup | 63,144 | 0 |
| db/stages/keyed/force_public.parquet | identifier `force_public_id` is never null | 63,209 | 0 |
| db/stages/keyed/force_public.parquet | unique key (force_public_id, uid) holds among the rows with a non-null `uid` | 63,144 | 0 |
| db/stages/keyed/force_public.parquet | no row with a non-null `uid` repeats another row in every column | 63,144 | 0 |
| db/stages/keyed/force_public.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` and `star` | 63,144 | 0 |
| db/force_public.parquet | `uid` is null or 16 lowercase hex characters | 63,209 | 0 |
| db/force_public.parquet | `aid` is null or 24 lowercase hex characters | 63,209 | 0 |
| db/force_public.parquet | `uid_status` is never null | 63,209 | 0 |
| db/force_public.parquet | `uid_reason` is never null | 63,209 | 0 |
| db/force_public.parquet | `uid` is non-null exactly when `uid_status` is resolved | 63,209 | 0 |
| db/force_public.parquet | every `uid` is in the officer lookup | 63,144 | 0 |
| db/force_public.parquet | every non-null `aid` is a shift in db/assignment.parquet | 58,095 | 0 |
| db/force_public.parquet | the linked shift has the event's `uid` | 58,095 | 0 |
| db/force_public.parquet | the event time is inside the linkage window (1 h before the shift start to 3 h after its end) | 58,095 | 0 |
| db/force_public.parquet | `aid` is non-null exactly when `aid_match_status` is matched_loose or matched_strict | 63,209 | 0 |
| db/force_public.parquet | `aid_match_status` is one of ambiguous_assignment, matched_loose, matched_strict, missing_event_time, no_assignment_records, no_eligible_assignment or unresolved_uid | 63,209 | 0 |
| db/force_public.parquet | `aid_match_status` is no_assignment_records exactly on the rows with a `uid` that has no eligible shift in db/assignment.parquet, among the rows that are no_assignment_records or no_eligible_assignment | 4,935 | 0 |
| db/force_public.parquet | every no_eligible_assignment row has a `uid` with at least one eligible shift in db/assignment.parquet | 4,477 | 0 |
| db/force_public.parquet | every ambiguous_assignment row has `aid_candidate_count` rows in db/tie.parquet for its `uid` and `dt` | 114 | 0 |
| db/force_public.parquet | `strict` is true exactly on the matched_strict rows, false exactly on the matched_loose rows and null on the others | 63,209 | 0 |
| db/force_public.parquet | `strict` is true exactly when the event time is inside the strict window of the linked shift (1 h before the shift start to 1 h after its end) | 58,095 | 0 |
| db/force_public.parquet | `aid_candidate_count` is never null, and 1 exactly when `aid` is non-null | 63,209 | 0 |
| db/force_public.parquet | `aid_candidate_count` is above 1 exactly on the ambiguous_assignment rows | 63,209 | 0 |
| db/force_public.parquet | the linked shift is an eligible shift in db/assignment.parquet | 58,095 | 0 |
| db/force_public.parquet | identifier `force_public_id` is never null | 63,209 | 0 |
| db/force_public.parquet | unique key (force_public_id, uid) holds among the rows with a non-null `uid` | 63,144 | 0 |
| db/force_public.parquet | no row with a non-null `uid` repeats another row in every column | 63,144 | 0 |
| db/force_public.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` and `star` | 63,144 | 0 |
| force_public stages | the raw stage has the importer's rows less the exact repeats removed | 63,212 | 0 |
| force_public stages | row count is equal at the raw, keyed and event stages, net of the rows with a non-null `uid` that the keyed stage removed as exact repeats or collapsed as variants | 63,212 | 0 |
| db/force_public.parquet | every row with `uid_reason` `birth_year_mismatch` has the appointment date of an alias of its `uid` in private/officer.parquet | 481 | 0 |
| db/force_public_force.parquet | unique key force_public_id holds | 23,809 | 0 |
| db/force_public_force.parquet | every `force_public_id` is in db/force_public.parquet | 23,809 | 0 |
| db/force_public_force.parquet | every `force_id` is in db/force.parquet | 23,809 | 0 |
| db/force_review.parquet | unique key (force_id, field, recommendation) holds | 4,927 | 0 |
| db/force_review.parquet | every `force_id` is in db/force.parquet | 4,927 | 0 |
| db/stages/raw/force_status.parquet | no row repeats another row in every column | 265,003 | 0 |
| db/force_status.parquet | `uid` is null or 16 lowercase hex characters | 264,892 | 0 |
| db/force_status.parquet | `uid_status` is never null | 264,892 | 0 |
| db/force_status.parquet | `uid_reason` is never null | 264,892 | 0 |
| db/force_status.parquet | `uid` is non-null exactly when `uid_status` is resolved | 264,892 | 0 |
| db/force_status.parquet | every `uid` is in the officer lookup | 264,232 | 0 |
| db/force_status.parquet | unique key (force_id, status, trr_status, dt, uid) holds among the rows with a non-null `uid` | 264,232 | 0 |
| db/force_status.parquet | no row with a non-null `uid` repeats another row in every column | 264,232 | 0 |
| db/force_status.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason`, `star` and `rank` | 264,232 | 0 |
| force_status stages | the raw stage has the importer's rows less the exact repeats removed | 265,003 | 0 |
| force_status stages | row count is equal at the raw and keyed stages, net of the rows with a non-null `uid` that the keyed stage removed as exact repeats or collapsed as variants | 265,003 | 0 |
| db/force_status.parquet | every `force_id` is in db/force.parquet | 264,892 | 0 |
| db/force_weapon.parquet | unique key (force_id, weapon_type, caliber, description) holds | 58,329 | 0 |
| db/force_weapon.parquet | every `force_id` is in db/force.parquet | 58,329 | 0 |
| db/military.parquet | `uid` is null or 16 lowercase hex characters | 406 | 0 |
| db/military.parquet | `uid_status` is never null | 406 | 0 |
| db/military.parquet | `uid_reason` is never null | 406 | 0 |
| db/military.parquet | `uid` is non-null exactly when `uid_status` is resolved | 406 | 0 |
| db/military.parquet | every `uid` is in the officer lookup | 406 | 0 |
| military stages | row count is equal at the raw and keyed stages | 406 | 0 |
| db/stages/raw/rank.parquet | no row repeats another row in every column | 39,458 | 0 |
| db/rank.parquet | `uid` is null or 16 lowercase hex characters | 39,458 | 0 |
| db/rank.parquet | `uid_status` is never null | 39,458 | 0 |
| db/rank.parquet | `uid_reason` is never null | 39,458 | 0 |
| db/rank.parquet | `uid` is non-null exactly when `uid_status` is resolved | 39,458 | 0 |
| db/rank.parquet | every `uid` is in the officer lookup | 38,942 | 0 |
| db/rank.parquet | unique key (uid, dt_start, rank_from, rank) holds among the rows with a non-null `uid` | 38,942 | 0 |
| db/rank.parquet | no row with a non-null `uid` repeats another row in every column | 38,942 | 0 |
| db/rank.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 38,942 | 0 |
| rank stages | the raw stage has the importer's rows less the exact repeats removed | 39,459 | 0 |
| rank stages | row count is equal at the raw and keyed stages, net of the rows with a non-null `uid` that the keyed stage removed as exact repeats or collapsed as variants | 39,458 | 0 |
| db/rank.parquet | `dt_end` is the day before the next later `dt_start` of a row with the row's `uid`, and null on the officer's last `dt_start` and on the rows without a `uid` or a `dt_start` | 39,458 | 0 |
| db/rank.parquet | every row with `uid_reason` `later_hires_ruled_out` is dated, by `dt_start`, on or after the first appointment date of its `uid` in private/officer.parquet | 600 | 0 |
| db/stages/keyed/star.parquet | `uid` is null or 16 lowercase hex characters | 148,872 | 0 |
| db/stages/keyed/star.parquet | `uid_status` is never null | 148,872 | 0 |
| db/stages/keyed/star.parquet | `uid_reason` is never null | 148,872 | 0 |
| db/stages/keyed/star.parquet | `uid` is non-null exactly when `uid_status` is resolved | 148,872 | 0 |
| db/stages/keyed/star.parquet | every `uid` is in the officer lookup | 148,853 | 0 |
| star stages | row count is equal at the raw and keyed stages | 148,872 | 0 |
| db/stages/raw/stop.parquet | identifier `stop_id` is never null | 2,780,570 | 0 |
| db/stages/raw/stop.parquet | unique key (stop_id, role) holds | 2,780,570 | 0 |
| db/stages/raw/stop.parquet | no row repeats another row in every column | 2,780,570 | 0 |
| db/stages/raw/stop.parquet | no two rows agree in every column other than `star` | 2,780,570 | 0 |
| db/stages/keyed/stop.parquet | `uid` is null or 16 lowercase hex characters | 2,780,570 | 0 |
| db/stages/keyed/stop.parquet | `uid_status` is never null | 2,780,570 | 0 |
| db/stages/keyed/stop.parquet | `uid_reason` is never null | 2,780,570 | 0 |
| db/stages/keyed/stop.parquet | `uid` is non-null exactly when `uid_status` is resolved | 2,780,570 | 0 |
| db/stages/keyed/stop.parquet | every `uid` is in the officer lookup | 1,725,702 | 0 |
| db/stages/keyed/stop.parquet | identifier `stop_id` is never null | 2,780,570 | 0 |
| db/stages/keyed/stop.parquet | unique key (stop_id, role) holds | 2,780,570 | 0 |
| db/stages/keyed/stop.parquet | no row with a non-null `uid` repeats another row in every column | 1,725,702 | 0 |
| db/stages/keyed/stop.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 1,725,702 | 0 |
| db/stop.parquet | `uid` is null or 16 lowercase hex characters | 2,780,570 | 0 |
| db/stop.parquet | `aid` is null or 24 lowercase hex characters | 2,780,570 | 0 |
| db/stop.parquet | `uid_status` is never null | 2,780,570 | 0 |
| db/stop.parquet | `uid_reason` is never null | 2,780,570 | 0 |
| db/stop.parquet | `uid` is non-null exactly when `uid_status` is resolved | 2,780,570 | 0 |
| db/stop.parquet | every `uid` is in the officer lookup | 2,769,322 | 0 |
| db/stop.parquet | every non-null `aid` is a shift in db/assignment.parquet | 2,506,373 | 0 |
| db/stop.parquet | the linked shift has the event's `uid` | 2,506,373 | 0 |
| db/stop.parquet | the event time is inside the linkage window (1 h before the shift start to 3 h after its end) | 2,506,373 | 0 |
| db/stop.parquet | `aid` is non-null exactly when `aid_match_status` is matched_loose or matched_strict | 2,780,570 | 0 |
| db/stop.parquet | `aid_match_status` is one of ambiguous_assignment, matched_loose, matched_strict, missing_event_time, no_assignment_records, no_eligible_assignment or unresolved_uid | 2,780,570 | 0 |
| db/stop.parquet | `aid_match_status` is no_assignment_records exactly on the rows with a `uid` that has no eligible shift in db/assignment.parquet, among the rows that are no_assignment_records or no_eligible_assignment | 257,699 | 0 |
| db/stop.parquet | every no_eligible_assignment row has a `uid` with at least one eligible shift in db/assignment.parquet | 255,625 | 0 |
| db/stop.parquet | every ambiguous_assignment row has `aid_candidate_count` rows in db/tie.parquet for its `uid` and `dt` | 5,250 | 0 |
| db/stop.parquet | `strict` is true exactly on the matched_strict rows, false exactly on the matched_loose rows and null on the others | 2,780,570 | 0 |
| db/stop.parquet | `strict` is true exactly when the event time is inside the strict window of the linked shift (1 h before the shift start to 1 h after its end) | 2,506,373 | 0 |
| db/stop.parquet | `aid_candidate_count` is never null, and 1 exactly when `aid` is non-null | 2,780,570 | 0 |
| db/stop.parquet | `aid_candidate_count` is above 1 exactly on the ambiguous_assignment rows | 2,780,570 | 0 |
| db/stop.parquet | the linked shift is an eligible shift in db/assignment.parquet | 2,506,373 | 0 |
| db/stop.parquet | identifier `stop_id` is never null | 2,780,570 | 0 |
| db/stop.parquet | unique key (stop_id, role) holds | 2,780,570 | 0 |
| db/stop.parquet | no row with a non-null `uid` repeats another row in every column | 2,769,322 | 0 |
| db/stop.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 2,769,322 | 0 |
| stop stages | the raw stage has the importer's rows less the exact repeats removed and the rows collapsed as `star` variants | 2,784,423 | 0 |
| stop stages | row count is equal at the raw, keyed and event stages, net of the rows with a non-null `uid` that the keyed stage removed as exact repeats or collapsed as variants | 2,780,570 | 0 |
| db/stages/raw/stop_report.parquet | identifier `stop_report_id` is never null | 168,752 | 0 |
| db/stages/raw/stop_report.parquet | unique key (stop_report_id, individual_report_number, role) holds | 168,752 | 0 |
| db/stages/raw/stop_report.parquet | no row repeats another row in every column | 168,752 | 0 |
| db/stages/keyed/stop_report.parquet | `uid` is null or 16 lowercase hex characters | 168,752 | 0 |
| db/stages/keyed/stop_report.parquet | `uid_status` is never null | 168,752 | 0 |
| db/stages/keyed/stop_report.parquet | `uid_reason` is never null | 168,752 | 0 |
| db/stages/keyed/stop_report.parquet | `uid` is non-null exactly when `uid_status` is resolved | 168,752 | 0 |
| db/stages/keyed/stop_report.parquet | every `uid` is in the officer lookup | 165,937 | 0 |
| db/stages/keyed/stop_report.parquet | identifier `stop_report_id` is never null | 168,752 | 0 |
| db/stages/keyed/stop_report.parquet | unique key (stop_report_id, individual_report_number, role) holds | 168,752 | 0 |
| db/stages/keyed/stop_report.parquet | no row with a non-null `uid` repeats another row in every column | 165,937 | 0 |
| db/stages/keyed/stop_report.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 165,937 | 0 |
| db/stop_report.parquet | `uid` is null or 16 lowercase hex characters | 168,752 | 0 |
| db/stop_report.parquet | `aid` is null or 24 lowercase hex characters | 168,752 | 0 |
| db/stop_report.parquet | `uid_status` is never null | 168,752 | 0 |
| db/stop_report.parquet | `uid_reason` is never null | 168,752 | 0 |
| db/stop_report.parquet | `uid` is non-null exactly when `uid_status` is resolved | 168,752 | 0 |
| db/stop_report.parquet | every `uid` is in the officer lookup | 165,937 | 0 |
| db/stop_report.parquet | every non-null `aid` is a shift in db/assignment.parquet | 152,669 | 0 |
| db/stop_report.parquet | the linked shift has the event's `uid` | 152,669 | 0 |
| db/stop_report.parquet | the event time is inside the linkage window (1 h before the shift start to 3 h after its end) | 152,669 | 0 |
| db/stop_report.parquet | `aid` is non-null exactly when `aid_match_status` is matched_loose or matched_strict | 168,752 | 0 |
| db/stop_report.parquet | `aid_match_status` is one of ambiguous_assignment, matched_loose, matched_strict, missing_event_time, no_assignment_records, no_eligible_assignment or unresolved_uid | 168,752 | 0 |
| db/stop_report.parquet | `aid_match_status` is no_assignment_records exactly on the rows with a `uid` that has no eligible shift in db/assignment.parquet, among the rows that are no_assignment_records or no_eligible_assignment | 13,038 | 0 |
| db/stop_report.parquet | every no_eligible_assignment row has a `uid` with at least one eligible shift in db/assignment.parquet | 13,018 | 0 |
| db/stop_report.parquet | every ambiguous_assignment row has `aid_candidate_count` rows in db/tie.parquet for its `uid` and `dt` | 230 | 0 |
| db/stop_report.parquet | `strict` is true exactly on the matched_strict rows, false exactly on the matched_loose rows and null on the others | 168,752 | 0 |
| db/stop_report.parquet | `strict` is true exactly when the event time is inside the strict window of the linked shift (1 h before the shift start to 1 h after its end) | 152,669 | 0 |
| db/stop_report.parquet | `aid_candidate_count` is never null, and 1 exactly when `aid` is non-null | 168,752 | 0 |
| db/stop_report.parquet | `aid_candidate_count` is above 1 exactly on the ambiguous_assignment rows | 168,752 | 0 |
| db/stop_report.parquet | the linked shift is an eligible shift in db/assignment.parquet | 152,669 | 0 |
| db/stop_report.parquet | identifier `stop_report_id` is never null | 168,752 | 0 |
| db/stop_report.parquet | unique key (stop_report_id, individual_report_number, role) holds | 168,752 | 0 |
| db/stop_report.parquet | no row with a non-null `uid` repeats another row in every column | 165,937 | 0 |
| db/stop_report.parquet | no two rows with a non-null `uid` agree in every column other than `uid_reason` | 165,937 | 0 |
| stop_report stages | the raw stage has the importer's rows less the exact repeats removed | 168,752 | 0 |
| stop_report stages | row count is equal at the raw, keyed and event stages, net of the rows with a non-null `uid` that the keyed stage removed as exact repeats or collapsed as variants | 168,752 | 0 |
| db/unit.parquet | `uid` is null or 16 lowercase hex characters | 127,743 | 0 |
| db/unit.parquet | `uid_status` is never null | 127,743 | 0 |
| db/unit.parquet | `uid_reason` is never null | 127,743 | 0 |
| db/unit.parquet | `uid` is non-null exactly when `uid_status` is resolved | 127,743 | 0 |
| db/unit.parquet | every `uid` is in the officer lookup | 127,349 | 0 |
| db/unit.parquet | unique key (uid, dt_start, dt_end, unit) holds among the rows with a non-null `uid` | 127,349 | 0 |
| unit stages | row count is equal at the raw and keyed stages | 127,743 | 0 |
| db/unit.parquet | `dt_end` is the day before the next later `dt_start` of a row with the row's `uid`, and null on the officer's last `dt_start` and on the rows without a `uid` or a `dt_start`, among the rows whose `release` is `p584936` | 11,756 | 0 |
| db/unit.parquet | every row with a `uid` and a `dt_start` that is not a change has a `dt_end` when its `uid` has a change, as the day before the first change closes an open window, the changes being the rows whose `release` is `p584936` | 15,429 | 0 |
| db/unit.parquet | no `dt_start` or `dt_end` is after 2016-10-12, the `as_of` of the release, but the `dt_end` of a row with a `uid` and a `dt_start`, the day before the first change of its `uid`, among the rows whose `release` is `p052262` | 115,987 | 0 |
| db/unit.parquet | every row with `uid_reason` `later_hires_ruled_out` is dated, by `dt_start`, on or after the first appointment date of its `uid` in private/officer.parquet | 194 | 0 |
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
| db/tie.parquet | `uid` is null or 16 lowercase hex characters | 21,398 | 0 |
| db/tie.parquet | `aid` is null or 24 lowercase hex characters | 21,398 | 0 |
| db/tie.parquet | every `uid` is in the officer lookup | 21,398 | 0 |
| db/tie.parquet | `aid` is null exactly when `uid` is null | 21,398 | 0 |
| db/tie.parquet | unique key (uid, dt, aid) holds | 21,398 | 0 |
| db/tie.parquet | `uid`, `dt` and `aid` are never null | 21,398 | 0 |
| db/tie.parquet | every (`uid`, `dt`) pair is the `uid` and `dt` of an ambiguous_assignment row in an event table | 10,669 | 0 |
| db/tie.parquet | every `aid` is an eligible shift in db/assignment.parquet with the row's `uid`, and `dt` is inside its linkage window (1 h before the shift start to 3 h after its end) | 21,398 | 0 |
| db/badge.parquet | `uid` is null or 16 lowercase hex characters | 89,569 | 0 |
| db/badge.parquet | every `uid` is in the officer lookup | 89,552 | 0 |
| db/badge.parquet | unique key (star, dt_start, uid, badge_source, dt_end) holds | 89,569 | 0 |
| db/badge.parquet | `star` is a whole number without leading zeros, never null | 89,569 | 0 |
| db/badge.parquet | `dt_start` and `as_of` are never null | 89,569 | 0 |
| db/badge.parquet | `dt_end` is null or on or after `dt_start` | 89,569 | 0 |
| db/badge.parquet | `dt_start` and `dt_end` are on or before `as_of` | 89,569 | 0 |
| db/badge.parquet | `badge_source` is one of `p596580_star`, `p540798`, `p596580_title`, `assignment` or `stop` | 89,569 | 0 |
| db/badge.parquet | `uid` is never null on observed rows | 37,919 | 0 |
| db/badge.parquet | `days` is at least 1 exactly on observed rows, which have no `star_type` | 89,569 | 0 |
| db/badge.parquet | `overlap` is true exactly when a row of another holder for the same star overlaps in time | 89,569 | 0 |
| db/badge.parquet | roster rows are the keyed star rows less those without a star or start date, with an end before the start, repeated in one release, or superseded by a higher-ranked release | 148,872 | 0 |
| db/badge.parquet | observed rows are the distinct (`uid`, `star`) pairs of each observed source's rows resolved by name with a star and a date | 37,919 | 0 |
| db/stages/keyed/arrest.parquet | `uid_reason` is `badge_date` exactly on the rows that the star + date rule resolves from the raw stage, with its `uid`, and `officer_aliases` where the keyed stage merges such a row with a row resolved by name | 4,821,794 | 0 |
| db/stages/keyed/arrest.parquet | on rows resolved by name, the star + date rule returns the name-key `uid` on at least 99.5% of the rows where it returns one officer (violations: disagreements beyond 0.5%) | 1,180,094 | 0 |
| db/stages/keyed/complaint_accused.parquet | `uid_reason` is `badge_date` exactly on the rows that the star + date rule resolves from the raw stage, with its `uid`, and `officer_aliases` where the keyed stage merges such a row with a row resolved by name | 148,063 | 0 |
| db/stages/keyed/complaint_accused.parquet | on rows resolved by name, the star + date rule returns the name-key `uid` on at least 99.5% of the rows where it returns one officer (violations: disagreements beyond 0.5%) | 84,123 | 0 |
| db/complaint_investigator.parquet | `uid_reason` is `badge_date` exactly on the rows that the star + date rule resolves from the raw stage, with its `uid`, and `officer_aliases` where the keyed stage merges such a row with a row resolved by name | 227,508 | 0 |
| db/complaint_investigator.parquet | on rows resolved by name, the star + date rule returns the name-key `uid` on at least 99.5% of the rows where it returns one officer (violations: disagreements beyond 0.5%) | 72,386 | 0 |
| db/stages/keyed/force_public.parquet | `uid_reason` is `badge_date` exactly on the rows that the star + date rule resolves from the raw stage, with its `uid`, and `officer_aliases` where the keyed stage merges such a row with a row resolved by name | 63,209 | 0 |
| db/stages/keyed/force_public.parquet | on rows resolved by name, the star + date rule returns the name-key `uid` on at least 99.5% of the rows where it returns one officer (violations: disagreements beyond 0.5%) | 61,334 | 0 |
| db/force_status.parquet | `uid_reason` is `badge_date` exactly on the rows that the star + date rule resolves from the raw stage, with its `uid`, and `officer_aliases` where the keyed stage merges such a row with a row resolved by name | 264,892 | 0 |
| db/force_status.parquet | on rows resolved by name, the star + date rule returns the name-key `uid` on at least 99.5% of the rows where it returns one officer (violations: disagreements beyond 0.5%) | 217,333 | 0 |
| db/rank.parquet | `uid_reason` is `badge_date` exactly on the rows that the star + date rule resolves from the raw stage, with its `uid`, and `officer_aliases` where the keyed stage merges such a row with a row resolved by name | 39,458 | 0 |
| db/rank.parquet | on rows resolved by name, the star + date rule returns the name-key `uid` on at least 99.5% of the rows where it returns one officer (violations: disagreements beyond 0.5%) | 14,428 | 0 |
| db/warrant.parquet | `uid_reason` is `badge_date` exactly on the rows that the star + date rule resolves from the raw stage, with its `uid`, and `officer_aliases` where the keyed stage merges such a row with a row resolved by name | 311,313 | 0 |
| db/warrant.parquet | on rows resolved by name, the star + date rule returns the name-key `uid` on at least 99.5% of the rows where it returns one officer (violations: disagreements beyond 0.5%) | 250,273 | 0 |
| db/stop_member.parquet | `uid` is null or 16 lowercase hex characters | 14,967 | 0 |
| db/stop_member.parquet | every `uid` is in the officer lookup | 14,551 | 0 |
| db/stop_member.parquet | identifier `member_id` is never null | 14,967 | 0 |
| db/stop_member.parquet | unique key member_id holds | 14,967 | 0 |
| private/stop_member.parquet | `uid` is null or 16 lowercase hex characters | 34,171 | 0 |
| private/stop_member.parquet | every `uid` is in the officer lookup | 33,755 | 0 |
| private/stop_member.parquet | identifier `member_id` is never null | 34,171 | 0 |
| private/stop_member.parquet | unique key (member_id, first_name, middle_initial, last_name, appointed, yob) holds | 34,171 | 0 |
| db/stop_member.parquet | `source` is null or one of `exact`, `arrest`, `unit` or `beat`, and `uid` is non-null exactly when `source` is | 14,967 | 0 |
| db/stop_member.parquet | `confidence` is `exact` for the exact source, `high` or `low` for the beat, `high` otherwise, null without a source | 14,967 | 0 |
| db/stop_member.parquet | every inferred member ID meets its source's rule (arrest: 3, 80%, 30%, unit: 5, 80%, 20% and beat: 2, 60%, 30%) | 2,621 | 0 |
| db/stop_member.parquet | `confidence` is `low` only for the beat source on fewer than 4 stop-days | 14,967 | 0 |
| db/stop_member.parquet | every inferred member ID has a row as the first or second officer | 2,621 | 0 |
| db/stop_member.parquet | every member ID of the raw stages of the sources with `members` is a row | 14,967 | 0 |
| db/stop_member.parquet | every row is a member ID of the raw stages of the sources with `members` | 14,967 | 0 |
| db/stages/keyed/stop.parquet and db/stop_member.parquet | every resolved keyed row of an exact member ID has the member ID's `uid` | 1,725,652 | 0 |
| db/stop.parquet and db/stop_report.parquet and db/stop_member.parquet | no row keeps `uid_reason` `anonymized_member` | 2,949,322 | 0 |
| db/stop.parquet and db/stop_report.parquet and db/stop_member.parquet | every row with a crosswalk `uid_reason` has the crosswalk's `uid` and reason for its member ID | 1,223,593 | 0 |
| private/stop_member.parquet | the rows' `member_id`, `uid`, `source` and `confidence` are those of db/stop_member.parquet | 34,171 | 0 |
| private/stop_member.parquet | each named row is an alias of its `uid` in private/officer.parquet, and each alias of a crosswalk `uid` is a row | 33,755 | 0 |
| db/officer.parquet | `uid` is null or 16 lowercase hex characters | 39,537 | 0 |
| db/officer.parquet | every `uid` is in the officer lookup | 39,537 | 0 |
| db/officer.parquet | unique key uid holds | 39,537 | 0 |
| db/officer.parquet | `uid` is never null | 39,537 | 0 |
| db/officer.parquet | the `uid` values are the distinct non-null `uid` values of private/officer.parquet | 39,537 | 0 |
| db/officer.parquet | every non-null `uid` of the other files under db/ is in db/officer.parquet | 136,246,440 | 0 |
| db/officer.parquet | no column holds officer names (`first_name`, `middle_initial` or `last_name`) | 7 | 0 |
| db/officer.parquet | `race_source` is `roster` or `assignment` exactly where `race` has a value | 39,537 | 0 |
| db/officer.parquet | `gender_source` is `roster` or `assignment` exactly where `gender` has a value | 39,537 | 0 |
| private/officer.parquet | `uid` is null or 16 lowercase hex characters | 83,929 | 0 |
| private/officer.parquet | `uid_status` is never null | 83,929 | 0 |
| private/officer.parquet | `uid_reason` is never null | 83,929 | 0 |
| private/officer.parquet | `uid` is non-null exactly when `uid_status` is resolved | 83,929 | 0 |
| private/officer.parquet | unique key (first_name, middle_initial, last_name, appointed, yob) holds | 83,929 | 0 |
| private/officer.parquet | `sources` lists at least one source, or else only labels | 83,929 | 0 |
| private/officer.parquet | `sources` names only sources in `proc/spec.R` and the labels `clear`, `derived` and `registry`, sorted and each once | 83,929 | 0 |
| private/officer.parquet | `uid_sources` names only sources in `proc/spec.R`, sorted and each once | 83,929 | 0 |
| private/officer.parquet | `uid_sources` is the union of the source names in `sources` over the aliases with the row's `uid`, or in the row's `sources` when `uid` is null | 83,929 | 0 |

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
| db/stages/raw/arrest.parquet | 4,821,970 | 1,081,222 | — | — | 0 | 4,999 | — |
| db/stages/keyed/arrest.parquet | 4,821,794 | 1,081,222 | 1,741 | — | 16 | 2 | 174 |
| db/arrest.parquet | 4,821,794 | 1,081,222 | 1,741 | 1,262,217 | 16 | — | — |
| db/stages/raw/assignment.parquet | 55,774,026 | 55,774,026 | — | — | 0 | — | — |
| db/stages/keyed/assignment.parquet | 55,774,026 | 55,774,026 | 312 | 312 | 0 | — | — |
| db/assignment.parquet | 55,740,314 | 55,740,002 | 312 | 312 | 0 | — | — |
| db/stages/raw/award.parquet | 114,027 | 114,027 | — | — | 0 | — | — |
| db/award.parquet | 114,027 | 114,027 | 4 | — | 0 | — | — |
| db/beat.parquet | 47,063 | — | — | — | 0 | — | — |
| db/complaint.parquet | 127,576 | 127,576 | — | — | 0 | 64,612 | 1,785 |
| db/stages/raw/complaint_accused.parquet | 148,063 | 148,063 | — | — | 0 | 0 | 31 |
| db/stages/keyed/complaint_accused.parquet | 148,063 | 148,063 | 39,816 | — | 0 | 0 | 0 |
| db/complaint_accused.parquet | 148,063 | 148,063 | 39,816 | 136,448 | 0 | — | — |
| db/complaint_allegation.parquet | 199,777 | — | — | — | 0 | 0 | 40 |
| db/complaint_civilian_witness.parquet | 21,999 | — | — | — | 1,697 | — | — |
| db/complaint_complainant.parquet | 73,332 | — | — | — | 539 | — | — |
| db/complaint_force.parquet | 6,113 | — | — | — | 0 | — | — |
| db/stages/raw/complaint_investigator.parquet | 227,510 | — | — | — | 0 | 3,121 | — |
| db/complaint_investigator.parquet | 227,508 | — | 108,224 | — | 15 | 0 | 2 |
| db/complaint_penalty.parquet | 97,293 | — | — | — | 0 | 0 | — |
| db/complaint_subject.parquet | 73,238 | — | — | — | 934 | — | — |
| db/stages/raw/complaint_witness.parquet | 26,108 | — | — | — | 0 | 2 | — |
| db/complaint_witness.parquet | 26,108 | — | 1,275 | — | 17 | 0 | 0 |
| db/stages/raw/contact.parquet | 4,235,178 | 2,257,157 | — | — | 0 | 0 | — |
| db/stages/keyed/contact.parquet | 4,235,178 | 2,257,157 | 7,689 | — | 0 | 0 | 0 |
| db/contact.parquet | 4,235,178 | 2,257,157 | 7,689 | 2,326,032 | 0 | — | — |
| db/stages/raw/education.parquet | 11,775 | — | — | — | 0 | — | — |
| db/education.parquet | 11,775 | — | 2 | — | 0 | — | — |
| db/stages/raw/force.parquet | 153,416 | 84,565 | — | — | 0 | 0 | — |
| db/stages/keyed/force.parquet | 84,584 | 84,565 | 213 | — | 0 | 0 | 0 |
| db/force.parquet | 84,584 | 84,565 | 213 | 57,979 | 0 | — | — |
| db/force_action.parquet | 636,639 | — | — | — | 0 | — | — |
| db/force_charge.parquet | 235,860 | — | — | — | 0 | — | — |
| db/force_discharge.parquet | 10,525 | — | — | — | 0 | — | — |
| db/stages/raw/force_public.parquet | 63,212 | 63,183 | — | — | 0 | 0 | — |
| db/stages/keyed/force_public.parquet | 63,209 | 63,183 | 65 | — | 0 | 0 | 3 |
| db/force_public.parquet | 63,209 | 63,183 | 65 | 5,114 | 0 | — | — |
| db/force_public_force.parquet | 23,809 | — | — | — | 0 | — | — |
| db/force_review.parquet | 4,927 | — | — | — | 0 | — | — |
| db/stages/raw/force_status.parquet | 265,003 | — | — | — | 0 | 0 | — |
| db/force_status.parquet | 264,892 | — | 660 | — | 0 | 0 | 111 |
| db/force_weapon.parquet | 58,329 | — | — | — | 0 | — | — |
| db/stages/raw/military.parquet | 406 | — | — | — | 0 | — | — |
| db/military.parquet | 406 | — | 0 | — | 0 | — | — |
| db/stages/raw/rank.parquet | 39,458 | — | — | — | 0 | 1 | — |
| db/rank.parquet | 39,458 | — | 516 | — | 84 | 0 | 0 |
| db/stages/raw/roster.parquet | 39,518 | — | — | — | 0 | — | — |
| db/stages/raw/star.parquet | 148,872 | — | — | — | 2 | — | — |
| db/stages/keyed/star.parquet | 148,872 | — | 19 | — | 2 | — | — |
| db/stages/raw/stop.parquet | 2,780,570 | 982,959 | — | — | 0 | 2,502 | 1,351 |
| db/stages/keyed/stop.parquet | 2,780,570 | 982,959 | 1,054,868 | — | 0 | 0 | 0 |
| db/stop.parquet | 2,780,570 | 982,959 | 11,248 | 274,197 | 0 | — | — |
| db/stages/raw/stop_report.parquet | 168,752 | 49,140 | — | — | 0 | 0 | — |
| db/stages/keyed/stop_report.parquet | 168,752 | 49,140 | 2,815 | — | 0 | 0 | 0 |
| db/stop_report.parquet | 168,752 | 49,140 | 2,815 | 16,083 | 0 | — | — |
| db/stages/raw/unit.parquet | 127,743 | — | — | — | 0 | — | — |
| db/unit.parquet | 127,743 | — | 394 | — | 19 | — | — |
| db/stages/raw/warrant.parquet | 312,178 | 21,045 | — | — | 0 | 3 | — |
| db/warrant.parquet | 311,313 | 21,045 | 21,046 | — | 0 | 0 | 865 |
| db/tie.parquet | 21,398 | — | 0 | 0 | 0 | — | — |
| db/badge.parquet | 89,569 | — | 17 | — | 0 | — | — |
| db/stop_member.parquet | 14,967 | 14,967 | 416 | — | 0 | — | — |
| private/stop_member.parquet | 34,171 | 14,967 | 416 | — | 0 | — | — |
| db/officer.parquet | 39,537 | — | 0 | — | 0 | — | — |
| private/officer.parquet | 83,929 | — | 663 | — | 0 | — | — |

## Officer sources

`sources` in the officer lookup lists the sources whose raw stage has each alias. An alias in
no source has a label instead: `clear` or `registry` when it is in the CLEAR witness file or
the UID registry, and otherwise `derived`, for the alias without a middle initial that the
lookup adds to each profile. `uid_sources` lists the sources that support the officer: the
source names in `sources` over the aliases of one `uid`, without labels. Officers count
distinct `uid` values, and their supporting sources are the sources in `uid_sources`.

| fact | count |
|---|---:|
| officers (distinct `uid`) | 39,537 |
| officers with 0 supporting sources | 1 |
| officers with 1 supporting source | 17,379 |
| officers with 2 supporting sources | 4,545 |
| officers with 3 supporting sources | 1,501 |
| officers with 4 supporting sources | 3,000 |
| officers with 5 supporting sources | 3,023 |
| officers with 6 supporting sources | 4,141 |
| officers with 7 supporting sources | 5,891 |
| officers with 8 supporting sources | 56 |
| officers in `assignment` or `roster` | 38,887 |
| officers in neither `assignment` nor `roster`, only in other sources | 649 |
| aliases | 83,929 |
| aliases in no source, labelled `clear` | 16 |
| aliases in no source, labelled `derived` | 31,430 |
| aliases in no source, labelled `registry` | 0 |

## Officer table

The officer table has one row per issued `uid` of the officer lookup and no names. `appointed`
and `yob` come from the aliases of the `uid` in the lookup, and the columns that a source
declares as `demographics` in `proc/spec.R` from the rows of its raw stage whose alias has the
`uid` in the lookup (`proc/officer_table.R`). Each column keeps the value on which the rows
with a value agree, and is null where they hold two or more values or none. An alias or row
without a value leaves the others' value standing. Where the source of the demographics gives
an officer no value of a column that another source declares in `fill_demographics`, the
column takes that source's value by the same rule, as released, and `<column>_source` names
the source of each value.

| fact | count |
|---|---:|
| officers (rows of db/officer.parquet) | 39,537 |
| officers without a `roster` row | 4,596 |
| `appointed`: null | 47 |
| `appointed`: officers whose aliases hold two or more values | 47 |
| `appointed`: officers with an alias without one | 0 |
| `yob`: null | 7 |
| `yob`: officers whose aliases hold two or more values | 7 |
| `yob`: officers with an alias without one | 12,006 |
| `race`: null | 4,516 |
| `race`: officers whose `roster` rows hold two or more values | 3,866 |
| `race`: officers with a `roster` row without one | 0 |
| `race`: officers without a `roster` value | 4,596 |
| `race`: officers without a `roster` value, filled from `assignment` | 3,946 |
| `race`: officers without a `roster` value, whose `assignment` rows hold two or more values | 0 |
| `race`: officers without a `roster` value, without a `assignment` row | 650 |
| `gender`: null | 653 |
| `gender`: officers whose `roster` rows hold two or more values | 3 |
| `gender`: officers with a `roster` row without one | 0 |
| `gender`: officers without a `roster` value | 4,596 |
| `gender`: officers without a `roster` value, filled from `assignment` | 3,946 |
| `gender`: officers without a `roster` value, whose `assignment` rows hold two or more values | 0 |
| `gender`: officers without a `roster` value, without a `assignment` row | 650 |

## Later hires

A source that declares `appointed_by` in `proc/spec.R` rules out later hires where its UID join
uses a key without the appointment date and year: a candidate whose officer was first appointed
after the row's date, by the earliest appointment date of the aliases of its `uid`, is left out,
and a row whose remaining candidates have one `uid`, none disputed, resolves to it with
`uid_reason` `later_hires_ruled_out` where it would otherwise be unresolved or resolved to
another officer and the star + date fallback, which comes first, leaves it unresolved
(`proc/uid.R`). A row whose candidates were all appointed after its date keeps
the outcome of all of them, so it can have a `uid` first appointed after its date.

| fact | value |
|---|---:|
| `complaint_accused`: rows that join on a key without the appointment date and year, dated by `incident_start` | 5,831 |
| `complaint_accused`: resolved by ruling out later hires (`later_hires_ruled_out`) | 16 |
| `complaint_accused`: rows with a `uid` first appointed after their date | 7 |
| `complaint_witness`: rows that join on a key without the appointment date and year, dated by the `complaint_date` of its record in `complaint` | 1,016 |
| `complaint_witness`: resolved by ruling out later hires (`later_hires_ruled_out`) | 11 |
| `complaint_witness`: rows with a `uid` first appointed after their date | 0 |
| `contact`: rows that join on a key without the appointment date and year, dated by `date` | 4,235,178 |
| `contact`: resolved by ruling out later hires (`later_hires_ruled_out`) | 9,397 |
| `contact`: rows with a `uid` first appointed after their date | 192 |
| `rank`: rows that join on a key without the appointment date and year, dated by `dt_start` | 39,458 |
| `rank`: resolved by ruling out later hires (`later_hires_ruled_out`) | 600 |
| `rank`: rows with a `uid` first appointed after their date | 169 |
| `unit`: rows that join on a key without the appointment date and year, dated by `dt_start` | 11,756 |
| `unit`: resolved by ruling out later hires (`later_hires_ruled_out`) | 194 |
| `unit`: rows with a `uid` first appointed after their date | 14 |

## Birth year fallback

A source that declares `yob_fallback` in `proc/spec.R` joins a row whose key of first name, last
name, appointment date and birth year finds no alias, and that the star + date fallback, which
comes first, leaves unresolved, again on the key without the birth year. Where that key's
aliases have one `uid` and none is disputed, the row resolves to it, with `uid_reason`
`birth_year_mismatch` (`proc/uid.R`).

| fact | value |
|---|---:|
| `force_public`: rows resolved without the birth year (`birth_year_mismatch`) | 481 |
| `force_public`: officers of those rows | 449 |

## Officer crosswalk

The officer crosswalk (`proc/member.R`) names the officer of each anonymized member ID of the
sources that declare `members` in `proc/spec.R`: by the exact join of the stop cards that
both releases hold, then by the cited arrests, the submitting unit and the submitting beat,
each by its least evidence, share and margin. The beat names a member ID at low confidence on
fewer than four stop-days when none of its cited arrests names that officer. A source's rows
take the crosswalk's `uid` with a `uid_reason` of `member_exact`, `member_arrest`, `member_unit`,
`member_beat`, `member_beat_low` or `member_unmatched`. Records count the distinct records of a
member ID's rows in each role. Coverage counts the first-officer rows of each source. The arrest
check counts the first- and second-officer rows after the last date of the named cards that
cite an arrest of the arrest table with a resolved officer, and those among them whose arrest
names the row's `uid`; the baseline gives each row the `uid` of the member ID half the list
further on. The appointment check counts the rows dated before the earliest appointment date of
the aliases of their `uid`, and the member IDs of those rows.

| fact | value |
|---|---:|
| `stop_member.parquet`: member IDs | 14,967 |
| `stop_member.parquet`: member IDs, arrest (high) | 1,064 |
| `stop_member.parquet`: member IDs, beat (high) | 898 |
| `stop_member.parquet`: member IDs, beat (low) | 105 |
| `stop_member.parquet`: member IDs, exact (exact) | 11,930 |
| `stop_member.parquet`: member IDs, unit (high) | 554 |
| `stop_member.parquet`: member IDs, unmatched | 416 |
| `stop_member.parquet`: records of the member IDs, arrest (high) | 117,040 |
| `stop_member.parquet`: records of the member IDs, beat (high) | 25,516 |
| `stop_member.parquet`: records of the member IDs, beat (low) | 855 |
| `stop_member.parquet`: records of the member IDs, exact (exact) | 2,743,673 |
| `stop_member.parquet`: records of the member IDs, unit (high) | 22,228 |
| `stop_member.parquet`: records of the member IDs, unmatched | 13,502 |
| `stop_member.parquet`: unmatched member IDs with a first- or second-officer row | 330 |
| `stop_member.parquet`: unmatched member IDs only in the supervisor role | 86 |
| `stop_member.parquet`: unmatched member IDs in no role (creators and modifiers alone) | 0 |
| `stop_member.parquet`: unmatched member IDs whose earlier name the beat check removed | 0 |
| `stop_member.parquet`: UIDs named by two or more member IDs | 0 |
| `stop_member.parquet`: beat check of the arrest member IDs: confirmed | 1,005 |
| `stop_member.parquet`: beat check of the arrest member IDs: undecided | 59 |
| `stop_member.parquet`: beat check of the beat member IDs: replaced | 3 |
| `stop_member.parquet`: beat check of the unit member IDs: confirmed | 521 |
| `stop_member.parquet`: beat check of the unit member IDs: undecided | 33 |
| `stop_member.parquet`: first-officer rows with a `uid`, stop, all | 980,962 of 982,959 (99.80%) |
| `stop_member.parquet`: first-officer rows with a `uid`, stop, after 2021-03-26 | 368,905 of 370,900 (99.46%) |
| `stop_member.parquet`: first-officer rows with a `uid`, stop 2016 | 108,853 of 108,854 (100.00%) |
| `stop_member.parquet`: first-officer rows with a `uid`, stop 2017 | 109,623 of 109,623 (100.00%) |
| `stop_member.parquet`: first-officer rows with a `uid`, stop 2018 | 132,546 of 132,547 (100.00%) |
| `stop_member.parquet`: first-officer rows with a `uid`, stop 2019 | 157,624 of 157,624 (100.00%) |
| `stop_member.parquet`: first-officer rows with a `uid`, stop 2020 | 86,171 of 86,171 (100.00%) |
| `stop_member.parquet`: first-officer rows with a `uid`, stop 2021 | 68,493 of 68,539 (99.93%) |
| `stop_member.parquet`: first-officer rows with a `uid`, stop 2022 | 68,839 of 68,888 (99.93%) |
| `stop_member.parquet`: first-officer rows with a `uid`, stop 2023 | 78,256 of 78,494 (99.70%) |
| `stop_member.parquet`: first-officer rows with a `uid`, stop 2024 | 82,252 of 82,684 (99.48%) |
| `stop_member.parquet`: first-officer rows with a `uid`, stop 2025 | 81,916 of 82,992 (98.70%) |
| `stop_member.parquet`: first-officer rows with a `uid`, stop 2026 | 6,389 of 6,543 (97.65%) |
| `stop_member.parquet`: first-officer rows with a `uid`, stop_report, all | 56,928 of 58,092 (98.00%) |
| `stop_member.parquet`: first-officer rows with a `uid`, stop_report, after 2021-03-26 | 56,928 of 58,092 (98.00%) |
| `stop_member.parquet`: first-officer rows with a `uid`, stop_report 2026 | 56,928 of 58,092 (98.00%) |
| `stop_member.parquet`: first-officer rows with a `uid` without the low tier, stop, all | 980,869 of 982,959 (99.79%) |
| `stop_member.parquet`: first-officer rows with a `uid` without the low tier, stop, after 2021-03-26 | 368,812 of 370,900 (99.44%) |
| `stop_member.parquet`: first-officer rows with a `uid` without the low tier, stop 2016 | 108,853 of 108,854 (100.00%) |
| `stop_member.parquet`: first-officer rows with a `uid` without the low tier, stop 2017 | 109,623 of 109,623 (100.00%) |
| `stop_member.parquet`: first-officer rows with a `uid` without the low tier, stop 2018 | 132,546 of 132,547 (100.00%) |
| `stop_member.parquet`: first-officer rows with a `uid` without the low tier, stop 2019 | 157,624 of 157,624 (100.00%) |
| `stop_member.parquet`: first-officer rows with a `uid` without the low tier, stop 2020 | 86,171 of 86,171 (100.00%) |
| `stop_member.parquet`: first-officer rows with a `uid` without the low tier, stop 2021 | 68,488 of 68,539 (99.93%) |
| `stop_member.parquet`: first-officer rows with a `uid` without the low tier, stop 2022 | 68,827 of 68,888 (99.91%) |
| `stop_member.parquet`: first-officer rows with a `uid` without the low tier, stop 2023 | 78,240 of 78,494 (99.68%) |
| `stop_member.parquet`: first-officer rows with a `uid` without the low tier, stop 2024 | 82,242 of 82,684 (99.47%) |
| `stop_member.parquet`: first-officer rows with a `uid` without the low tier, stop 2025 | 81,878 of 82,992 (98.66%) |
| `stop_member.parquet`: first-officer rows with a `uid` without the low tier, stop 2026 | 6,377 of 6,543 (97.46%) |
| `stop_member.parquet`: first-officer rows with a `uid` without the low tier, stop_report, all | 56,811 of 58,092 (97.79%) |
| `stop_member.parquet`: first-officer rows with a `uid` without the low tier, stop_report, after 2021-03-26 | 56,811 of 58,092 (97.79%) |
| `stop_member.parquet`: first-officer rows with a `uid` without the low tier, stop_report 2026 | 56,811 of 58,092 (97.79%) |
| `stop_member.parquet`: arrest check after 2021-03-26, `member_arrest`: rows whose cited arrest names their `uid` | 18,567 of 18,741 (99.07%) |
| `stop_member.parquet`: arrest check after 2021-03-26, `member_beat`: rows whose cited arrest names their `uid` | 3,440 of 3,567 (96.44%) |
| `stop_member.parquet`: arrest check after 2021-03-26, `member_exact`: rows whose cited arrest names their `uid` | 84,571 of 86,869 (97.35%) |
| `stop_member.parquet`: arrest check after 2021-03-26, `member_unit`: rows whose cited arrest names their `uid` | 2,611 of 2,692 (96.99%) |
| `stop_member.parquet`: arrest check after 2021-03-26, baseline (another member ID's `uid`) | 79 of 111,869 (0.07%) |
| `stop_member.parquet`: `member_arrest` rows dated before their officer's first appointment (member IDs) | 20 of 123,786 (5) |
| `stop_member.parquet`: `member_beat` rows dated before their officer's first appointment (member IDs) | 188 of 27,052 (4) |
| `stop_member.parquet`: `member_beat_low` rows dated before their officer's first appointment (member IDs) | 2 of 874 (1) |
| `stop_member.parquet`: `member_exact` rows dated before their officer's first appointment (member IDs) | 0 of 1,034,535 (0) |
| `stop_member.parquet`: `member_unit` rows dated before their officer's first appointment (member IDs) | 77 of 23,310 (4) |

## Releases

A source that declares `releases` in `proc/spec.R` has one row per record and release in its
raw stage. At the keyed stage its release rule (`proc/releases.R`) keeps one row per record
and `uid`, with the officer columns and the UID columns of the newest release that names the
`uid` and the other columns of the newest release of the record, and one row with a null
`uid` for a record that no release resolves. In the later stages, the release column gives
the release of the columns other than the officer columns.

| fact | value |
|---|---:|
| `force`: rows of db/stages/raw/force.parquet with `release` `p583646` | 10,141 |
| `force`: rows of db/stages/raw/force.parquet with `release` `p461899` | 497 |
| `force`: rows of db/stages/raw/force.parquet with `release` `p456008` | 75,759 |
| `force`: rows of db/stages/raw/force.parquet with `release` `p046360` | 67,019 |
| `force`: rows superseded by the release rule | 68,832 |
| `force`: rows of db/force.parquet with `release` `p583646` | 10,144 |
| `force`: rows of db/force.parquet with `release` `p461899` | 2 |
| `force`: rows of db/force.parquet with `release` `p456008` | 74,438 |
| `force`: rows of db/force.parquet with `release` `p046360` | 0 |
| `force`: `force_id` values with 1 row in db/force.parquet | 84,546 |
| `force`: `force_id` values with 2 rows in db/force.parquet | 19 |
| `force`: rows of db/force.parquet with a null `uid` | 213 |

## Changes

A source that declares `changes` in `proc/spec.R` has one row per released change of an
officer's value, from one value to another on one date. Its keyed stage ends the window of
each change with a `uid` on the day before the next later date of a change of that `uid`, so
the next window starts on the day after the end and the changes of one `uid` on one date
share their window, and leaves the officer's last date open (`proc/changes.R`). The previous
date of a change is the latest earlier date of a change of its `uid`. With `where`, the changes
are the rows it selects, the facts count them alone, and the other rows keep their released
end. With `close` as well, the first change of a `uid` closes its other rows with a date and
without an end, which then end the day before it. The first changes of a `uid` after its other
rows are its changes on its first date of a change, when one of its other rows is dated before
it.

| fact | value |
|---|---:|
| `rank`: rows with a `uid` | 38,942 |
| `rank`: rows with a `dt_end`: a later change of the `uid` ends the window | 14,620 |
| `rank`: rows with a `uid` and a `dt_start`, without a `dt_end`: the officer's last date | 24,322 |
| `rank`: rows that share their `uid` and `dt_start` with another row | 352 |
| `rank`: pairs of `uid` and `dt_start` with two or more rows | 171 |
| `rank`: changes after an earlier change of their `uid` | 14,635 |
| `rank`: of them, `rank_from` is a `rank` of the changes on the previous date | 14,168 |
| `rank`: of them, `rank_from` differs from every `rank` of the changes on the previous date | 114 |
| `rank`: of them, without a `rank_from` | 353 |
| `rank`: rows without a `rank` | 442 |
| `rank`: rows without a `rank_from` | 24,874 |
| `unit`: rows whose `release` is `p584936`: the changes | 11,756 |
| `unit`: rows with a `uid` | 11,447 |
| `unit`: rows with a `dt_end`: a later change of the `uid` ends the window | 4,060 |
| `unit`: rows with a `uid` and a `dt_start`, without a `dt_end`: the officer's last date | 7,387 |
| `unit`: rows that share their `uid` and `dt_start` with another row | 2 |
| `unit`: pairs of `uid` and `dt_start` with two or more rows | 1 |
| `unit`: changes after an earlier change of their `uid` | 4,059 |
| `unit`: of them, `unit_from` is a `unit` of the changes on the previous date | 4,059 |
| `unit`: of them, `unit_from` differs from every `unit` of the changes on the previous date | 0 |
| `unit`: of them, without a `unit_from` | 0 |
| `unit`: rows without a `unit` | 0 |
| `unit`: rows without a `unit_from` | 3,135 |
| `unit`: other rows with a `uid` and a `dt_start` | 113,805 |
| `unit`: of them, without a `dt_end` and followed by a later change of their `uid` | 0 |
| `unit`: first changes of a `uid` after its other rows: the changes on its first `dt_start` of a change | 4,274 |
| `unit`: of them, `unit_from` is a `unit` of the `uid`'s other rows on their latest `dt_start` before the change | 4,264 |
| `unit`: of them, `unit_from` differs from every such `unit` | 10 |
| `unit`: of them, without a `unit_from` | 0 |

## Intervals

A source that declares `intervals` in `proc/spec.R` has one row per released window of an
officer's value, from its first to its last day, kept as released: a window without an end is
open, and a window can end before it starts or share its start with another window of the
same officer. No start or end may be after the `as_of` date of the release, but an end that
the source's `changes` with `close` give an open window, the day before the first change of
its `uid`. The consecutive windows of one `uid` are its windows with a start in the order of
their start, their end, an open end last, and their value. With `where`, the windows are the
rows it selects, and the facts count them alone.

| fact | value |
|---|---:|
| `unit`: rows whose `release` is `p052262`: the windows | 115,987 |
| `unit`: rows with a `uid` | 115,902 |
| `unit`: rows without a `dt_start` | 2,103 |
| `unit`: rows without a `dt_end`: open windows | 27,727 |
| `unit`: rows with neither a `dt_start` nor a `dt_end` | 2,102 |
| `unit`: rows without a `unit` | 842 |
| `unit`: rows whose `dt_end` is before their `dt_start` | 6,860 |
| `unit`: of them, `dt_end` is the day before `dt_start` | 5,957 |
| `unit`: rows whose `dt_end` is their `dt_start` | 77 |
| `unit`: rows with a `uid` that share their `uid` and `dt_start` with another row | 13,211 |
| `unit`: pairs of `uid` and `dt_start` with two or more rows | 6,603 |
| `unit`: pairs of consecutive windows of one `uid`, by `dt_start` | 83,911 |
| `unit`: of them, the first has no `dt_end` | 331 |
| `unit`: of them, the next starts on the day after the first's `dt_end` | 80,397 |
| `unit`: of them, the next starts on the first's `dt_end` | 134 |
| `unit`: of them, the next starts before the first's `dt_end` | 914 |
| `unit`: of them, the next starts later than the day after the first's `dt_end` | 2,135 |
| `unit`: rows whose `dt_end` is the day before the first change of their `uid`: windows the change closes | 4,274 |
| `unit`: of them, `dt_end` is after 2016-10-12, the `as_of` | 4,274 |
| `unit`: `uid`s with a window that their first change closes | 4,273 |
| `unit`: of them, with two or more such windows | 1 |

## Importer counts

The importer of a source that declares `tally` in `proc/spec.R` counts, by release, the rows
it reads from its files, the rows it leaves out and the values it changes by rule, before any
rule that keeps the newest release of each record (`tally()` in `import/<name>.R`).

| fact | value |
|---|---:|
| `arrest`: p701162: rows read | 4,199,437 |
| `arrest`: p708085: rows read | 4,250,893 |
| `arrest`: p254353: rows read | 1,348,933 |
| `arrest`: p254353: rows left out: dated on or before 2021-10-26 23:55, which p701162 and p708085 supply | 151,070 |
| `arrest`: p254353: rows kept with a redacted officer (names, appointment date and star `REDACTED`) | 944 |
| `assignment`: p602033: rows read | 30,219,280 |
| `assignment`: p602033: rows left out: dated on or after 2020-01-01, which p254365 supplies | 4,334,582 |
| `assignment`: p254365: rows read | 31,790,544 |
| `assignment`: p254365: rows left out: civilian members (`Sworn` N) | 1,852,967 |
| `assignment`: p254365: rows left out: dated before 2020-01-01, which p602033 supplies | 0 |
| `assignment`: p254365: units written without their leading zeros, of the rows kept | 18,291,804 |
| `complaint`: clear: logs without a case row: a row, named by the accused file | 6 |
| `complaint`: clear: logs without a case row: a row, named only by the people files | 31,320 |
| `complaint`: clear: logs without a case row: no row, only rows with nothing but the log number | 136 |
| `complaint`: cms: logs without a case row: a row, named by the accused file | 0 |
| `complaint`: cms: logs without a case row: a row, named only by the people files | 0 |
| `complaint`: cms: logs without a case row: no row, only rows with nothing but the log number | 0 |
| `complaint_civilian_witness`: clear: rows read | 132,148 |
| `complaint_civilian_witness`: clear: rows left out: nothing but the log number | 111,161 |
| `complaint_civilian_witness`: cms: rows read | 3,970 |
| `complaint_civilian_witness`: cms: rows left out: nothing but the log number | 2,958 |
| `complaint_complainant`: clear: rows read | 127,183 |
| `complaint_complainant`: clear: rows left out: nothing but the log number | 57,791 |
| `complaint_complainant`: cms: rows read | 4,364 |
| `complaint_complainant`: cms: rows left out: nothing but the log number | 424 |
| `complaint_investigator`: clear: rows read | 219,540 |
| `complaint_investigator`: clear: rows left out: nothing but the log number | 0 |
| `complaint_investigator`: cms: rows read | 11,559 |
| `complaint_investigator`: cms: rows left out: nothing but the log number | 468 |
| `complaint_subject`: clear: rows read | 134,028 |
| `complaint_subject`: clear: rows left out: nothing but the log number | 63,733 |
| `complaint_subject`: cms: rows read | 4,029 |
| `complaint_subject`: cms: rows left out: nothing but the log number | 1,086 |
| `complaint_witness`: clear: rows read | 140,506 |
| `complaint_witness`: clear: rows left out: nothing but the log number | 115,414 |
| `complaint_witness`: cms: rows read | 4,226 |
| `complaint_witness`: cms: rows left out: nothing but the log number | 3,208 |
| `force_discharge`: p583646: rows read | 573 |
| `force_discharge`: p583646: rows left out: report in no report file | 0 |
| `force_discharge`: p583646: free-text values set to null: a line break | 0 |
| `force_discharge`: p461899: rows read | 0 |
| `force_discharge`: p461899: rows left out: report in no report file | 0 |
| `force_discharge`: p461899: free-text values set to null: a line break | 0 |
| `force_discharge`: p456008: rows read | 9,954 |
| `force_discharge`: p456008: rows left out: report in no report file | 0 |
| `force_discharge`: p456008: free-text values set to null: a line break | 0 |
| `force_discharge`: p046360: rows read | 9,209 |
| `force_discharge`: p046360: rows left out: report in no report file | 0 |
| `force_discharge`: p046360: free-text values set to null: a line break | 0 |
| `force_discharge`: p456008: rows that take the description of p046360 | 52 |
| `force_public`: rows read | 63,212 |
| `force_public`: rows with the subject masked (`J` in a masked column, `subject_masked`) | 6,563 |
| `force_public`: `J` set to null in `event` | 6,563 |
| `force_public`: `J` set to null in `rd` | 6,563 |
| `force_public`: `J` set to null in `civilian_gender` | 6,536 |
| `force_public`: `J` set to null in `civilian_race` | 6,548 |
| `force_public`: `J` set to null in `civilian_yob` | 6,563 |
| `force_public`: `J` set to null in `civilian_height` | 6,394 |
| `force_public`: `J` set to null in `civilian_weight` | 6,374 |
| `force_public`: `J` set to null in `civilian_zip` | 5,256 |
| `force_public`: `J` set to null in `civilian_condition_new_trr` | 4,567 |
| `force_public`: `J` set to null in `civilian_actions` | 6,547 |
| `force_public`: `J` set to null in `activity_type_new_trr` | 6,563 |
| `force_public_force`: public reports linked by number and time (`id`) | 13,839 |
| `force_public_force`: public reports whose number is a force report's without a row at its time | 0 |
| `force_public_force`: public reports linked by RD, date and officer (`incident`) | 9,970 |
| `force_public_force`: `incident` links of the first round | 9,927 |
| `force_public_force`: `incident` links of the later rounds | 43 |
| `force_public_force`: public reports with an agreeing pair left unlinked | 139 |
| `force_public_force`: force reports with an agreeing pair left unlinked | 135 |
| `force_review`: p583646: rows read | 10,141 |
| `force_review`: p583646: rows left out: report in no report file | 0 |
| `force_status`: p583646: rows read | 41,430 |
| `force_status`: p583646: rows left out: report in no report file | 0 |
| `force_status`: p583646: rows with a redacted member | 648 |
| `force_status`: p461899: rows read | 0 |
| `force_status`: p461899: rows left out: report in no report file | 0 |
| `force_status`: p461899: rows with a redacted member | 0 |
| `force_status`: p456008: rows read | 223,657 |
| `force_status`: p456008: rows left out: report in no report file | 85 |
| `force_status`: p456008: rows with a redacted member | 0 |
| `force_status`: p046360: rows read | 201,401 |
| `force_status`: p046360: rows left out: report in no report file | 76 |
| `force_status`: p046360: rows with a redacted member | 0 |
| `force_weapon`: p583646: rows read | 7,060 |
| `force_weapon`: p583646: rows left out: report in no report file | 0 |
| `force_weapon`: p583646: descriptions set to null: a line break | 0 |
| `force_weapon`: p461899: rows read | 0 |
| `force_weapon`: p461899: rows left out: report in no report file | 0 |
| `force_weapon`: p461899: descriptions set to null: a line break | 0 |
| `force_weapon`: p456008: rows read | 53,106 |
| `force_weapon`: p456008: rows left out: report in no report file | 1 |
| `force_weapon`: p456008: descriptions set to null: a line break | 2 |
| `force_weapon`: p046360: rows read | 48,389 |
| `force_weapon`: p046360: rows left out: report in no report file | 1 |
| `force_weapon`: p046360: descriptions set to null: a line break | 2 |
| `stop`: p646845: rows read | 613,293 |
| `stop`: public: cards read | 982,925 |
| `stop`: public: cards left out: held by p646845 | 611,907 |
| `stop`: public: cards kept, dated on or before 2021-03-26 23:59, the last p646845 time | 118 |
| `stop`: public: cards kept, dated after 2021-03-26 23:59 | 370,900 |
| `stop`: public: member IDs of the cards left out whose role has no p646845 officer row | 143 |
| `stop`: p646845: officer rows without a member ID in the public files | 50 |
| `stop`: public: event numbers in scientific notation, set to null | 0 |
| `stop`: public: `district` codes given their leading zeros | 2 |
| `stop`: public: `sector` codes given their leading zeros | 2 |
| `stop`: public: `beat` codes given their leading zeros | 2 |
| `stop`: public: `residence_district` codes given their leading zeros | 6 |
| `stop`: public: `residence_sector` codes given their leading zeros | 6 |
| `stop`: public: `bus_district` codes given their leading zeros | 0 |
| `stop`: public: `bus_sector` codes given their leading zeros | 0 |
| `stop`: public: `bus_beat` codes given their leading zeros | 0 |
| `stop`: public: `unit` codes given their leading zeros | 3 |
| `stop`: public: `submitting_unit` codes given their leading zeros | 3 |
| `stop`: public: `submitting_beat` codes given their leading zeros | 1 |
| `stop`: public: `location` codes given their leading zeros | 2 |
| `stop`: public: `dispersal_time` codes given their leading zeros | 0 |
| `stop`: public: `civilian_facial_hair` codes given their leading zeros | 30 |
| `stop_report`: rows read | 58,092 |
| `stop_report`: reports read | 49,140 |
| `stop_report`: rows without an individual report number (dispersal reports) | 570 |
| `stop_report`: rows with `J` in a masked column, kept as released | 4,206 |
| `stop_report`: submitting beats given their leading zero | 22,023 |
| `stop_report`: rows without a `first` member ID, which have no row | 0 |
| `stop_report`: rows without a `second` member ID, which have no row | 5,487 |
| `stop_report`: rows without a `supervisor` member ID, which have no row | 37 |
| `unit`: p052262: rows read | 115,987 |
| `unit`: p584936: rows read | 117,796 |
| `unit`: p584936: rows left out: dated before 1930, a placeholder date | 677 |
| `unit`: p584936: rows left out: dated from 1930 to 2016-10-12, the query date of p052262 | 105,362 |
| `unit`: p584936: rows left out: dated after 2020-06-25, the as-of date | 1 |
| `unit`: p584936: rows left out: without a date | 0 |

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
| rows from `assignment` | 24,966 |
| rows from `stop` | 12,953 |
| keyed star rows | 148,872 |
| roster rows left out: no star or no start date | 2 |
| roster rows left out: end before start | 131 |
| roster rows left out: repeated in one release | 3 |
| roster rows left out: superseded by a higher-ranked release | 97,086 |
| rows without a `uid` (an unknown holder) | 17 |
| rows with `overlap` | 2,608 |
| star-days held by two or more holders | 360,544 |
| `arrest`: rows the name key leaves unresolved, with a star and a date | 36 |
| `arrest`: resolved by star and date (`badge_date`) | 0 |
| `arrest`: left unresolved: two or more holders | 0 |
| `arrest`: left unresolved: a holder without a `uid` | 0 |
| `arrest`: left unresolved: no holder | 36 |
| `arrest`: left unresolved: no holder with the row's last name | 0 |
| `arrest`: left unresolved: holder not among the name-key candidates | 0 |
| `arrest`: rows resolved by name, with a star and a date | 1,191,117 |
| `arrest`: the rule returns one officer (coverage) | 1,180,094 (99.07%) |
| `arrest`: that officer is the name-key `uid` (precision) | 1,179,861 (99.98%) |
| `arrest`: least precision (`floor` in `proc/spec.R`) | 99.50% |
| `complaint_accused`: rows the name key leaves unresolved, with a star and a date | 17,266 |
| `complaint_accused`: resolved by star and date (`badge_date`) | 15,992 |
| `complaint_accused`: left unresolved: two or more holders | 28 |
| `complaint_accused`: left unresolved: a holder without a `uid` | 0 |
| `complaint_accused`: left unresolved: no holder | 784 |
| `complaint_accused`: left unresolved: no holder with the row's last name | 462 |
| `complaint_accused`: left unresolved: holder not among the name-key candidates | 0 |
| `complaint_accused`: rows resolved by name, with a star and a date | 89,772 |
| `complaint_accused`: the rule returns one officer (coverage) | 84,123 (93.71%) |
| `complaint_accused`: that officer is the name-key `uid` (precision) | 84,084 (99.95%) |
| `complaint_accused`: least precision (`floor` in `proc/spec.R`) | 99.50% |
| `complaint_investigator`: rows the name key leaves unresolved, with a star and a date | 97,228 |
| `complaint_investigator`: resolved by star and date (`badge_date`) | 43,941 |
| `complaint_investigator`: left unresolved: two or more holders | 0 |
| `complaint_investigator`: left unresolved: a holder without a `uid` | 0 |
| `complaint_investigator`: left unresolved: no holder | 33,360 |
| `complaint_investigator`: left unresolved: no holder with the row's last name | 19,927 |
| `complaint_investigator`: left unresolved: holder not among the name-key candidates | 0 |
| `complaint_investigator`: rows resolved by name, with a star and a date | 74,699 |
| `complaint_investigator`: the rule returns one officer (coverage) | 72,386 (96.90%) |
| `complaint_investigator`: that officer is the name-key `uid` (precision) | 72,386 (100.00%) |
| `complaint_investigator`: least precision (`floor` in `proc/spec.R`) | 99.50% |
| `force_public`: rows the name key leaves unresolved, with a star and a date | 519 |
| `force_public`: resolved by star and date (`badge_date`) | 31 |
| `force_public`: left unresolved: two or more holders | 0 |
| `force_public`: left unresolved: a holder without a `uid` | 0 |
| `force_public`: left unresolved: no holder | 1 |
| `force_public`: left unresolved: no holder with the row's last name | 487 |
| `force_public`: left unresolved: holder not among the name-key candidates | 0 |
| `force_public`: rows resolved by name, with a star and a date | 62,214 |
| `force_public`: the rule returns one officer (coverage) | 61,334 (98.59%) |
| `force_public`: that officer is the name-key `uid` (precision) | 61,175 (99.74%) |
| `force_public`: least precision (`floor` in `proc/spec.R`) | 99.50% |
| `force_status`: rows the name key leaves unresolved, with a star and a date | 302 |
| `force_status`: resolved by star and date (`badge_date`) | 302 |
| `force_status`: left unresolved: two or more holders | 0 |
| `force_status`: left unresolved: a holder without a `uid` | 0 |
| `force_status`: left unresolved: no holder | 0 |
| `force_status`: left unresolved: no holder with the row's last name | 0 |
| `force_status`: left unresolved: holder not among the name-key candidates | 0 |
| `force_status`: rows resolved by name, with a star and a date | 222,267 |
| `force_status`: the rule returns one officer (coverage) | 217,333 (97.78%) |
| `force_status`: that officer is the name-key `uid` (precision) | 217,331 (100.00%) |
| `force_status`: least precision (`floor` in `proc/spec.R`) | 99.50% |
| `rank`: rows the name key leaves unresolved, with a star and a date | 713 |
| `rank`: resolved by star and date (`badge_date`) | 696 |
| `rank`: left unresolved: two or more holders | 17 |
| `rank`: left unresolved: a holder without a `uid` | 0 |
| `rank`: left unresolved: no holder | 0 |
| `rank`: left unresolved: no holder with the row's last name | 0 |
| `rank`: left unresolved: holder not among the name-key candidates | 0 |
| `rank`: rows resolved by name, with a star and a date | 14,438 |
| `rank`: the rule returns one officer (coverage) | 14,428 (99.93%) |
| `rank`: that officer is the name-key `uid` (precision) | 14,428 (100.00%) |
| `rank`: least precision (`floor` in `proc/spec.R`) | 99.50% |
| `warrant`: rows the name key leaves unresolved, with a star and a date | 0 |
| `warrant`: resolved by star and date (`badge_date`) | 0 |
| `warrant`: left unresolved: two or more holders | 0 |
| `warrant`: left unresolved: a holder without a `uid` | 0 |
| `warrant`: left unresolved: no holder | 0 |
| `warrant`: left unresolved: no holder with the row's last name | 0 |
| `warrant`: left unresolved: holder not among the name-key candidates | 0 |
| `warrant`: rows resolved by name, with a star and a date | 290,987 |
| `warrant`: the rule returns one officer (coverage) | 250,273 (86.01%) |
| `warrant`: that officer is the name-key `uid` (precision) | 250,257 (99.99%) |
| `warrant`: least precision (`floor` in `proc/spec.R`) | 99.50% |
