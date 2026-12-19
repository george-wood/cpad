'.__module__.'

#' The public use-of-force reports, one row per report and officer.
#'
#' CPD publishes the tactical response reports (TRRs) of 2015 on in two CSVs
#' on the Use of Force Dashboard page of chicagopolice.org, downloaded by hand
#' on 2026-12-18 (raw/trr/public/SOURCE.md): `TRRs_2015_2025.csv` and
#' `TRRs_2026_Jan_Oct.csv`, with one 141-column header. Each row is a report
#' and the member who wrote it. `REPORTNO` (`force_public_id`) is a whole
#' number for the incidents through 2017-10-16, the `force_id` of the older
#' releases, and `YYYY-NNNNN` after, so it is read as text, as released. A
#' report can have two rows, of two members or of one member with two stars.
#'
#' - A column that corresponds to a column of `db/force.parquet` takes its
#'   name and type (`columns()`). The other columns take a snake_case name,
#'   and the release's `OldTRR` and `NewTRR` suffixes, which mark the two
#'   versions of the form, stay as `_old_trr` and `_new_trr`. The member's PTB
#'   number (`MEMBER_PTB_NO`) is not read.
#' - Every text column outside the officer's names loses its leading and
#'   trailing whitespace, and a value with nothing left is null, as in the
#'   force tables (`force_files$trimmed()`).
#' - The release writes `J` in place of the RD and event numbers, the
#'   subject's sex, race, birth year, height, weight and zip code, the
#'   subject's condition and actions and the type of activity on some rows
#'   (`masked`). On those rows the CB number and the subject's other fields
#'   are blank. The release does not say what `J` means. `J` is not a value
#'   of these columns: it is null, and `subject_masked` is true on the rows
#'   where the release writes it.
#' - A boolean is true for `Y` or `Yes` and false for `N` or `No`
#'   (`force_files$true_tokens`), and null when blank. The build stops on any
#'   other value.
#' - The unit loses its leading zeros, as the other tables write units
#'   (`unpadded()`). The other values are as released: the race codes, titles
#'   and the beats with their leading zeros, and the subject actions and the
#'   member responses as lists joined by a comma and a space, in one column
#'   each.
#' - The incident time (`dt`), the appointment date and the whole numbers
#'   are parsed, and the build stops on a value that does not parse. The
#'   number of weapons discharged is in `NUM_OF_WEAP_DISCHARGED_OLD_TRR` on
#'   reports of the old form and in `WEAPON_DISCHRG_COUNT_NEW_TRR` on reports
#'   of the new one. They are one column, `weapons_discharged`, as in the force
#'   table, and the build stops on a row that fills both (`discharged`).

box::use(
  polars[pl],
  proc/force_files[trimmed, true_tokens],
  proc/utility[data_files, scan_columns]
)

#' Path to data
#' @export
path <- function() list(public = data_files("trr/public", "^TRRs_[0-9]{4}_.+[.]csv$"))

#' Raw columns of the files, with the names they take. A column that
#' corresponds to a column of `db/force.parquet` takes its name.
#' @export
columns <- function() {
  list(public = c(
    REPORTNO = "force_public_id",
    INCIDENTDATETIME = "dt",
    STREETNO = "block",
    DIR = "street_direction",
    STREETNAME = "street",
    CITY = "city",
    STATE = "state",
    ZIPCODE = "zip",
    LOCATIONCODE = "location",
    BEAT = "beat",
    WARD = "ward",
    COMMUNITY = "community",
    VIDEO_BWC_I = "body_camera",
    VIDEO_IN_CAR_I = "car_camera",
    VIDEO_OTHER_I = "other_video",
    ASSIGNMENT_TYPE = "assignment_type",
    EventNo = "event",
    RDNo = "rd",
    `CoordMultArrest(CMA)Inc` = "cma_incident",
    CMANumber = "cma_number",
    InvolvementCMAIncident = "cma_involvement",
    SUBJECT_CB_NO = "cb",
    IUCR_CODE = "iucr",
    INDOOR_OR_OUTDOOR = "outdoor",
    LIGHTING_CONDITION = "lighting_condition",
    WEATHER_CONDITION = "weather_condition",
    MEM_WAS_ALONE_PARTNER = "alone_or_partner",
    ASSISTING_UNIT_ON_SCENE = "assisting_unit_on_scene",
    PATROL_TYPE = "patrol_type",
    INVOLVED_PURSUIT = "pursuit",
    MEMBERPOSITION = "rank",
    MemberLastName = "last_name",
    MemberFirstName = "first_name",
    UNIT = "assigned_unit",
    MEMBER_WATCH = "watch",
    STAR_AT_INCIDENT = "star",
    CURRENT_STAR = "current_star",
    CURRENT_BEAT = "current_beat",
    MEMBERSEX = "gender",
    MEMBERRACE = "race",
    MEMBER_BIRTH_YEAR = "yob",
    MEMBERHEIGHT = "height",
    MEMBERWEIGHT = "weight",
    APPOINTED_DATE = "appointed",
    MEMBER_ASSIGNED_BEAT = "assigned_beat",
    MEMBER_ON_DUTY = "duty_status",
    MEMBER_IN_UNIFORM = "in_uniform",
    MEMBER_INJURED = "officer_injured",
    MEMBER_INJURY = "officer_injury",
    SUBJSEX = "civilian_gender",
    SUB_RACE = "civilian_race",
    SUB_BIRTHYEAR = "civilian_yob",
    SUB_HEIGHT = "civilian_height",
    SUB_WEIGHT = "civilian_weight",
    SUB_ZIPCODE = "civilian_zip",
    SUBJECT_IN_CUSTODY_OLD_TRR = "civilian_in_custody_old_trr",
    SUBJECT_CONDITION_NEW_TRR = "civilian_condition_new_trr",
    SUBJECT_APPARENT_NORMAL = "civilian_apparently_normal",
    SUBJECT_INJURED = "civilian_injured",
    SUBJECT_ALLEGED_INJURY = "civilian_alleged_injury",
    SUBJECT_UNDER_INFLUENCE = "civilian_under_influence",
    SubjectMedTreatmentNewTRR = "civilian_medical_treatment_new_trr",
    SubjectInjMemUofFOldTRR = "civilian_injury_old_trr",
    SubjectInjMemUofFNewTRR = "civilian_injury_new_trr",
    SubjActDoesNotApplyNewTRR = "civilian_actions_do_not_apply_new_trr",
    SubjActUnknownNewTRR = "civilian_actions_unknown_new_trr",
    SubjectActions = "civilian_actions",
    SUBJECT_REFUSE_MEDICAL_AID = "civilian_refused_medical_aid",
    SUBJECT_HOSPITALIZED = "civilian_hospitalized",
    SUBJECT_ARMED = "civilian_armed",
    SUBJECTARMEDWITH = "civilian_armed_with",
    WEAPON_PERCEIVED_AS = "weapon_perceived_as",
    SUBJECT_WEAPON_USE = "civilian_weapon_use",
    SubjectWeapon = "civilian_weapon",
    SUBDRUGRELATED = "drug_related",
    SUBGANGRELATED = "gang_related",
    `Assault-BattAgainstPO` = "assault_battery_against_officer",
    OfficerRespControlTactics = "officer_responses",
    TypeActivityNewTRR = "activity_type_new_trr",
    `MemForceResp-DoesNotApply` = "officer_responses_do_not_apply",
    `MemForceResp-Unknown` = "officer_responses_unknown",
    ReasonForResponseNewTRR = "response_reason_new_trr",
    ForceMitigationEffortsNewTRR = "mitigation_efforts_new_trr",
    ControlTacticsNewTRR = "control_tactics_new_trr",
    ResponseWithoutWeaponsNewTRR = "response_without_weapons_new_trr",
    ResponseWithWeaponNewTRR = "response_with_weapon_new_trr",
    ForceWhileHandcuffedNewTRR = "force_while_handcuffed_new_trr",
    DW_AMBUSH_NO_WARNING = "dw_ambush_no_warning",
    DW_TRAFFIC_STOP_PURSUIT = "dw_traffic_stop_pursuit",
    DW_INVESTIGATE_SUSPICIOUS = "dw_investigate_suspicious",
    DW_DISTURBANCE_DOMESTIC = "dw_disturbance_domestic",
    DW_DISTURBANCE_MENTAL_PATIENT = "dw_disturbance_mental_patient",
    DW_DISTURBANCE_RIOT_MOB = "dw_disturbance_riot_mob",
    DW_DISTURBANCE_OTHER = "dw_disturbance_other",
    DW_MAN_WITH_GUN = "dw_man_with_gun",
    WEAPONDISCHRGDOESNOTAPPLY = "weapon_discharge_does_not_apply",
    WEAPON_DISCHRG_COUNT_NEW_TRR = "weapons_discharged_new_trr",
    NUM_OF_WEAP_DISCHARGED_OLD_TRR = "weapons_discharged_old_trr",
    WEAPONTYPENEWTRR = "weapon_type_new_trr",
    SUBJ_VEH_WEAPON_NEW_TRR = "civilian_vehicle_weapon_new_trr",
    WEAPCONTRIBUTE_SUBINJRY = "weapon_contributed_to_civilian_injury",
    WEAPON_DISCHRG_SELFINJUR_MEM_I = "discharge_self_injury_officer",
    WEAPON_DISCHRG_SELFINJUR_SUB_I = "discharge_self_injury_civilian",
    ACCIDENTAL_DISCHARGE = "accidental_discharge",
    DISCHARGE_TO_DESTRUCT_ANIMAL = "discharge_to_destroy_animal",
    OBJSTRCK_DISCH_MEMWEAP_NEW_TRR = "object_struck_new_trr",
    TASER_DISCHARGE_I = "taser_discharge",
    TASER_DARTID_NO = "taser_dart_id",
    TASER_PROP_INVENTORY_NO = "taser_inventory_number",
    TASER_PROBE_DISCHRG_CD = "taser_probe_discharge_code",
    TASER_CONTACT_STUN_CD = "taser_contact_stun_code",
    TASER_SPARK_DISPLAY_CD = "taser_spark_display_code",
    TASER_ARC_CYCLE_CD = "taser_arc_cycle_code",
    TASER_TRIGGER_CD = "taser_trigger_code",
    TASER_ARC_OTH_DESC = "taser_arc_other_description",
    FADISCHRG_FIRST_SHOT_CD = "firearm_first_shot_code",
    FADISCHRG_MEM_SHOT_FIRED_CNT = "firearm_shots",
    FADISCHRG_RELOADED_I = "firearm_reloaded",
    FADISCHRG_FIRED_AT_VEH_I = "firearm_fired_at_vehicle",
    FADISCHRG_MAKE_CD = "firearm_make_code",
    FIREARM_MAKE = "firearm_make",
    FADISCHRG_MODEL_CD = "firearm_model_code",
    FIREARM_MODEL = "firearm_model",
    MEMBER_AT_GUNPOINT = "officer_at_gunpoint",
    MEMBER_WEAPON_OBTAINED = "officer_weapon_obtained",
    ATTEMPT_OBTAIN_MEMBER_WEAPON = "attempt_obtain_officer_weapon",
    PARTY_FIRED_FIRST = "party_fired_first",
    NUMBER_OF_OFFICERS_BATTERED = "officers_battered",
    SUBJECT_DNA = "civilian_dna",
    ATTACK_SHOT = "attack_shot",
    ATTACK_SHOT_AT = "attack_shot_at",
    ATTACK_STABBED_CUT = "attack_stabbed_cut",
    ATTACK_STRUCK_BLUNT_FORCE = "attack_struck_blunt_force",
    ATTACK_OTHER = "attack_other",
    NOTIFICATION_CPIC_I = "notify_operational_command",
    NOTIFICATION_DISTOFOCCURR_I = "notify_district_sergeant",
    NOTIFICATION_IMMEDSUPER_I = "notify_immediate_supervisor",
    NOTIFICATION_OEMC_I = "notify_oemc",
    PRELIMDETERMINECOMPLIANCE = "policy_compliance",
    LOG_NO = "cr"
  ))
}

#' The token that the release writes in place of a withheld value of a
#' subject, and the columns in which it is null. `subject_masked` is true on
#' the rows where any of them holds it.
#' @export
masked <- list(token = "J", columns = c("event", "rd", "civilian_gender", "civilian_race", "civilian_yob",
                                        "civilian_height", "civilian_weight", "civilian_zip",
                                        "civilian_condition_new_trr", "civilian_actions",
                                        "activity_type_new_trr"))

#' The boolean columns and their released tokens: `Y` and `N`, or `Yes` and
#' `No`. A true token of `force_files$true_tokens` is true.
#' @export
booleans <- list(
  columns = c("body_camera", "car_camera", "other_video", "cma_incident", "assisting_unit_on_scene",
              "duty_status", "in_uniform", "officer_injured", "civilian_apparently_normal", "civilian_injured",
              "civilian_alleged_injury", "civilian_under_influence", "civilian_actions_do_not_apply_new_trr",
              "civilian_actions_unknown_new_trr", "civilian_refused_medical_aid", "civilian_hospitalized",
              "civilian_armed", "assault_battery_against_officer", "officer_responses_do_not_apply",
              "officer_responses_unknown", "force_while_handcuffed_new_trr", "dw_ambush_no_warning",
              "dw_traffic_stop_pursuit", "dw_investigate_suspicious", "dw_disturbance_domestic",
              "dw_disturbance_mental_patient", "dw_disturbance_riot_mob", "dw_disturbance_other",
              "dw_man_with_gun", "weapon_discharge_does_not_apply", "weapon_contributed_to_civilian_injury",
              "discharge_self_injury_officer", "discharge_self_injury_civilian", "accidental_discharge",
              "discharge_to_destroy_animal", "taser_discharge", "firearm_reloaded", "firearm_fired_at_vehicle",
              "officer_at_gunpoint", "officer_weapon_obtained", "attempt_obtain_officer_weapon", "civilian_dna",
              "attack_shot", "attack_shot_at", "attack_stabbed_cut", "attack_struck_blunt_force", "attack_other",
              "notify_operational_command", "notify_district_sergeant", "notify_immediate_supervisor",
              "notify_oemc"),
  tokens = c("Y", "N", "Yes", "No")
)

# The whole-number columns. The birth years can have leading zeros, as the
# subject's does on a few rows.
integers <- c("yob", "civilian_yob", "firearm_shots", "officers_battered", "weapons_discharged_old_trr",
              "weapons_discharged_new_trr")

#' The two columns of the number of weapons discharged, of the old and the
#' new form, and the column they make. No row fills both.
#' @export
discharged <- list(columns = c("weapons_discharged_old_trr", "weapons_discharged_new_trr"),
                   to = "weapons_discharged")

# The formats of the incident time and the appointment date.
formats <- list(dt = "%d-%b-%Y %H:%M", appointed = "%Y-%m-%d")

# Columns of the stage, in the order of the files, with `weapons_discharged`
# in place of its two columns and `subject_masked` last.
output <- function() {
  named <- unname(columns()$public)
  at <- min(match(discharged$columns, named))
  c(append(setdiff(named, discharged$columns), discharged$to, after = at - 1L), "subject_masked")
}

#' The unit without its leading zeros, as the other tables write units:
#' `011` becomes `11` and `610` stays (`unpadded()` in `import/assignment.R`).
#' A unit of zeros keeps one.
#' @export
unpadded <- function(name = "assigned_unit") {
  pl$col(name)$str$replace(pattern = "^0+([0-9])", value = "${1}")
}

# Whether a row holds the masking token in one of the masked columns.
masking <- function() {
  pl$any_horizontal(!!!lapply(masked$columns, function(name) pl$col(name)$eq(masked$token)))$fill_null(FALSE)
}

# The rows of the files `files`, every column read as text, as released but
# trimmed, with `subject_masked` and the masking token null.
released <- function(files) {
  rows <- pl$concat(!!!lapply(as.character(files), function(file) {
    scan_columns(file, columns()$public, infer_schema = FALSE)$select(!!!unname(columns()$public))
  }), how = "vertical")
  trimmed(rows)$
    with_columns(masking()$alias("subject_masked"))$
    with_columns(!!!lapply(masked$columns, function(name) {
      pl$when(pl$col(name)$ne(masked$token))$then(pl$col(name))$alias(name)
    }))
}

# The parsed values of `rows`, by column: the incident time, the appointment
# date and the whole numbers. The booleans are parsed in `build()`.
parsed <- function() {
  c(list(dt = pl$col("dt")$str$to_datetime(format = formats$dt, strict = FALSE),
         appointed = pl$col("appointed")$str$to_date(format = formats$appointed, strict = FALSE)),
    stats::setNames(lapply(integers, function(name) pl$col(name)$cast(pl$Int32, strict = FALSE)), integers))
}

# Stops, naming the columns, when `rows` hold a time, date or whole number
# that does not parse, a boolean token outside `booleans$tokens`, or a row
# that fills both columns of `discharged`.
check <- function(rows) {
  values <- parsed()
  unparsed <- Map(function(value, name) (pl$col(name)$is_not_null() & value$is_null())$sum()$alias(name), values,
                  names(values))
  outside <- lapply(booleans$columns, function(name) {
    (!pl$col(name)$is_in(pl$lit(booleans$tokens)$implode()))$fill_null(FALSE)$sum()$alias(name)
  })
  both <- pl$all_horizontal(!!!lapply(discharged$columns, function(name) pl$col(name)$is_not_null()))$sum()$
    alias(".both")
  n <- unlist(as.data.frame(rows$select(!!!unname(unparsed), !!!outside, both)$collect()))
  bad <- n[names(n) != ".both" & n > 0]
  if (length(bad)) {
    stop(sprintf("import/force_public.R: %s do not parse as their type.",
                 paste(sprintf("%d values of `%s`", bad, names(bad)), collapse = ", ")), call. = FALSE)
  }
  if (n[[".both"]] > 0) {
    stop(sprintf("import/force_public.R: %d rows fill both %s, which the release fills one at a time.",
                 n[[".both"]], paste0("`", discharged$columns, "`", collapse = " and ")), call. = FALSE)
  }
  invisible(TRUE)
}

#' Read the data: one row per row of the files, each a report and its
#' officer, with the officer's names, appointment date and birth year for the
#' UID join, trimmed, the masking token null with `subject_masked`, and the
#' times, dates, whole numbers and booleans parsed. Stops when a value does
#' not parse, a boolean holds another token, or a row fills both columns of
#' the weapons discharged.
#' @export
build <- function(files = path()) {
  rows <- released(files$public)
  check(rows)
  values <- parsed()
  rows$
    with_columns(
      !!!unname(Map(function(value, name) value$alias(name), values, names(values))),
      !!!lapply(booleans$columns, function(name) pl$col(name)$is_in(pl$lit(true_tokens)$implode())$alias(name)),
      unpadded()$alias("assigned_unit")
    )$
    with_columns(pl$coalesce(!!!discharged$columns)$alias(discharged$to))$
    select(!!!output())
}

#' Counts for `validation.md`: the rows read, the rows on which the release
#' writes the masking token, and the values of each masked column that it
#' sets to null. A named vector.
#' @export
tally <- function(files = path()) {
  rows <- pl$concat(!!!lapply(as.character(files$public), function(file) {
    scan_columns(file, columns()$public, infer_schema = FALSE)$select(!!!masked$columns)
  }), how = "vertical")
  token <- function(name) pl$col(name)$str$strip_chars()$eq(masked$token)$fill_null(FALSE)
  counts <- unlist(as.data.frame(rows$select(
    pl$len()$cast(pl$Float64)$alias("read"),
    pl$any_horizontal(!!!lapply(masked$columns, token))$cast(pl$Float64)$sum()$alias("masked"),
    !!!lapply(masked$columns, function(name) token(name)$cast(pl$Float64)$sum()$alias(name))
  )$collect()))
  stats::setNames(counts, c(
    "rows read",
    sprintf("rows with the subject masked (`%s` in a masked column, `subject_masked`)", masked$token),
    sprintf("`%s` set to null in `%s`", masked$token, masked$columns)
  ))
}
