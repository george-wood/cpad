'.__module__.'

#' The Stops Reports of 2026-02-03 to 2026-09-30, one row per report, person
#' and officer role (`first`, `second` or `supervisor`).
#'
#' CPD replaced the investigatory stop report (ISR) with the Stops Report on
#' 2026-02-03 and publishes its pedestrian stops on the Investigatory Stop
#' Report page of chicagopolice.org, downloaded by hand on 2026-12-18
#' (raw/isr/public/SOURCE.md), in one CSV with a 142-column header of its own
#' (`file`). The build stops when the file's header is not that header.
#'
#' - A report (`REPORT_NUMBER`, `stop_report_id`) has one row per person
#'   stopped, each with its own `INDIVIDUAL_REPORT_NUMBER`
#'   (`individual_report_number`), unique in the release. A dispersal report
#'   has one row without one. A row's key is the report, the individual
#'   report number and the role, with nulls comparing equal.
#' - The officers are named by anonymized member IDs alone, in the ID space of
#'   the public ISR files (`member_id`): the two reporting members (`first`,
#'   `second`) and the approving supervisor (`supervisor`). The creator's ID is
#'   `created_by_id`. A role without an ID has no row.
#' - A column that corresponds to a column of `db/stop.parquet` takes its
#'   name; the others take snake_case names (`columns()`). The item columns
#'   of a pat down, search or vehicle search take the stop table's names:
#'   paraphernalia is `para`, a weight or quantity `_amount` and the pills
#'   or hits `pills`.
#' - The time (`dt`) is the start date (`DD-MON-YY`) and the start hour
#'   (`start_hour`, kept as released), to the hour. The build stops on a date
#'   that does not parse or an hour outside 0 to 23.
#' - A flag is true for `Y` and false for `N` (`booleans`), and null when
#'   blank; the item columns hold `Y` or nothing. The build stops on any
#'   other value. The ages and vehicle years are whole numbers, and the build
#'   stops on one that does not parse.
#' - The submitting beat, which the release writes without the leading zeros
#'   of the beats of districts 1 to 9, takes them back (`111A` is `0111A`), as
#'   the stop table writes it. The other values are as released, with `J` in
#'   place of the RD and CB numbers and the person's description on some rows,
#'   as the stop table keeps it (`masked`, counted by `tally()`).

box::use(
  polars[pl],
  proc/utility[column_types, data_files, event_rows, expand_officer_roles]
)

#' The name of the Stops Report file under raw/isr/public, which is selected
#' from that folder alone.
#' @export
file <- "^[0-9]{4}_Ped_Stops_Reports_.+[.]csv$"

#' Path to data
#' @export
path <- function() list(public = data_files("isr/public", file, recurse = FALSE))

#' Raw columns of the file, in its order, with the names they take.
#' @export
columns <- function() {
  list(public = c(
    REPORT_NUMBER = "stop_report_id",
    INDIVIDUAL_REPORT_NUMBER = "individual_report_number",
    EVENTNUMBER = "event",
    `STOP EVENT TYPE` = "stop_event_type",
    RD_NO = "rd",
    STATUS = "status",
    START_DATE = "dt",
    START_HOUR = "start_hour",
    SUBMITTING_BEAT_CD = "submitting_beat",
    RECORDING_TYPE = "recording_type",
    VIDEO_VIEWED = "video_viewed",
    PURSUIT_TYPE = "pursuit_type",
    CREATED_BY_ID = "created_by_id",
    REPORTING_MEMBER_1_ID = "first.member_id",
    REPORTING_MEMBER_2_ID = "second.member_id",
    APPROVED_BY_ID = "supervisor.member_id",
    LOCATION = "location",
    STREET_NO = "street_number",
    STREET_DIR = "street_direction",
    STREET_NAME = "street",
    CITY = "city",
    STATE = "state",
    ZIP_CODE = "zip",
    BEAT = "beat",
    DISTRICT = "district",
    STOP_INVOLVE_VEHICLE_I = "vehicle_involved",
    VEHICLE_YEAR = "vehicle_year",
    VEHICLE_MAKE = "vehicle_make",
    VEHICLE_MODEL = "vehicle_model",
    VEHICLE_COLOR = "vehicle_color",
    VEHICLE_CONSENT_REQUESTED = "vehicle_consent_requested",
    VEHICLE_CONSENT_GIVEN = "vehicle_consent_given",
    CANINE_SNIFF = "canine_sniff",
    CANINE_SNIFF_ALERT = "canine_sniff_alert",
    VEH_SEARCH_CONDUCTED = "vehicle_search",
    VEH_SEARCH_BASIS = "vehicle_search_basis",
    VEH_CONTRABAND_FOUND = "vehicle_search_contraband_found",
    AGE = "civilian_age",
    SEX = "civilian_gender",
    RACE = "civilian_race",
    HEIGHT = "civilian_height",
    WEIGHT = "civilian_weight",
    EYE_COLOR_CODE_CD = "civilian_eye_color",
    HAIR_COLOR_CODE_CD = "civilian_hair_color",
    HAIR_STYLE_CODE_CD = "civilian_hairstyle",
    COMPLEXION_CODE_CD = "civilian_complexion",
    FACIAL_HAIR = "civilian_facial_hair",
    SCAR_MARKS = "civilian_scars_marks",
    RESIDENTIAL_BEAT = "residence_beat",
    RESIDENTIAL_DISTRICT = "residence_district",
    PROBABLE_CAUSE_I = "probable_cause",
    SUBJECT_ROLE = "civilian_role",
    VEHICLE_SEARCH_CONSENT = "vehicle_search_consent",
    STOP_INVOLVEMENT = "stop_involvement",
    STOP_METHOD = "stop_method",
    `OTHER METHOD` = "other_method",
    STOP_REASON = "stop_reason",
    DISPERSALLDR = "dispersal_report",
    DISPERSAL_TIME = "dispersal_time",
    DISPERSAL_COUNT = "number_of_persons_dispersed",
    STOP_HOTSPOT = "hotspot",
    PATDOWN_REQUEST_I = "pat_down_request",
    PATDOWN_CONSENT_GIVEN_I = "pat_down_consent",
    PATDOWN_CONDUCTED_I = "pat_down",
    OTHER_SEARCH_REQUEST_I = "other_search_request",
    OTHER_SEARCH_I = "other_search",
    SEARCH_CONDUCTED_I = "search",
    `REASON FOR STOP` = "reason_for_stop",
    DISPOSITION = "disposition",
    DISPOSITION_CITATION = "disposition_citation",
    DISPOSITION_CB = "disposition_cb",
    DISPOSITION_ANOV = "disposition_anov",
    RECEIPT_PROVIDED_I = "receipt_provided",
    `RECEIPT EXPLAINATION` = "receipt_explanation",
    PAT_LIMITED_SEARCH_I = "pat_down_limited_search",
    PAT_PROTECTIVE_I = "pat_down_protective",
    PAT_FACTOR = "pat_down_factor",
    PAT_CONTRABAND_FOUND_I = "pat_down_contraband_found",
    `PATDOWN FIREARM` = "pat_down_firearm",
    `PATDOWN OTHER WEAPON` = "pat_down_other_weapon",
    `PATDOWN STOLEN PROPERTY` = "pat_down_stolen_property",
    `PATDOWN ALCOHOL` = "pat_down_alcohol",
    `PATDOWN DRUG PARAPHERNALIA` = "pat_down_para",
    `PATDOWN COCAINE` = "pat_down_cocaine",
    `PATDOWN COCAINE WEIGHT` = "pat_down_cocaine_amount",
    `PATDOWN HEROIN` = "pat_down_heroin",
    `PATDOWN HEROIN WEIGHT` = "pat_down_heroin_amount",
    `PATDOWN CANNABIS` = "pat_down_cannabis",
    `PATDOWN CANNABIS WEIGHT` = "pat_down_cannabis_amount",
    `PATDOWN PILLS/HITS` = "pat_down_pills",
    `PATDOWN PILLS/HITS QUANTITY` = "pat_down_pills_amount",
    `PATDOWN OTHER CONTR SUB` = "pat_down_other_controlled_substance",
    `PATDOWN OTHER CONTR SUB WEIGHT` = "pat_down_other_controlled_substance_amount",
    `PATDOWN OTHER` = "pat_down_other",
    PATDOWN_LEAD_SEARCH = "pat_down_lead_search",
    OTHER_SEARCH_BASIS = "other_search_basis",
    OTHER_SEARCH_SCOPE = "other_search_scope",
    REASON = "search_reason",
    CONTRABAND_FOUND = "search_contraband_found",
    `SEARCH FIREARM` = "search_firearm",
    `SEARCH OTHER WEAPON` = "search_other_weapon",
    `SEARCH STOLEN PROPERTY` = "search_stolen_property",
    `SEARCH ALCOHOL` = "search_alcohol",
    `SEARCH DRUG PARAPHERNALIA` = "search_para",
    `SEARCH COCAINE` = "search_cocaine",
    `SEARCH COCAINE WEIGHT` = "search_cocaine_amount",
    `SEARCH HEROIN` = "search_heroin",
    `SEARCH HEROIN WEIGHT` = "search_heroin_amount",
    `SEARCH CANNABIS` = "search_cannabis",
    `SEARCH CANNABIS WEIGHT` = "search_cannabis_amount",
    `SEARCH PILLS/HITS` = "search_pills",
    `SEARCH PILLS/HITS QUANTITY` = "search_pills_amount",
    `SEARCH OTHER CONTR SUB` = "search_other_controlled_substance",
    `SEARCH OTHER CONTR SUB WEIGHT` = "search_other_controlled_substance_amount",
    `SEARCH OTHER` = "search_other",
    `VEH SEARCH FIREARM` = "vehicle_search_firearm",
    `VEH FIREARM CANINE ALERT` = "vehicle_search_firearm_canine_alert",
    `VEH SEARCH OTHER WEAPON` = "vehicle_search_other_weapon",
    `VEH OTHRWPN CANINE ALERT` = "vehicle_search_other_weapon_canine_alert",
    `VEH SEARCH STOLEN PROPERTY` = "vehicle_search_stolen_property",
    `VEH SEARCH STOLEN PROP CANINE` = "vehicle_search_stolen_property_canine_alert",
    `VEH SEARCH ALCOHOL` = "vehicle_search_alcohol",
    `VEH SEARCH ALC CANINE ALERT` = "vehicle_search_alcohol_canine_alert",
    `VEH SEARCH DRUG PARAPHERNALIA` = "vehicle_search_para",
    `VEH DRUG PARA CANINE ALERT` = "vehicle_search_para_canine_alert",
    `VEH SEARCH COCAINE` = "vehicle_search_cocaine",
    `VEH COCAINE CANINE ALERT` = "vehicle_search_cocaine_canine_alert",
    `VEH SEARCH COCAINE WEIGHT` = "vehicle_search_cocaine_amount",
    `VEH SEARCH HEROIN` = "vehicle_search_heroin",
    `VEH SEARCH HEROIN CANINE ALERT` = "vehicle_search_heroin_canine_alert",
    `VEH SEARCH HEROIN WEIGHT` = "vehicle_search_heroin_amount",
    `VEH SEARCH CANNABIS` = "vehicle_search_cannabis",
    `VEH CANNABIS CANINE ALERT` = "vehicle_search_cannabis_canine_alert",
    `VEH SEARCH CANNABIS WEIGHT` = "vehicle_search_cannabis_amount",
    `VEH SEARCH PILLS/HITS` = "vehicle_search_pills",
    `VEH PILLS/HITS CANINE ALERT` = "vehicle_search_pills_canine_alert",
    `VEH SEARCH PILLS/HITS QUANTITY` = "vehicle_search_pills_amount",
    `VEH SEARCH OTHER CONTR SUB` = "vehicle_search_other_controlled_substance",
    `VEH OTHER CONTR SUB CANINE` = "vehicle_search_other_controlled_substance_canine_alert",
    `VEH OTHER CONTR SUB WEIGHT` = "vehicle_search_other_controlled_substance_amount",
    `VEH SEARCH OTHER` = "vehicle_search_other",
    `VEH SEARCH OTHER CANINE ALERT` = "vehicle_search_other_canine_alert"
  ))
}

#' Columns that are not text, as read. `dt` is parsed in `build()`.
#' @export
types <- function() list(start_hour = pl$Int32, civilian_age = pl$Int32, vehicle_year = pl$Int32)

#' The format of the start date.
#' @export
date_format <- "%d-%b-%y"

#' The flags: `Y` is true, `N` false and a blank null (`tokens`).
#' @export
booleans <- list(
  columns = c("video_viewed", "vehicle_involved", "vehicle_consent_requested", "vehicle_consent_given",
              "canine_sniff", "canine_sniff_alert", "vehicle_search", "vehicle_search_contraband_found",
              "probable_cause", "pat_down_request", "pat_down_consent", "pat_down", "other_search_request",
              "other_search", "search", "receipt_provided", "pat_down_limited_search", "pat_down_protective",
              "pat_down_contraband_found", "pat_down_firearm", "pat_down_other_weapon",
              "pat_down_stolen_property", "pat_down_alcohol", "pat_down_para", "pat_down_cocaine",
              "pat_down_heroin", "pat_down_cannabis", "pat_down_pills", "pat_down_other_controlled_substance",
              "pat_down_other", "pat_down_lead_search", "search_contraband_found", "search_firearm",
              "search_other_weapon", "search_stolen_property", "search_alcohol", "search_para", "search_cocaine",
              "search_heroin", "search_cannabis", "search_pills", "search_other_controlled_substance",
              "search_other", "vehicle_search_firearm", "vehicle_search_firearm_canine_alert",
              "vehicle_search_other_weapon", "vehicle_search_other_weapon_canine_alert",
              "vehicle_search_stolen_property", "vehicle_search_stolen_property_canine_alert",
              "vehicle_search_alcohol", "vehicle_search_alcohol_canine_alert", "vehicle_search_para",
              "vehicle_search_para_canine_alert", "vehicle_search_cocaine", "vehicle_search_cocaine_canine_alert",
              "vehicle_search_heroin", "vehicle_search_heroin_canine_alert", "vehicle_search_cannabis",
              "vehicle_search_cannabis_canine_alert", "vehicle_search_pills", "vehicle_search_pills_canine_alert",
              "vehicle_search_other_controlled_substance",
              "vehicle_search_other_controlled_substance_canine_alert", "vehicle_search_other",
              "vehicle_search_other_canine_alert"),
  tokens = c("Y", "N")
)

#' The token that the release writes in place of a withheld value, as the
#' juvenile cards of the ISR files do, and the columns that hold it. It stays
#' as released; `tally()` counts it.
#' @export
masked <- list(token = "J", columns = c("rd", "civilian_height", "civilian_weight", "civilian_eye_color",
                                        "civilian_hair_color", "civilian_hairstyle", "civilian_complexion",
                                        "civilian_facial_hair", "civilian_scars_marks", "disposition_citation",
                                        "disposition_cb", "disposition_anov"))

# The submitting beat of a district of one digit, without its leading zero.
short_beat <- "^([0-9]{3})([A-Za-z]*)$"

# The start date.
start_date <- function() pl$col("dt")$str$to_date(format = date_format, strict = FALSE)

# Stops when the file's header is not the header of `columns()$public`.
check_layout <- function(files) {
  expected <- names(columns()$public)
  for (f in files) {
    found <- names(pl$scan_csv(f, infer_schema = FALSE)$collect_schema())
    if (!identical(found, expected)) {
      stop(sprintf("import/stop_report.R: %s does not have the %d columns of the Stops Report in their order.",
                   basename(f), length(expected)), call. = FALSE)
    }
  }
  invisible(TRUE)
}

# The rows of `files` as released, renamed: the whole numbers parsed, the
# rest text. Stops when a header is not that of the Stops Report or a whole
# number does not parse (the scan fails).
released <- function(files) {
  files <- as.character(files)
  check_layout(files)
  table <- columns()$public
  pl$scan_csv(files, schema_overrides = column_types(table, types()), null_values = c("", " "),
              try_parse_dates = FALSE)$
    rename(!!!as.list(table))
}

# Stops, naming the columns, when `rows` hold a start date that does not
# parse, a start hour outside 0 to 23 or a flag outside `booleans$tokens`.
check <- function(rows) {
  outside <- lapply(booleans$columns, function(name) {
    (!pl$col(name)$is_in(pl$lit(booleans$tokens)$implode()))$fill_null(FALSE)$sum()$alias(name)
  })
  n <- unlist(as.data.frame(rows$select(
    (pl$col("dt")$is_null() | start_date()$is_null())$sum()$alias("dt"),
    (pl$col("start_hour")$is_null() | !pl$col("start_hour")$is_between(0L, 23L))$fill_null(TRUE)$sum()$
      alias("start_hour"),
    !!!outside
  )$collect()))
  bad <- n[n > 0]
  if (length(bad)) {
    stop(sprintf("import/stop_report.R: %s do not parse as their type.",
                 paste(sprintf("%d values of `%s`", bad, names(bad)), collapse = ", ")), call. = FALSE)
  }
  invisible(TRUE)
}

#' Read the data: one row per report, person and role with a member ID, with
#' the time to the hour, the flags parsed and the submitting beat given its
#' leading zero. Stops when the header is not that of the Stops Report or a
#' value does not parse.
#' @export
build <- function(files = path()) {
  rows <- released(files$public)
  check(rows)
  parsed <- rows$with_columns(
    (start_date()$cast(pl$Datetime("us")) + pl$duration(hours = pl$col("start_hour")))$alias("dt"),
    !!!lapply(booleans$columns, function(name) {
      pl$when(pl$col(name)$is_not_null())$then(pl$col(name)$eq("Y"))$alias(name)
    }),
    pl$col("submitting_beat")$str$replace(short_beat, "0${1}${2}")$alias("submitting_beat")
  )
  event_rows(expand_officer_roles(parsed, unname(columns()$public), present = "member_id"),
             "stop_report$build()")
}

#' Counts for `validation.md`: the rows and reports read, the rows of a report
#' without an individual report number, the rows with the masking token, the
#' submitting beats given their leading zero, and the rows of each role
#' without a member ID, which have no row in the stage. A named vector.
#' @export
tally <- function(files = path()) {
  rows <- released(files$public)
  number <- function(x) x$cast(pl$Float64)$sum()
  roles <- grep("[.]member_id$", unname(columns()$public), value = TRUE)
  counts <- unlist(as.data.frame(rows$select(
    pl$len()$cast(pl$Float64)$alias("read"),
    pl$col("stop_report_id")$n_unique()$cast(pl$Float64)$alias("reports"),
    number(pl$col("individual_report_number")$is_null())$alias("individual"),
    number(pl$any_horizontal(!!!lapply(masked$columns, function(name) pl$col(name)$eq(masked$token)))$
             fill_null(FALSE))$alias("masked"),
    number(pl$col("submitting_beat")$str$contains(short_beat)$fill_null(FALSE))$alias("beat"),
    !!!lapply(roles, function(name) number(pl$col(name)$is_null())$alias(name))
  )$collect()))
  stats::setNames(counts, c(
    "rows read", "reports read", "rows without an individual report number (dispersal reports)",
    sprintf("rows with `%s` in a masked column, kept as released", masked$token),
    "submitting beats given their leading zero",
    sprintf("rows without a `%s` member ID, which have no row", sub("[.]member_id$", "", roles))
  ))
}
