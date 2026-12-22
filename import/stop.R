'.__module__.'

#' Investigatory stop reports (ISRs), one row per card and officer role
#' (`first`, `second` or `supervisor`), from two releases.
#'
#' p646845 lists the cards of 2016-01-01 to 2021-03-26 with the officers'
#' names, stars, appointment dates and birth years. A card can have two
#' records with different officers or details, each kept as released.
#'
#' The public files are CPD's yearly ISR files on the Investigatory Stop
#' Report page of chicagopolice.org, 2016 to 2026-02-03, downloaded by hand on
#' 2026-12-18 (raw/isr/public/SOURCE.md): one card per row, in twelve CSVs
#' with one 169-column header (`public_files` selects them by name, so the
#' data dictionaries and the zip archives are never read). They name each
#' officer by an anonymized member ID alone (`member_id`), and the creator and
#' last modifier by theirs (`created_by_id`, `modified_by_id`). The build
#' stops when a file's header is not that header (`check_layout()`); a
#' byte-order mark before it is not part of it.
#'
#' - p646845 supplies every card it holds, by card ID (`stop_id`), and the
#'   public files every other card: 370,900 cards after 2021-03-26 and the
#'   few earlier cards that p646845 lacks. The public rows of the cards that
#'   p646845 holds are left out (`tally()`).
#' - A p646845 row takes the member ID that the public files give its card
#'   and role, and is otherwise as before. The p646845 rows have no
#'   public-only column, and the public rows no officer name, star,
#'   appointment date, gender, race or birth year, nor the creator's and
#'   modifier's names or the clothing description that only p646845 has.
#' - The public columns that p646845 also has take its names and types
#'   (`columns()`). `CONTACT_DATE` (`dt`) carries the minute, as p646845's
#'   time does, in `DD-MON-YYYY HH:MM` or, in the 2019 files, `M/D/YYYY H:MM`
#'   (`time_formats`), as do the creation and modification times. The build
#'   stops on a time that parses in neither. `CONTACT_HOUR` stays as released
#'   (`contact_hour`). `RD_NO` is `rd`, `NAME` (the gang name of the
#'   department's list) `gang_name`, and the suspect's race code
#'   `RACE_CODE_CD` is `civilian_race_code`, with `civilian_race` its label as
#'   p646845 words it (`race_labels`). The build stops on a race code without
#'   a label. `GANG`, a copy of `GANG_OTHER` cut short on some rows, is
#'   `gang`, and the other public-only columns take snake_case names.
#' - The 2019 files write every code as a number, without its leading zeros.
#'   The importer gives the fixed-width codes their zeros back on the public
#'   rows (`widths`): a code of digits alone shorter than its width. The event,
#'   hotspot, mission and enforcement numbers have no fixed width and stay as
#'   released. An event number in scientific notation (`9.9E+99`), which the
#'   2019 files write for a few long numbers, is null.
#' - Juvenile cards carry `J` in place of the RD number, the suspect's
#'   clothing, height and weight, as released; p646845 does the same in some
#'   of these columns. A flag (`*_I`) is true for `Y`, as in p646845.

box::use(
  polars[pl],
  proc/utility[column_types, rename_aliased, data_files, event_rows, expand_officer_roles, parse_first]
)

#' The names of the public ISR files under raw/isr/public, which are selected
#' from that folder alone: a year, `-ISR` and optional parts.
#' @export
public_files <- "^[0-9]{4}-ISR(-[A-Za-z0-9]+)*[.]csv$"

#' Path to data
#' @export
path <- function() {
  list(
    p646845 = data_files("isr/p646845"),
    public = data_files("isr/public", public_files, recurse = FALSE)
  )
}

#' Raw columns of each release, with the names they take
#' @export
columns <- function() {
  list(
    p646845 = c(
      CONTACT_CARD_ID = "stop_id",
      CONTACT_TYPE_CD = "contact_type",
      CONTACT_TYPE_DESCR = "contact_type_description",
      CARD_NO = "card",
      CONTACT_DATE_TIME = "dt",
      FO_LAST = "first.last_name",
      FO_MIDDLE_INITIAL = "first.middle_initial",
      FO_FIRST = "first.first_name",
      FO_STAR = "first.star",
      FO_APPOINTED_DT = "first.appointed",
      FO_SEX = "first.gender",
      FO_RACE = "first.race",
      FO_BIRTH_YR = "first.yob",
      SO_LAST = "second.last_name",
      SO_MIDDLE_INITIAL = "second.middle_initial",
      SO_FIRST = "second.first_name",
      SO_STAR = "second.star",
      SO_APPOINTED_DATE = "second.appointed",
      SO_SEX = "second.gender",
      SO_RACE = "second.race",
      SO_BIRTH_YR = "second.yob",
      SUPV_LAST = "supervisor.last_name",
      SUPV_MIDDLE_INITIAL = "supervisor.middle_initial",
      SUPV_FIRST = "supervisor.first_name",
      SUPV_STAR = "supervisor.star",
      SUPV_APPOINTED_DATE = "supervisor.appointed",
      SUPV_SEX = "supervisor.gender",
      SUPV_RACE = "supervisor.race",
      SUPV_BIRTH_YR = "supervisor.yob",
      CLOTHING_DESCR = "civilian_clothing",
      RD = "rd",
      EVENT_NO = "event",
      EVENT_ASSIGNEED_BY_CD = "event_assigneed_by_cd",
      HOTSPOT_NO = "hotspot",
      MISSION_NO = "mission",
      CPD_UNIT_NO = "unit",
      CREATED_BY_NAME = "created_by",
      CREATED_DATE = "created_dt",
      MODIFIED_BY_NAME = "modified_by",
      MODIFIED_DATE = "modified_dt",
      SUBMITTING_BEAT_CD = "submitting_beat",
      SUBMITTING_UNIT = "submitting_unit",
      STREET_NO = "street_number",
      STREET_DIRECTION_CD = "street_direction",
      STREET_NME = "street",
      CITY = "city",
      STATE_CD = "state",
      ZIP_CD = "zip",
      DISTRICT = "district",
      SECTOR = "sector",
      BEAT = "beat",
      AREA = "area",
      WARD = "ward",
      LOCATION_CD = "location",
      AGE = "civilian_age",
      AGE_TO = "civilian_age_to",
      SEX_CODE_CD = "civilian_gender",
      RACE = "civilian_race",
      HEIGHT = "civilian_height",
      WEIGHT = "civilian_weight",
      BUILD_CODE_CD = "civilian_build",
      EYE_COLOR_CODE_CD = "civilian_eye_color",
      HAIR_COLOR_CODE_CD = "civilian_hair_color",
      HAIR_STYLE_CODE_CD = "civilian_hairstyle",
      COMPLEXION_CODE_CD = "civilian_complexion",
      FACIAL_HAIR_CD = "civilian_facial_hair",
      RES_DISTRICT = "residence_district",
      RES_SECTOR = "residence_sector",
      RES_BEAT = "residence_beat",
      RES_AREA = "residence_area",
      RES_WARD = "residence_ward",
      BUS_AREA = "bus_area",
      BUS_BEAT = "bus_beat",
      BUS_DISTRICT = "bus_district",
      BUS_SECTOR = "bus_sector",
      BUS_WARD = "bus_ward",
      GANG_NAME = "gang_name",
      FACTION_NAME = "faction_name",
      GANG_LOOKOUT_I = "gang_lookout",
      GANG_NARCOTIC_RELATED_I = "gang_narcotic_related",
      GANG_OTHER = "gang_other_name",
      GANG_OTHER_I = "gang_other",
      GANG_SECURITY_I = "gang_security",
      INTIMIDATION_I = "intimidation",
      CLOTHING_DESCR_1 = "civilian_clothing_description",
      NAME_VERIFIED_I = "name_verified",
      COMPLETION_I = "completion",
      CONTACT_CARD_STATUS_CD = "contact_card_status",
      MAKE_CD = "vehicle_make",
      MAKE_DESCR = "vehicle_description",
      STYLE_CD = "vehicle_style",
      STYLE_DESCR = "vehicle_style_description",
      TYPE_CD = "vehicle_type",
      MODEL_DESCR = "vehicle_model",
      COLOR_TOP = "vehicle_color_top",
      COLOR_BOTTOM = "vehicle_color_bottom",
      HANDCUFFED_I = "handcuffed",
      VEHICLE_INVOLVED_I = "vehicle_involved",
      DISPERSAL_TIME = "dispersal_time",
      NUMBER_OF_PERSONS_DISPERSED = "number_of_persons_dispersed",
      SUSPECT_NARCOTIC_ACTIVITY_I = "suspect_narcotic_activity",
      ENFORCEMENT_ACTION_TAKEN_I = "enforcement_action_taken",
      INDICATIVE_CASING_I = "indicative_casing",
      FITS_DESCRIPTION_OFFENDER_I = "fits_description_offender",
      OTHER_FACTOR_I = "other_factor",
      PAT_DOWN_I = "pat_down",
      PAT_DOWN_CONSENT_I = "pat_down_consent",
      PAT_DOWN_RECEIPT_GIVEN_I = "pat_down_receipt_given",
      VERBAL_THREATS_I = "verbal_threats",
      KNOWLEDGE_OF_PRIOR_I = "knowledge_of_prior",
      ACTIONS_INDICATIVE_VIOLENCE_I = "actions_indicative_violence",
      VIOLENT_CRIME_I = "violent_crime",
      SUSPICIOUS_OBJECT_I = "suspicious_object",
      OTHER_REASONABLE_SUSPICION_I = "other_reasonable_suspicion",
      WEAPON_OR_CONTRABAND_FOUND_I = "weapons_or_contraband_found",
      FIREARM_I = "firearm",
      COCAINE_I = "cocaine",
      COCAINE_AMOUNT = "cocaine_amount",
      HEROIN_I = "heroin",
      HEROIN_AMOUNT = "heroin_amount",
      OTHER_CONTRABAND_I = "other_contraband",
      OTHER_CONTRABAND_DESCR = "other_contraband_description",
      OTHER_WEAPON_I = "other_weapon",
      OTHER_WEAPON_DESCR = "other_weapon_description",
      CANNABIS_I = "cannabis",
      CANNABIS_AMOUNT = "cannabis_amount",
      OTHER_CON_SUB_I = "other_controlled_substance",
      OTHER_CON_SUB = "other_controlled_substance_description",
      OTHER_CON_SUB_AMT = "other_controlled_substance_amount",
      SEARCH_I = "search",
      SEARCH_CONTRABAND_FOUND_I = "search_contraband_found",
      SEARCH_FIREARM_I = "search_firearm",
      SEARCH_COCAINE_I = "search_cocaine",
      SEARCH_COCAINE_AMOUNT = "search_cocaine_amount",
      SEARCH_HEROIN_I = "search_heroin",
      SEARCH_HEROIN_AMOUNT = "search_heroin_amount",
      SEARCH_OTHER_CONTRABAND_I = "search_other_contraband",
      SEARCH_OTHER_CONTRABAND_DESCR = "search_other_contraband_description",
      SEARCH_CANNABIS_I = "search_cannabis",
      SEARCH_CANNABIS_AMOUNT = "search_cannabis_amount",
      SEARCH_OTHER_CON_SUB_I = "search_other_controlled_substance",
      SEARCH_OTHER_CON_SUB_DESCR = "search_other_controlled_substance_description",
      SEARCH_OTHER_CON_SUB_AMT = "search_other_controlled_substance_amount",
      OTHER_DESCR = "other_description",
      OTHER_INVENTORY_NO = "other_inventory_number",
      OTHER_WEAPON_INVENTORY_NO = "other_weapon_inventory_number",
      PARA_I = "para",
      PARA_INVENTORY_NO = "para_inventory_number",
      SEARCH_CONSENT_I = "search_consent",
      SEARCH_OTHER_WEAPON_DESCR = "search_other_weapon_description",
      SEARCH_OTHER_WEAPON_I = "search_other_weapon",
      SEARCH_PROPERTY_I = "search_property",
      STOLEN_PROPERTY_I = "stolen_property",
      STOLEN_PROPERTY_INVENTORY_NO = "stolen_property_inventory_number",
      S_ALCOHOL_I = "search_alcohol",
      S_ALCOHOL_INVENTORY_NO = "search_alcohol_inventory_number",
      S_FIREARM_INVENTORY_NO = "search_firearm_inventory_number",
      S_OTHER_DESCR = "search_other_decription",
      S_OTHER_I = "search_other",
      S_OTHER_INVENTORY_NO = "search_other_inventory_number",
      S_OTHER_WEAPON_INVENTORY_NO = "search_other_weapon_inventory_number",
      S_PARA_I = "search_para",
      S_PARA_INVENTORY_NO = "search_para_inventory_number",
      S_STOLEN_PROPERTY_I = "search_stolen_property",
      S_STOLEN_PROPERTY_INVENTORY_NO = "search_stolen_property_inventory_number",
      VEHICLE_STOPPED_I = "vehicle_stopped",
      V_YEAR = "vehicle_year",
      PROXIMITY_TO_CRIME_I = "proximity_to_crime",
      BODY_CAMERA_I = "body_camera",
      CAR_CAMERA_I = "car_camera",
      INFORMATION_REFUSED_I = "information_refused",
      CANNABIS_INVENTORY_NO = "cannabis_inventory_number",
      COCAINE_INVENTORY_NO = "cocaine_inventory_number",
      HEROIN_INVENTORY_NO = "heroin_inventory_number",
      OTHER_CON_SUB_INVENTORY_NO = "other_controlled_substance_inventory_number",
      S_CANNABIS_INVENTORY_NO = "search_cannabis_inventory_number",
      S_COCAINE_INVENTORY_NO = "search_cocaine_inventory_number",
      S_HEROIN_INVENTORY_NO = "search_heroin_inventory_number",
      S_OTHER_CON_SUB_INVENTORY_NO = "search_other_controlled_substance_inventory_number",
      FIREARM_INVENTORY_NO = "firearm_inventory_number",
      ALCOHOL_I = "alcohol",
      ALCOHOL_INVENTORY_NO = "alcohol_inventory_number",
      ENFORCEMENT_TYPE_CD = "enforcement_type",
      CITED_VIOLATIONS_CD = "cited_violations",
      ENFORCEMENT_ID_NO = "enforcement_id"
    ),
    public = c(
      CONTACT_CARD_ID = "stop_id",
      CONTACT_TYPE_CD = "contact_type",
      CARD_NO = "card",
      CONTACT_DATE = "dt",
      CONTACT_HOUR = "contact_hour",
      SUBMITTING_BEAT_CD = "submitting_beat",
      JUVENILE_I = "juvenile",
      CLOTHING_DESCR = "civilian_clothing",
      NAME_VERIFIED_I = "name_verified",
      RD_NO = "rd",
      HOTSPOT_NO = "hotspot",
      EVENT_NO = "event",
      MISSION_NO = "mission",
      CPD_UNIT_NO = "unit",
      CREATED_BY = "created_by_id",
      CREATED_DATE = "created_dt",
      MODIFIED_BY = "modified_by_id",
      MODIFIED_DATE = "modified_dt",
      AGE = "civilian_age",
      AGE_TO = "civilian_age_to",
      SEX_CODE_CD = "civilian_gender",
      RACE_CODE_CD = "civilian_race_code",
      HEIGHT = "civilian_height",
      WEIGHT = "civilian_weight",
      BUILD_CODE_CD = "civilian_build",
      EYE_COLOR_CODE_CD = "civilian_eye_color",
      HAIR_COLOR_CODE_CD = "civilian_hair_color",
      HAIR_STYLE_CODE_CD = "civilian_hairstyle",
      COMPLEXION_CODE_CD = "civilian_complexion",
      STREET_NO = "street_number",
      STREET_DIRECTION_CD = "street_direction",
      STREET_NME = "street",
      CITY = "city",
      STATE_CD = "state",
      ZIP_CD = "zip",
      DISTRICT = "district",
      SECTOR = "sector",
      BEAT = "beat",
      AREA = "area",
      WARD = "ward",
      RES_DISTRICT = "residence_district",
      RES_SECTOR = "residence_sector",
      RES_BEAT = "residence_beat",
      RES_AREA = "residence_area",
      RES_WARD = "residence_ward",
      BUS_DISTRICT = "bus_district",
      BUS_SECTOR = "bus_sector",
      BUS_BEAT = "bus_beat",
      BUS_AREA = "bus_area",
      BUS_WARD = "bus_ward",
      SUBMITTING_UNIT = "submitting_unit",
      CONTACT_TYPE_DESCR = "contact_type_description",
      V_YEAR = "vehicle_year",
      MAKE_CD = "vehicle_make",
      MAKE_DESCR = "vehicle_description",
      STYLE_CD = "vehicle_style",
      STYLE_DESCR = "vehicle_style_description",
      TYPE_CD = "vehicle_type",
      MODEL_DESCR = "vehicle_model",
      COLOR_TOP = "vehicle_color_top",
      COLOR_BOTTOM = "vehicle_color_bottom",
      FO_EMPLOYEE_ID = "first.member_id",
      SO_EMPLOYEE_ID = "second.member_id",
      SUPV_EMPLOYEE_ID = "supervisor.member_id",
      GANG = "gang",
      KNOWN_HANGOUT = "known_hangout",
      FACTION_NAME = "faction_name",
      CONTACT_CARD_STATUS_CD = "contact_card_status",
      COMPLETION_I = "completion",
      LOCATION_CD = "location",
      HANDCUFFED_I = "handcuffed",
      VEHICLE_INVOLVED_I = "vehicle_involved",
      DISPERSAL_TIME = "dispersal_time",
      NUMBER_OF_PERSONS_DISPERSED = "number_of_persons_dispersed",
      GANG_LOOKOUT_I = "gang_lookout",
      GANG_SECURITY_I = "gang_security",
      INTIMIDATION_I = "intimidation",
      SUSPECT_NARCOTIC_ACTIVITY_I = "suspect_narcotic_activity",
      ENFORCEMENT_ACTION_TAKEN_I = "enforcement_action_taken",
      INDICATIVE_DRUG_TRANSACTION_I = "indicative_drug_transaction",
      INDICATIVE_CASING_I = "indicative_casing",
      FITS_DESCRIPTION_I = "fits_description",
      PROXIMITY_TO_CRIME_I = "proximity_to_crime",
      FITS_DESCRIPTION_OFFENDER_I = "fits_description_offender",
      GANG_NARCOTIC_RELATED_I = "gang_narcotic_related",
      OTHER_FACTOR_I = "other_factor",
      PAT_DOWN_I = "pat_down",
      PAT_DOWN_CONSENT_I = "pat_down_consent",
      PAT_DOWN_RECEIPT_GIVEN_I = "pat_down_receipt_given",
      VERBAL_THREATS_I = "verbal_threats",
      KNOWLEDGE_OF_PRIOR_I = "knowledge_of_prior",
      ACTIONS_INDICATIVE_VIOLENCE_I = "actions_indicative_violence",
      VIOLENT_CRIME_I = "violent_crime",
      SUSPICIOUS_OBJECT_I = "suspicious_object",
      OTHER_REASONABLE_SUSPICION_I = "other_reasonable_suspicion",
      WEAPON_OR_CONTRABAND_FOUND_I = "weapons_or_contraband_found",
      FIREARM_I = "firearm",
      COCAINE_I = "cocaine",
      COCAINE_AMOUNT = "cocaine_amount",
      HEROIN_I = "heroin",
      HEROIN_AMOUNT = "heroin_amount",
      OTHER_CONTRABAND_I = "other_contraband",
      OTHER_CONTRABAND_DESCR = "other_contraband_description",
      OTHER_WEAPON_I = "other_weapon",
      OTHER_WEAPON_DESCR = "other_weapon_description",
      CANNABIS_I = "cannabis",
      CANNABIS_AMOUNT = "cannabis_amount",
      OTHER_CON_SUB_I = "other_controlled_substance",
      OTHER_CON_SUB = "other_controlled_substance_description",
      OTHER_CON_SUB_AMT = "other_controlled_substance_amount",
      SEARCH_I = "search",
      SEARCH_CONSENT_I = "search_consent",
      SEARCH_CONTRABAND_FOUND_I = "search_contraband_found",
      SEARCH_FIREARM_I = "search_firearm",
      SEARCH_COCAINE_I = "search_cocaine",
      SEARCH_COCAINE_AMOUNT = "search_cocaine_amount",
      SEARCH_HEROIN_I = "search_heroin",
      SEARCH_HEROIN_AMOUNT = "search_heroin_amount",
      SEARCH_OTHER_CONTRABAND_I = "search_other_contraband",
      SEARCH_OTHER_CONTRABAND_DESCR = "search_other_contraband_description",
      SEARCH_OTHER_WEAPON_I = "search_other_weapon",
      SEARCH_OTHER_WEAPON_DESCR = "search_other_weapon_description",
      SEARCH_CANNABIS_I = "search_cannabis",
      SEARCH_CANNABIS_AMOUNT = "search_cannabis_amount",
      SEARCH_OTHER_CON_SUB_I = "search_other_controlled_substance",
      SEARCH_OTHER_CON_SUB_DESCR = "search_other_controlled_substance_description",
      SEARCH_OTHER_CON_SUB_AMT = "search_other_controlled_substance_amount",
      EVENT_ASSIGNEED_BY_CD = "event_assigneed_by_cd",
      BODY_CAMERA_I = "body_camera",
      CAR_CAMERA_I = "car_camera",
      VEHICLE_STOPPED_I = "vehicle_stopped",
      INFORMATION_REFUSED_I = "information_refused",
      FACIAL_HAIR_CD = "civilian_facial_hair",
      GANG_OTHER_I = "gang_other",
      ENFORCEMENT_TYPE_CD = "enforcement_type",
      ENFORCEMENT_ID_NO = "enforcement_id",
      CITED_VIOLATIONS_CD = "cited_violations",
      CANNABIS_INVENTORY_NO = "cannabis_inventory_number",
      COCAINE_INVENTORY_NO = "cocaine_inventory_number",
      HEROIN_INVENTORY_NO = "heroin_inventory_number",
      OTHER_CON_SUB_INVENTORY_NO = "other_controlled_substance_inventory_number",
      FIREARM_INVENTORY_NO = "firearm_inventory_number",
      OTHER_WEAPON_INVENTORY_NO = "other_weapon_inventory_number",
      ALCOHOL_I = "alcohol",
      ALCOHOL_INVENTORY_NO = "alcohol_inventory_number",
      PARA_I = "para",
      PARA_INVENTORY_NO = "para_inventory_number",
      STOLEN_PROPERTY_I = "stolen_property",
      STOLEN_PROPERTY_INVENTORY_NO = "stolen_property_inventory_number",
      SEARCH_PROPERTY_I = "search_property",
      S_CANNABIS_INVENTORY_NO = "search_cannabis_inventory_number",
      S_COCAINE_INVENTORY_NO = "search_cocaine_inventory_number",
      S_HEROIN_INVENTORY_NO = "search_heroin_inventory_number",
      S_OTHER_CON_SUB_INVENTORY_NO = "search_other_controlled_substance_inventory_number",
      S_FIREARM_INVENTORY_NO = "search_firearm_inventory_number",
      S_OTHER_WEAPON_INVENTORY_NO = "search_other_weapon_inventory_number",
      S_ALCOHOL_I = "search_alcohol",
      S_ALCOHOL_INVENTORY_NO = "search_alcohol_inventory_number",
      S_PARA_I = "search_para",
      S_PARA_INVENTORY_NO = "search_para_inventory_number",
      S_STOLEN_PROPERTY_I = "search_stolen_property",
      S_STOLEN_PROPERTY_INVENTORY_NO = "search_stolen_property_inventory_number",
      GANG_OTHER = "gang_other_name",
      OTHER_DESCR = "other_description",
      OTHER_INVENTORY_NO = "other_inventory_number",
      S_OTHER_I = "search_other",
      S_OTHER_DESCR = "search_other_decription",
      S_OTHER_INVENTORY_NO = "search_other_inventory_number",
      NAME = "gang_name"
    )
  )
}

#' Columns that are not text
#' @export
types <- function() {
  list(
    first.yob = pl$Int32,
    second.yob = pl$Int32,
    supervisor.yob = pl$Int32,
    civilian_age = pl$Int32,
    civilian_age_to = pl$Int32,
    vehicle_year = pl$Int32,
    contact_hour = pl$Int32
  )
}

#' The formats of the public files' times, the first that fits: the 2019
#' files write `M/D/YYYY H:MM` and the others `DD-MON-YYYY HH:MM`.
#' @export
time_formats <- c("%d-%b-%Y %H:%M", "%m/%d/%Y %H:%M")

#' The label of each public race code, as p646845 words the suspect's race on
#' the cards that both releases hold. WHI and WHT are both WHITE.
#' @export
race_labels <- c(API = "ASIAN/PACIFIC ISLANDER", BLK = "BLACK", I = "AMER IND/ALASKAN NATIVE",
                 P = "NATIVE HAWAIIAN OR OTHER PACIFIC ISLANDER", U = "UNKNOWN", WBH = "BLACK HISPANIC",
                 WHI = "WHITE", WHT = "WHITE", WWH = "WHITE HISPANIC")

#' The width of each fixed-width code, which p646845 and the public files
#' other than those of 2019 fill with leading zeros.
#' @export
widths <- c(district = 2L, sector = 3L, beat = 4L, residence_district = 2L, residence_sector = 3L,
            bus_district = 2L, bus_sector = 3L, bus_beat = 4L, unit = 3L, submitting_unit = 3L,
            submitting_beat = 4L, location = 3L, dispersal_time = 4L, civilian_facial_hair = 2L)

# An event number in scientific notation.
scientific <- "^[0-9.]+[Ee][+-]?[0-9]+$"

# The public times.
times <- c("dt", "created_dt", "modified_dt")

#' The last time of p646845, by which `tally()` counts the public cards that
#' the stage keeps.
#' @export
boundary <- as.POSIXct("2021-03-26 23:59:00", tz = "UTC")

#' Scan csv with schema, wrangle, and create identifier
#' @export
query <- function(files) {
  table <- columns()$p646845
  lf <- pl$scan_csv(
    files,
    schema_overrides = column_types(table, types()),
    null_values = c("", " "),
    try_parse_dates = FALSE
  )$
    with_columns(
      pl$col("^.*_I$")$eq("Y")
    )

  rename_aliased(lf, table)$
    with_columns(
      pl$
        col("dt")$
        str$to_datetime(
          format = "%d-%b-%Y %H:%M",
          strict = FALSE
        ),
      pl$
        col("^.*_dt$")$
        str$to_datetime(
          format = "%Y/%m/%d %H:%M:%S",
          strict = FALSE
        )
    )
}

#' Emit officers from the same CSV record as the stop details.
#' @export
melt <- function(q) {
  expand_officer_roles(q, unname(columns()$p646845))$
    with_columns(
      pl$col("appointed")$str$to_date(format = "%Y/%m/%d", strict = FALSE)
    )
}

# Stops when a public file's header is not the header of the public files,
# the raw columns of `columns()$public` in their order.
check_layout <- function(files) {
  expected <- names(columns()$public)
  for (file in files) {
    found <- names(pl$scan_csv(file, infer_schema = FALSE)$collect_schema())
    if (!identical(found, expected)) {
      stop(sprintf("import/stop.R: %s does not have the %d columns of the public ISR files in their order.",
                   basename(file), length(expected)), call. = FALSE)
    }
  }
  invisible(TRUE)
}

# The public rows of `files` as released, renamed, with the flags true for
# `Y`. Stops when a file's header is not the header of the public files.
public_scan <- function(files) {
  files <- as.character(files)
  check_layout(files)
  table <- columns()$public
  lf <- pl$scan_csv(files, schema_overrides = column_types(table, types()), null_values = c("", " "),
                    try_parse_dates = FALSE)$
    with_columns(pl$col("^.*_I$")$eq("Y"))
  rename_aliased(lf, table)
}

# The member ID of each public card and role, one row per card and role
# with an ID.
public_ids <- function(rows) {
  roles <- grep("[.]member_id$", unname(columns()$public), value = TRUE)
  expand_officer_roles(rows$select("stop_id", !!!roles), c("stop_id", roles), present = "member_id")
}

# Whether a code of digits alone is shorter than its width.
short_code <- function(name) {
  code <- pl$col(name)
  code$str$contains("^[0-9]+$")$fill_null(FALSE) & code$str$len_chars()$lt(widths[[name]])$fill_null(FALSE)
}

# Stops when a public time does not parse in `time_formats` or a race code
# has no label in `race_labels`.
check_public <- function(rows) {
  unparsed <- lapply(times, function(name) {
    (pl$col(name)$is_not_null() & parse_first(name, time_formats, "datetime")$is_null())$sum()$alias(name)
  })
  unlabeled <- (pl$col("civilian_race_code")$is_not_null() &
                  !pl$col("civilian_race_code")$is_in(pl$lit(names(race_labels))$implode()))$sum()$alias("race")
  n <- unlist(as.data.frame(rows$select(!!!unparsed, unlabeled)$collect()))
  bad <- n[times] > 0
  if (any(bad)) {
    stop(sprintf("import/stop.R: %s of the public files do not parse as %s.",
                 paste(sprintf("%d values of `%s`", n[times][bad], times[bad]), collapse = " and "),
                 paste(time_formats, collapse = " or ")), call. = FALSE)
  }
  if (n[["race"]] > 0) {
    stop(sprintf("import/stop.R: %d public rows have a race code without a label in `race_labels`.",
                 n[["race"]]), call. = FALSE)
  }
  invisible(TRUE)
}

# The public rows with the times parsed, the event numbers in scientific
# notation null, the race label beside the code and the fixed-width codes
# given their leading zeros. Stops as `check_public()`.
public_parsed <- function(rows) {
  check_public(rows)
  rows$with_columns(
    !!!lapply(times, function(name) parse_first(name, time_formats, "datetime")$alias(name)),
    pl$when(pl$col("event")$str$contains(scientific)$fill_null(FALSE))$then(pl$lit(NA_character_))$
      otherwise(pl$col("event"))$alias("event"),
    pl$col("civilian_race_code")$replace_strict(names(race_labels), unname(race_labels), default = NA)$
      alias("civilian_race"),
    !!!lapply(names(widths), function(name) {
      pl$when(short_code(name))$then(pl$col(name)$str$pad_start(widths[[name]], "0"))$
        otherwise(pl$col(name))$alias(name)
    })
  )
}

# The frames of `frames`, stacked: the columns of the first, without its
# member ID, then the others' further columns, and the member ID last. A
# frame lacks a column null, with the type of a frame that has it.
stacked <- function(frames) {
  schemas <- lapply(frames, function(frame) frame$collect_schema())
  every <- unique(unlist(lapply(schemas, names)))
  output <- c(setdiff(every, "member_id"), intersect("member_id", every))
  type_of <- function(name) schemas[[Find(function(i) name %in% names(schemas[[i]]), seq_along(schemas))]][[name]]
  pl$concat(!!!lapply(seq_along(frames), function(i) {
    absent <- setdiff(output, names(schemas[[i]]))
    frames[[i]]$with_columns(!!!lapply(absent, function(name) pl$lit(NA)$cast(type_of(name))$alias(name)))$
      select(!!!output)
  }), how = "vertical")
}

#' Wrapper to scan the data, apply schema, and wrangle: the officer rows of
#' p646845, with the member ID of their card and role in the public files,
#' and those of the public cards that p646845 does not hold. A release without
#' files adds no row. Stops when a public file's header is not that of the
#' public files, a public time does not parse or a race code has no label.
#' Canary on the rows without an event time `dt` — see contact$build() for
#' the rationale.
#' @export
build <- function(files = path()) {
  cards <- query(files$p646845)
  earlier <- melt(cards)
  if (!length(files$public)) {
    return(event_rows(earlier$with_columns(pl$lit(NA_character_)$alias("member_id")), "stop$build()"))
  }
  public <- public_scan(files$public)
  earlier <- earlier$join(public_ids(public), on = c("stop_id", "role"), how = "left", validate = "m:1")
  later <- expand_officer_roles(
    public_parsed(public)$join(cards$select("stop_id")$unique(), on = "stop_id", how = "anti"),
    c(unname(columns()$public), "civilian_race"), present = "member_id"
  )
  event_rows(stacked(list(earlier, later)), "stop$build()")
}

#' Counts for `validation.md`: the rows read from p646845, the public cards
#' read, those left out because p646845 holds them, and those kept, dated on
#' or before and after `boundary`; the member IDs of the cards left out whose
#' role has no p646845 row, and the p646845 officer rows without a member
#' ID; and the values set to null or given their leading zeros on the public
#' rows kept. A named vector, each name the release and what it counts.
#' @export
tally <- function(files = path()) {
  cards <- query(files$p646845)
  read <- as.data.frame(cards$select(pl$len()$cast(pl$Float64)$alias("n"))$collect())$n
  public <- if (length(files$public)) public_scan(files$public)
  held <- cards$select("stop_id")$unique()$with_columns(pl$lit(TRUE)$alias(".held"))
  number <- function(x) x$cast(pl$Float64)$sum()
  counts <- if (is.null(public)) {
    stats::setNames(numeric(6L + length(widths)), c("read", "held", "earlier", "later", "scientific",
                                                    "unplaced", names(widths)))
  } else {
    dt <- parse_first("dt", time_formats, "datetime")
    limit <- pl$lit(boundary)$dt$replace_time_zone(NULL)
    kept <- !pl$col(".held")$fill_null(FALSE)
    rows <- unlist(as.data.frame(public$join(held, on = "stop_id", how = "left")$select(
      pl$len()$cast(pl$Float64)$alias("read"),
      number(!kept)$alias("held"),
      number(kept & dt$le(limit)$fill_null(FALSE))$alias("earlier"),
      number(kept & dt$gt(limit)$fill_null(FALSE))$alias("later"),
      number(kept & pl$col("event")$str$contains(scientific)$fill_null(FALSE))$alias("scientific"),
      !!!lapply(names(widths), function(name) number(kept & short_code(name))$alias(name))
    )$collect()))
    unplaced <- as.data.frame(public_ids(public)$join(held, on = "stop_id", how = "semi")$
      join(melt(cards)$select("stop_id", "role")$unique(), on = c("stop_id", "role"), how = "anti")$
      select(pl$len()$cast(pl$Float64)$alias("n"))$collect())$n
    c(rows, unplaced = unplaced)
  }
  unnamed <- if (is.null(public)) {
    as.data.frame(melt(cards)$select(pl$len()$cast(pl$Float64)$alias("n"))$collect())$n
  } else {
    as.data.frame(melt(cards)$join(public_ids(public), on = c("stop_id", "role"), how = "left")$
      select(number(pl$col("member_id")$is_null())$alias("n"))$collect())$n
  }
  last <- format(boundary, "%Y-%m-%d %H:%M")
  stats::setNames(
    c(read, counts[c("read", "held", "earlier", "later", "unplaced")], unnamed, counts["scientific"],
      counts[names(widths)]),
    c("p646845: rows read", "public: cards read", "public: cards left out: held by p646845",
      sprintf("public: cards kept, dated on or before %s, the last p646845 time", last),
      sprintf("public: cards kept, dated after %s", last),
      "public: member IDs of the cards left out whose role has no p646845 officer row",
      "p646845: officer rows without a member ID in the public files",
      "public: event numbers in scientific notation, set to null",
      sprintf("public: `%s` codes given their leading zeros", names(widths)))
  )
}
