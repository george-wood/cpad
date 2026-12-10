'.__module__.'

#' The police complaint files of the two systems, as the complaint importers
#' read them: `import/complaint.R`, `import/complaint_accused.R`,
#' `import/complaint_allegation.R`, `import/complaint_penalty.R` and
#' `import/complaint_force.R`. CLEAR holds the complaints made until
#' 2019-02-10 and CMS those made from 2019-02-11. Each importer reads the
#' case file (`case`), the accused file (`accused`), or both, of each system,
#' and stacks the systems with the column `system`.
#'
#' - Every column is read as text, with invalid UTF-8 replaced, and the CMS
#'   null token `NULL` as null. polars drops the byte-order mark of the CMS
#'   files. Values are trimmed, and a blank value is null.
#' - `complaint_id` is the released `LOG_NO`, as text. A CMS log keeps its
#'   year prefix.
#' - A date takes its system's format. A date written with a two-digit year
#'   that falls after 2022 moves back a century, as in the roster files.
#' - A CLEAR incident time of exactly 00:00 is unknown: the date is kept and
#'   the time is not (`midnight_unknown`). CMS times stay as released.
#' - In the accused files, the names and birth year are normalized as the UID
#'   join compares them (`officer$normalize()`). An officer whose first and
#'   last names are both `placeholder_words` is unnamed: both names are null
#'   and `name_placeholder` is true.
#' - From log 1000001, the CLEAR `FINDING_DESC` and `PENALTY_DESC` are
#'   free-text remarks, so they are kept only for earlier logs, where they
#'   are coded stage labels (`remark_log`).
#' - A CMS penalty is `NNN - LABEL`, and `cms_penalties` gives each code in
#'   the vocabulary of the CLEAR penalties.
#' - `accused_id` identifies one accused officer in one complaint, from the
#'   fields `accused_fields` of its system.

box::use(
  polars[pl],
  proc/assignment_id[with_id],
  proc/officer,
  proc/utility[data_files, scan_columns]
)

#' The complaint systems, in the order the tables stack them.
#' @export
systems <- c("clear", "cms")

# The stem of each table's file name, after the system's prefix.
stems <- c(case = "case_info", accused = "accused")

# The raw columns of each file, with the names they take, by table and
# system. The narrative, the days to closure and the CMS appointment date, a
# corrupt constant, are not read. The TRR, CB and RD numbers of the CLEAR
# case file are read by `import/complaint_force.R` alone, under the names
# that `import/force.R` gives them.
raw_columns <- list(
  case = list(
    clear = c(
      LOG_NO = "complaint_id",
      INCIDENT_DATE = "incident_date",
      INCIDENT_TIME = "incident_time",
      COMPLAINT_DATE = "complaint_date",
      CLOSED_DATE = "closed_date",
      CITY = "city",
      STATE = "state",
      BEAT_OF_INCIDENT = "beat",
      LOCATION_CODE = "location_code",
      CATEGORY_CODE = "category_code",
      CATEGORY = "category",
      CASE_TYPE = "case_type",
      EEOC_NO = "eeoc_no",
      CIVIL_SUIT_NO = "civil_suit_no",
      SUIT_SETTLED_DATE = "suit_settled_date",
      BIASED_LANGUAGE_I = "biased_language",
      BIAS_BASED_PRO_I = "bias_based_profiling",
      ALCOHOL_RELATED_I = "alcohol_related",
      PURSUIT_RELATED_I = "pursuit_related",
      VIOLENCE_AT_WORK_I = "violence_at_work",
      DOMESTIC_VIOLENCE_I = "domestic_violence",
      POLICE_SHOOTING = "police_shooting",
      COMPLAINANT_TYPE = "complainant_type",
      INVESTIGATING_AGENCY = "investigating_agency",
      CURRENT_STATUS = "current_status"
    ),
    cms = c(
      LOG_NO = "complaint_id",
      INCIDENT_DATE = "incident_date",
      INCIDENT_TIME = "incident_time",
      COMPLAINT_DATE = "complaint_date",
      CLOSED_DATE = "closed_date",
      CITY = "city",
      STATE = "state",
      BEAT_OF_INCIDENT = "beat",
      CASE_TYPE = "case_type",
      EEOC_NO = "eeoc_no",
      CIVIL_SUIT_NO = "civil_suit_no",
      SUIT_SETTLED_DATE = "suit_settled_date",
      BIASED_LANGUAGE_I = "biased_language",
      PURSUIT_RELATED_I = "pursuit_related",
      DOMESTIC_VIOLENCE_I = "domestic_violence",
      POLICE_SHOOTING = "police_shooting",
      COMPLAINANT_TYPE = "complainant_type",
      REFERRED_TO_AGENCY = "referred_to_agency",
      INVESTIGATING_AGENCY = "investigating_agency",
      CURRENT_STATUS = "current_status"
    )
  ),
  accused = list(
    clear = c(
      LOG_NO = "complaint_id",
      ACCUSATION_ID = "accusation_id",
      FIRST_NAME = "first_name",
      MIDDLE_INITIAL = "middle_initial",
      LAST_NAME = "last_name",
      APPOINTED_DATE = "appointed",
      BIRTH_YEAR = "yob",
      STAR_NO = "star",
      RACE = "race",
      GENDER = "gender",
      UNIT_ASSIGNED_AT_COMPLAINT = "unit_at_complaint",
      CURRENT_UNIT_ASSIGNED = "current_unit",
      POSITION_AT_COMPLAINT = "position_at_complaint",
      CURRENT_POSITION = "current_position",
      EMPLOYEE_ON_DUTY = "on_duty",
      ACCUSED_ARRESTED = "arrested",
      INJURY_CONDITION = "injury_condition",
      ALLEGATION_CATEGORY_CD = "category_code",
      ALLEGATION_CATEGORY_DESC = "category",
      FINDING_CD = "finding",
      FINDING_DESC = "finding_stage",
      PENALTY_CD = "penalty",
      NO_OF_DAYS = "days",
      PENALTY_DESC = "penalty_label"
    ),
    cms = c(
      LOG_NO = "complaint_id",
      FIRST_NAME = "first_name",
      MIDDLE_INITIAL = "middle_initial",
      LAST_NAME = "last_name",
      BIRTH_YEAR = "yob",
      STAR_NO = "star",
      RACE = "race",
      GENDER = "gender",
      UNIT_ASSIGNED_AT_COMPLAINT = "unit_at_complaint",
      CURRENT_UNIT_ASSIGNED = "current_unit",
      POSITION_AT_COMPLAINT = "position_at_complaint",
      CURRENT_POSITION = "current_position",
      ACCUSED_ON_DUTY = "on_duty",
      ACCUSED_ARRESTED = "arrested",
      ACCUSED_INJURY_CONDITION = "injury_condition",
      ALLEGATION_CATEGORY_CODE = "category_code",
      ALLEGATION_CATEGORY = "category",
      RECOMMENDED_FINDING = "recommended_finding",
      FINAL_FINDING = "finding",
      RECOMMENDED_PENALTY = "recommended_penalty",
      FINAL_PENALTY = "final_penalty"
    )
  )
)

# The format of each date column, by system. Incident times add
# `time_format`.
date_formats <- list(
  clear = c(incident_date = "%m/%d/%Y", complaint_date = "%d-%b-%y", closed_date = "%d-%b-%y",
            suit_settled_date = "%d-%b-%y", appointed = "%d-%b-%y"),
  cms = c(incident_date = "%m/%d/%Y", complaint_date = "%m/%d/%Y", closed_date = "%m/%d/%Y",
          suit_settled_date = "%m/%d/%Y")
)
time_format <- "%I:%M %p"

#' The systems whose incident time of exactly 00:00 means an unknown time.
#' @export
midnight_unknown <- "clear"

#' Words that the accused files print in place of an officer's name, as
#' `officer$normalize()` leaves them. A first and last name that are both
#' among them identify no officer.
#' @export
placeholder_words <- c("N/A", "NA", "NONE", "NOT", "OFFICER", "POLICE", "PROVIDED", "UNK", "UNKNOWN",
                       "X")

#' The first CLEAR log whose `FINDING_DESC` and `PENALTY_DESC` are free-text
#' remarks (FOIA letter). Earlier logs give a coded stage label in them.
#' @export
remark_log <- 1000001

# The names that `FINDING_DESC` and `PENALTY_DESC` take, null from
# `remark_log`, so that a remark never leaves `scan()`.
remarks <- c("finding_stage", "penalty_label")

#' The CMS penalty codes, the three digits that begin each released penalty
#' (`NNN - LABEL`), in the vocabulary of the CLEAR accused file: `penalty` as
#' in `PENALTY_CD`, `days` as in `NO_OF_DAYS`, and `status` for an outcome
#' that CLEAR gives only as a label. An `N DAY SUSPENSION` is a suspension of
#' N days. Code 600 is released with and without the spaces around its
#' slashes, and its `status` has one spelling.
#' @export
cms_penalties <- data.frame(
  code = c("000", "001", "002", "003", "005", "007", "010", "015", "020", "025", "030", "100", "200",
           "400", "600"),
  penalty = c("VIOLATION NOTED", rep("SUSPENSION", 10), "REPRIMAND", "SUSPENSION", "SEPARATION",
              NA),
  days = c(NA, 1L, 2L, 3L, 5L, 7L, 10L, 15L, 20L, 25L, 30L, NA, NA, NA, NA),
  status = c(rep(NA, 12), "SUSPENDED OVER 30 DAYS", NA,
             "NO ACTION TAKEN / NOT SUSTAINED / EXONERATED / UNFOUNDED")
)

#' Domain label and ordered payload of `accused_id`, by system. The ID is
#' the first 24 lowercase hexadecimal characters of the SHA-256 digest of the
#' canonical string of `proc/assignment_id.R`.
#' @export
accused_label <- "CPAD complaint accused v1:"
#' @export
accused_fields <- list(
  clear = c("system", "complaint_id", "accusation_id"),
  cms = c("system", "complaint_id", "first_name", "middle_initial", "last_name", "yob", "star")
)

#' The files of `tables` ("case", "accused") of each system, named
#' `<system>_<table>`, as an importer's `path()`.
#' @export
path <- function(tables) {
  elements <- expand.grid(table = tables, system = systems, stringsAsFactors = FALSE)
  stats::setNames(
    Map(function(system, table) {
      data_files(file.path("complaint", system), sprintf("^%s_%s[.]csv$", system, stems[[table]]))
    }, elements$system, elements$table),
    paste0(elements$system, "_", elements$table)
  )
}

#' The raw columns of `table` in `system` that take the names `names`, or
#' all of them, with the names they take, as an importer's `columns()`.
#' @export
columns <- function(table, system, names = NULL) {
  all <- raw_columns[[table]][[system]]
  if (is.null(names)) all else all[all %in% names]
}

# A trimmed text column, null when blank.
trimmed <- function(name) {
  value <- pl$col(name)$str$strip_chars()
  pl$when(value$eq(""))$then(pl$lit(NA_character_))$otherwise(value)$alias(name)
}

# A date column parsed with `format`, moved back a century after 2022 when
# the format has a two-digit year.
parsed_date <- function(name, format) {
  date <- pl$col(name)$str$to_date(format = format, strict = FALSE)
  if (!grepl("%y", format, fixed = TRUE)) return(date$alias(name))
  pl$when(date$gt(as.Date("2022-12-31")))$then(date$dt$offset_by("-100y"))$otherwise(date)$alias(name)
}

# The rows of the CSV files `files` of `system` with the raw columns of
# `columns`, under the names they take, trimmed, with the system in `system`
# and the date columns parsed. With the incident date and time, the incident
# datetime is in `.incident_dt` where the time is known, and `.midnight`
# marks the rows whose time of exactly 00:00 the midnight rule makes unknown.
scan <- function(files, columns, system) {
  null_values <- if (identical(system, "cms")) "NULL"
  frame <- scan_columns(files, columns, infer_schema = FALSE, encoding = "utf8-lossy",
                        null_values = null_values)
  names <- unname(columns)
  frame <- frame$select(!!!lapply(names, trimmed))
  remarked <- intersect(remarks, names)
  if (length(remarked)) {
    early <- pl$col("complaint_id")$cast(pl$Int64, strict = FALSE)$lt(remark_log)
    frame <- frame$with_columns(!!!lapply(remarked, function(name) {
      pl$when(early)$then(pl$col(name))$otherwise(pl$lit(NA_character_))$alias(name)
    }))
  }
  formats <- date_formats[[system]]
  dates <- intersect(names(formats), names)
  timed <- list()
  if (all(c("incident_date", "incident_time") %in% names)) {
    dt <- pl$concat_str(pl$col("incident_date"), pl$lit(" "), pl$col("incident_time"))$
      str$to_datetime(format = paste(formats[["incident_date"]], time_format), strict = FALSE)$
      cast(pl$Datetime("us"))
    midnight <- if (system %in% midnight_unknown) {
      (dt$dt$hour()$eq(0L) & dt$dt$minute()$eq(0L))$fill_null(FALSE)
    } else {
      pl$lit(FALSE)
    }
    timed <- list(pl$when(!midnight)$then(dt)$alias(".incident_dt"), midnight$alias(".midnight"))
  }
  frame$with_columns(
    pl$lit(system)$alias("system"),
    !!!lapply(dates, function(name) parsed_date(name, formats[[name]])),
    !!!timed
  )
}

# The files of `table` of every system in `files`, read with the columns of
# `tables` (shaped like an importer's `columns()`) and stacked.
stacked <- function(files, tables, table) {
  frames <- lapply(systems, function(system) {
    element <- paste0(system, "_", table)
    scan(files[[element]], tables[[element]], system)
  })
  pl$concat(!!!frames, how = "diagonal")
}

#' The rows of the case files of every system in `files`, with the columns
#' of `tables` (shaped like an importer's `columns()`), stacked with `system`
#' and the dates parsed.
#' @export
case_rows <- function(files, tables) stacked(files, tables, "case")

#' The incident dates of each log of the case rows `case` (`case_rows()`),
#' by `system` and `complaint_id`. `incident_start` and `incident_end` are
#' the earliest and latest incident date of its rows. `dt` is the earliest
#' known time among its rows on `incident_start`, as a datetime, and null when
#' none of them has a known time. `midnight` is true when `dt` is null only
#' because the midnight rule makes the time of such a row unknown.
#' @export
incidents <- function(case) {
  date <- pl$col("incident_date")
  on_start <- date$eq(date$min())
  case$group_by("system", "complaint_id")$
    agg(
      date$min()$alias("incident_start"),
      date$max()$alias("incident_end"),
      pl$col(".incident_dt")$filter(on_start)$min()$alias("dt"),
      pl$col(".midnight")$filter(on_start)$any()$alias(".midnight")
    )$
    with_columns((pl$col("dt")$is_null() & pl$col(".midnight"))$alias("midnight"))$
    drop(".midnight")
}

#' The rows of the accused files of every system in `files`, with the
#' columns of `tables` (shaped like an importer's `columns()`), stacked with
#' `system`. The names and birth year are normalized, and a placeholder name
#' is null with `name_placeholder` true.
#' @export
accused_rows <- function(files, tables) {
  frame <- stacked(files, tables, "accused")
  names <- names(frame$collect_schema())
  frame <- officer$normalize(frame, intersect(c("first_name", "middle_initial", "last_name", "yob"), names))
  if (!all(c("first_name", "last_name") %in% names)) return(frame)
  word <- function(name) pl$col(name)$is_in(pl$lit(placeholder_words)$implode())$fill_null(FALSE)
  placeholder <- pl$col("name_placeholder")
  frame$
    with_columns((word("first_name") & word("last_name"))$alias("name_placeholder"))$
    with_columns(
      pl$when(placeholder)$then(pl$lit(NA_character_))$otherwise(pl$col("first_name"))$alias("first_name"),
      pl$when(placeholder)$then(pl$lit(NA_character_))$otherwise(pl$col("last_name"))$alias("last_name")
    )
}

#' Append `accused_id` to `frame`, which has `system` and the payload columns
#' of `accused_fields`, from the payload of each row's system.
#' @export
with_accused_id <- function(frame) {
  ids <- paste0(".accused_id_", names(accused_fields))
  for (i in seq_along(accused_fields)) {
    frame <- with_id(frame, ids[[i]], accused_label, accused_fields[[i]],
                     when = pl$col("system")$eq(names(accused_fields)[[i]]))
  }
  frame$with_columns(pl$coalesce(!!!ids)$alias("accused_id"))$drop(!!!ids)
}
