'.__module__.'

#' The police complaint files of the two systems, as the complaint importers
#' read them: `import/complaint.R`, `import/complaint_accused.R`,
#' `import/complaint_allegation.R`, `import/complaint_penalty.R` and
#' `import/complaint_force.R`. CLEAR holds the complaints made until
#' 2019-02-10 and CMS those made from 2019-02-11. Each importer reads the
#' case file (`case`), the accused file (`accused`), or both, of each system,
#' and stacks the systems with the column `system`. The importers of the
#' people of a complaint, `import/complaint_witness.R`,
#' `import/complaint_investigator.R`, `import/complaint_complainant.R`,
#' `import/complaint_subject.R` and `import/complaint_civilian_witness.R`,
#' each read one file of each system (`listed`), its department witnesses
#' (`witness`), investigators (`investigator`), complainants
#' (`complainant`), subjects (`subject`) or civilian witnesses
#' (`civilian_witness`). `import/complaint.R` also reads the logs of the
#' accused file and of the rows of these files that record someone, for the
#' complaints that the case file lacks.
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
#' - The files of the people of a complaint list every log of their system,
#'   and a log without such a person has one row with nothing but its log
#'   number. A row with every column other than the log empty records no one
#'   and is left out (`listed_rows()`). Their dates, birth years and ages
#'   must parse, or the build stops.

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
stems <- c(case = "case_info", accused = "accused", witness = "cpd_witness", investigator = "investigator",
           complainant = "complainant", subject = "subject", civilian_witness = "civilian_witness")

#' The tables of the people of a complaint, each one file of each system.
#' @export
listed <- c("witness", "investigator", "complainant", "subject", "civilian_witness")

# The raw columns of each file, with the names they take, by table and
# system. The narrative, the days to closure and the CMS appointment date of
# the accused and witness files, a corrupt constant, are not read. The TRR,
# CB and RD numbers of the CLEAR case file are read by
# `import/complaint_force.R` alone, under the names that `import/force.R`
# gives them. The employee number of the CLEAR witness file is read only by
# the officer lookup, as evidence (`proc/officer.R`). The people who are not
# department members take the prefix `civilian_`, as in the other sources.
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
  ),
  witness = list(
    clear = c(
      LOG_NO = "complaint_id",
      FIRST_NAME = "first_name",
      MIDDLE_NAME = "middle_initial",
      LAST_NAME = "last_name",
      RACE = "race",
      GENDER = "gender",
      BIRTH_YEAR = "yob",
      APPOINTED_DATE = "appointed",
      UNIT_ASSIGNED_AT_COMPLAINT = "unit_at_complaint",
      CURRENT_UNIT_ASSIGNED = "current_unit",
      POSITION_AT_COMPLAINT = "position_at_complaint",
      CURRENT_POSITION = "current_position"
    ),
    cms = c(
      LOG_NO = "complaint_id",
      FIRST_NAME = "first_name",
      MIDDLE_INITIAL = "middle_initial",
      LAST_NAME = "last_name",
      RACE = "race",
      GENDER = "gender",
      BIRTH_YEAR = "yob",
      UNIT_ASSIGNED_AT_COMPLAINT = "unit_at_complaint",
      CURRENT_UNIT_ASSIGNED = "current_unit",
      POSITION_AT_COMPLAINT = "position_at_complaint",
      CURRENT_POSITION = "current_position"
    )
  ),
  investigator = list(
    clear = c(
      LOG_NO = "complaint_id",
      FIRST_NAME = "first_name",
      MIDDLE_INITIAL = "middle_initial",
      LAST_NAME = "last_name",
      STAR_NO = "star",
      RACE = "race",
      GENDER = "gender",
      AGENCY = "agency",
      BIRTH_YEAR = "yob",
      UNIT_ASSIGNED_AT_COMPLAINT = "unit_at_complaint",
      CURRENT_UNIT_ASSIGNED = "current_unit",
      INVESTIGATOR_TYPE = "investigator_type",
      CURRENT_POSITION = "current_position",
      APPOINTED_DATE = "appointed",
      ASSIGN_DATETIME = "assigned"
    ),
    cms = c(
      LOG_NO = "complaint_id",
      FIRST_NAME = "first_name",
      MIDDLE_INITIAL = "middle_initial",
      LAST_NAME = "last_name",
      STAR_NO = "star",
      RACE = "race",
      GENDER = "gender",
      AGENCY = "agency",
      BIRTH_YEAR = "yob",
      CURRENT_UNIT_ASSIGNED = "current_unit",
      CURRENT_POSITION = "current_position",
      APPOINTED_DATE = "appointed",
      ASSIGN_DATETIME = "assigned"
    )
  ),
  complainant = list(
    clear = c(LOG_NO = "complaint_id", RACE = "civilian_race", GENDER = "civilian_gender",
              BIRTH_YEAR = "civilian_yob"),
    cms = c(LOG_NO = "complaint_id", RACE = "civilian_race", GENDER = "civilian_gender",
            BIRTH_YEAR = "civilian_yob")
  ),
  subject = list(
    clear = c(LOG_NO = "complaint_id", RACE = "civilian_race", GENDER = "civilian_gender",
              BIRTH_YEAR = "civilian_yob", INJURY_CONDITION = "civilian_injury_condition"),
    cms = c(LOG_NO = "complaint_id", RACE = "civilian_race", GENDER = "civilian_gender",
            BIRTH_YEAR = "civilian_yob", INJURY_CONDITION = "civilian_injury_condition")
  ),
  civilian_witness = list(
    clear = c(LOG_NO = "complaint_id", RACE = "civilian_race", GENDER = "civilian_gender",
              BIRTH_YEAR = "civilian_yob", AGE = "civilian_age"),
    cms = c(LOG_NO = "complaint_id", RACE = "civilian_race", GENDER = "civilian_gender",
            BIRTH_YEAR = "civilian_yob", AGE = "civilian_age")
  )
)

# The format of each date column, by system. Incident times add
# `time_format`. The investigator's assignment (`ASSIGN_DATETIME`) is a date
# in both systems, without a time of day.
date_formats <- list(
  clear = c(incident_date = "%m/%d/%Y", complaint_date = "%d-%b-%y", closed_date = "%d-%b-%y",
            suit_settled_date = "%d-%b-%y", appointed = "%d-%b-%y", assigned = "%d-%b-%y"),
  cms = c(incident_date = "%m/%d/%Y", complaint_date = "%m/%d/%Y", closed_date = "%m/%d/%Y",
          suit_settled_date = "%m/%d/%Y", appointed = "%m/%d/%Y", assigned = "%m/%d/%Y")
)
time_format <- "%I:%M %p"

# The columns of the people of a complaint that hold whole numbers: a birth
# year or an age. The officer's birth year is normalized as the UID join
# compares it (`officer$normalize()`), and the others are read as integers.
whole_numbers <- c("yob", "civilian_yob", "civilian_age")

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

# Stop when a value of a date column of `dates`, in the format of `formats`,
# or of a column of `whole_numbers` in `frame` does not parse, naming the
# columns and the number of such values of `system`.
check_parsed <- function(frame, dates, formats, system) {
  wholes <- intersect(whole_numbers, names(frame$collect_schema()))
  unparsed <- c(
    lapply(dates, function(name) pl$col(name)$is_not_null() & parsed_date(name, formats[[name]])$is_null()),
    lapply(wholes, function(name) pl$col(name)$is_not_null() & !pl$col(name)$str$contains("^[0-9]+$"))
  )
  if (!length(unparsed)) return(invisible(NULL))
  columns <- c(dates, wholes)
  n <- unlist(as.data.frame(frame$select(!!!unname(Map(function(x, name) x$sum()$alias(name), unparsed,
                                                       columns)))$collect()))
  if (any(n > 0)) {
    stop(sprintf("proc/complaint_files.R: %s of %s do not parse.",
                 paste(sprintf("%d values of `%s`", n[n > 0], names(n)[n > 0]), collapse = " and "), system),
         call. = FALSE)
  }
  invisible(NULL)
}

# The rows of the CSV files `files` of `system` with the raw columns of
# `columns`, under the names they take, trimmed, with the system in `system`
# and the date columns parsed. With the incident date and time, the incident
# datetime is in `.incident_dt` where the time is known, and `.midnight`
# marks the rows whose time of exactly 00:00 the midnight rule makes unknown.
# With `strict`, a date, birth year or age that does not parse stops the
# build (`check_parsed()`).
scan <- function(files, columns, system, strict = FALSE) {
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
  if (strict) check_parsed(frame, dates, formats, system)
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
# `tables` (shaped like an importer's `columns()`) and stacked, with `strict`
# as in `scan()`.
stacked <- function(files, tables, table, strict = FALSE) {
  frames <- lapply(systems, function(system) {
    element <- paste0(system, "_", table)
    scan(files[[element]], tables[[element]], system, strict = strict)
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
accused_rows <- function(files, tables) officer_rows(stacked(files, tables, "accused"))

#' The logs that the files of `table` of every system in `files` name, read
#' with the columns of `tables` (shaped like an importer's `columns()`), each
#' once, by `system` and `complaint_id`. A row with nothing but its log
#' number names its log.
#' @export
named_logs <- function(files, tables, table) {
  stacked(files, tables, table)$
    select("system", "complaint_id")$
    filter(pl$col("complaint_id")$is_not_null())$
    unique()
}

#' The logs of the rows of the files of `table`, one of `listed`, of every
#' system in `files` that record someone, read with the columns of `tables`
#' (shaped like an importer's `columns()`): the logs of the rows that
#' `listed_rows()` keeps, each once, by `system` and `complaint_id`.
#' @export
valued_logs <- function(files, tables, table) {
  frame <- stacked(files, tables, table)
  frame$
    filter(!empty_row(names(frame$collect_schema())) & pl$col("complaint_id")$is_not_null())$
    select("system", "complaint_id")$
    unique()
}

# Whether every column of a row of the files of the people of a complaint
# with the columns `names`, other than the log and the system, is null: a row
# that records no one.
empty_row <- function(names) {
  pl$all_horizontal(!!!lapply(setdiff(names, c("complaint_id", "system")), function(name) {
    pl$col(name)$is_null()
  }))
}

#' The rows of the files of `table`, one of `listed`, of every system in
#' `files`, with the columns of `tables` (shaped like an importer's
#' `columns()`), stacked with `system`, the dates parsed and a civilian's
#' birth year and age as integers. A date, birth year or age that does not
#' parse stops the build. A row whose columns other than the log are all
#' empty records no one and is left out. The names and birth year of an
#' officer are normalized, and a placeholder name is null with
#' `name_placeholder` true, as in `accused_rows()`.
#' @export
listed_rows <- function(files, tables, table) {
  frame <- stacked(files, tables, table, strict = TRUE)
  names <- names(frame$collect_schema())
  frame <- frame$filter(!empty_row(names))$
    with_columns(!!!lapply(intersect(setdiff(whole_numbers, "yob"), names), function(name) {
      pl$col(name)$cast(pl$Int32)
    }))
  if ("first_name" %in% names) officer_rows(frame) else frame
}

#' Counts for `validation.md` of the files of `table`, one of `listed`, by
#' system: the rows read and the rows left out because every column other
#' than the log is empty (`listed_rows()`). A named vector, each name the
#' system and what it counts.
#' @export
listed_tally <- function(files, tables, table) {
  frame <- stacked(files, tables, table)
  names <- names(frame$collect_schema())
  n <- as.data.frame(frame$group_by("system")$
    agg(pl$len()$cast(pl$Float64)$alias("read"), empty_row(names)$sum()$cast(pl$Float64)$alias("empty"))$
    collect())
  count <- function(system, column) as.numeric(sum(n[[column]][n$system == system]))
  stats::setNames(
    unlist(lapply(systems, function(system) c(count(system, "read"), count(system, "empty")))),
    unlist(lapply(systems, function(system) {
      sprintf("%s: %s", system, c("rows read", "rows left out: nothing but the log number"))
    }))
  )
}

# `frame` with the officer's names and birth year normalized as the UID join
# compares them (`officer$normalize()`), and a name whose first and last
# names are both `placeholder_words` null, with `name_placeholder` true.
officer_rows <- function(frame) {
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
