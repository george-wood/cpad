'.__module__.'

#' The use-of-force (TRR) files of the four releases, as the force importers
#' read them: `import/force.R`, `import/force_action.R`,
#' `import/force_charge.R` and, through `import/force.R`,
#' `import/complaint_force.R`. Each release is one packet under `raw/trr/`,
#' and each importer reads the report file (`report`), the action file
#' (`action`) or the charge file (`charge`) of each release, or several of
#' them. Every row takes the release of its file in `release`.
#'
#' - The report file of each packet is `_0`, except in p583646, where it is
#'   `_1`. The action file is `_2` and the charge file `_4`.
#' - The release order, from the newest to the oldest, is the `releases`
#'   rule of the force source in `proc/spec.R`.
#' - A boolean is true for the tokens of `true_tokens`, false for any other
#'   token, and null when blank.
#' - Every text column loses its leading and trailing whitespace, and a value
#'   with nothing left is null, except the columns of `untrimmed`
#'   (`trimmed()`).
#' - p456008 holds reports of p583646 a second time, under the p583646 ID plus
#'   2,000,000 (`copy`). Such a copy takes the ID of its p583646 report in
#'   every force table: it is the same report in an older release.

box::use(
  polars[pl],
  proc/releases[newest_release = newest],
  proc/spec,
  proc/utility[data_files, event_rows, parse_first, scan_columns, yob_lower]
)

# The release rule of the force source in `proc/spec.R`.
rule <- spec$get("force")$releases

#' The releases of the force source, from the newest to the oldest.
#' @export
releases <- rule$order

# The packets of the releases and the file of each table in them.
packets <- file.path("trr", sort(releases, method = "radix"))
patterns <- c(report = "_0[.]csv$|^p583646_1[.]csv$", action = "_2[.]csv$", charge = "_4[.]csv$")

# The raw columns of each table, with the names they take.
raw_columns <- list(
  report = c(
    TRR_REPORT_ID = "force_id",
    RD_NO = "rd",
    CR_NO_OBTAINED = "cr",
    SUBJECT_CB_NO = "cb",
    SUBJECT_IR_NO = "ir",
    EVENT_NO = "event",
    BEAT = "beat",
    BLK = "block",
    DIR = "street_direction",
    STN = "street",
    LOC = "location",
    DATETIME = "dt",
    DTE = "date",
    TMEMIL = "time",
    INDOOR_OR_OUTDOOR = "outdoor",
    LIGHTING_CONDITION = "lighting_condition",
    WEATHER_CONDITION = "weather_condition",
    NOTIFY_OEMC = "notify_oemc",
    NOTIFY_DIST_SERGEANT = "notify_district_sergeant",
    NOTIFY_OP_COMMAND = "notify_operational_command",
    NOTIFY_DET_DIV = "notify_detective_division",
    NUMBER_OF_WEAPONS_DISCHARGED = "weapons_discharged",
    PARTY_FIRED_FIRST = "party_fired_first",
    POLAST = "last_name",
    POFIRST = "first_name",
    POMI = "middle_initial",
    POGNDR = "gender",
    PORACE = "race",
    POYRofBIRTH = "yob",
    POAGE = "age",
    APPOINTED_DATE = "appointed",
    UNITASSG = "assigned_unit",
    UNITDETAIL = "assigned_unit_detail",
    ASSGNBEAT = "assigned_beat",
    RANK = "rank",
    DUTYSTATUS = "duty_status",
    POINJURED = "officer_injured",
    MEMBER_IN_UNIFORM = "in_uniform",
    CURRRANK = "current_rank",
    CURRUNIT = "current_unit",
    CURRBEATASSG = "current_beat",
    SUBGNDR = "civilian_gender",
    SUBRACE = "civilian_race",
    SUBYEARDOB = "civilian_yob",
    SUBAGE = "civilian_age",
    SUBJECT_ARMED = "civilian_armed",
    SUBJECT_INJURED = "civilian_injured",
    SUBJECT_ALLEGED_INJURY = "civilian_alleged_injury",
    TRR_CREATED = "report_created",
    POLICYCOMPLIANCE = "policy_compliance"
  ),
  action = c(
    TRR_REPORT_ID = "force_id",
    PERSON = "person",
    `Resistance Type` = "resistance_type",
    ACTION = "action",
    OTHERDESCR = "description"
  ),
  charge = c(
    TRR_REPORT_ID = "force_id",
    SUBJECT_CB_NO = "cb",
    RD_NO = "rd",
    STATUTE = "statute",
    DESCR = "description"
  )
)

#' Columns that are not text, by the name they take
#' @export
types <- list(
  weapons_discharged = pl$Int32,
  yob = pl$Int32,
  age = pl$Int32,
  civilian_yob = pl$Int32,
  civilian_age = pl$Int32
)

# The boolean columns of the report file.
booleans <- c("notify_oemc", "notify_district_sergeant", "notify_operational_command",
              "notify_detective_division", "duty_status", "officer_injured", "in_uniform",
              "civilian_armed", "civilian_injured", "civilian_alleged_injury")

#' The tokens of a boolean column that read as true. The releases write
#' `True` and `False` (p046360, p456008, p583646), `Y` and `N` (p461899), and
#' in p461899 `Yes` and `No` for the officer's injury and the subject's armed
#' and injury columns.
#' @export
true_tokens <- c("Y", "Yes", "True", "TRUE")

#' The text columns that keep their released value, by the name they take.
#' The officer's names feed the officer lookup, which cleans them itself.
#' @export
untrimmed <- c("last_name", "first_name", "middle_initial")

# `frame` with every text column outside `untrimmed` without its leading and
# trailing whitespace, of any kind, and null where nothing is left. Whitespace
# inside a value stays. A column of another type is left as it is, so the
# report rows take the rule after the parsing, which reads the released
# values.
trimmed <- function(frame) {
  schema <- frame$collect_schema()
  text <- names(schema)[vapply(names(schema), function(name) schema[[name]]$eq(pl$String), logical(1))]
  frame$with_columns(!!!lapply(setdiff(text, untrimmed), function(name) {
    value <- pl$col(name)$str$strip_chars()
    pl$when(value$ne(""))$then(value)$alias(name)
  }))
}

#' The copy rule. A report of `release` is a copy of a report of `of` when
#' its ID is `offset` or more, `of` has a report with the ID `offset` lower,
#' and the two agree in every column of `agree`, null equal to null, as the
#' importer parses them. These are the columns in which the releases of one
#' report agree (`releases` in `proc/spec.R`): the RD, CB and event numbers,
#' the date and time and the beat, which identify the incident. The officer's
#' names and the coded fields are left out: a copy can name the officer where
#' `of` redacts the name, and it codes the place and the conditions.
#' @export
copy <- list(release = "p456008", of = "p583646", offset = 2000000L, agree = rule$agree)

#' The files of `tables` ("report", "action", "charge") of every release, as
#' an importer's `path()`.
#' @export
path <- function(tables) {
  stats::setNames(lapply(tables, function(table) data_files(packets, patterns[[table]])), tables)
}

#' The raw columns of `tables`, with the names they take, as an importer's
#' `columns()`.
#' @export
columns <- function(tables) raw_columns[tables]

#' The release of a file, from its name, or NA when the name begins with no
#' packet.
#' @export
release <- function(file) {
  name <- basename(file)
  if (grepl("^p[0-9]+_", name)) sub("_.*$", "", name) else NA_character_
}

# The rows of the CSV files `files` of `table`, stacked, with the release of
# each file in `release` after `force_id`.
scan <- function(files, table) {
  frames <- lapply(files, function(file) {
    scan_columns(file, raw_columns[[table]], types)$with_columns(pl$lit(release(file))$alias("release"))
  })
  frame <- pl$concat(!!!frames, how = "diagonal")
  first <- c("force_id", "release")
  frame$select(!!!first, !!!setdiff(names(frame$collect_schema()), first))
}

#' The rows of the report files `files`, one per report and release, parsed:
#' the booleans, the appointment date, the event time `dt` and the creation
#' time, with `yob_lower` for the asof UID join when the birth year is
#' missing, and then trimmed (`trimmed()`). The copies keep their released ID
#' (`copies()`).
#' @export
reports <- function(files) {
  rows <- scan(files, "report")$
    with_columns(
      pl$col(booleans)$is_in(pl$lit(true_tokens)$implode()),
      # dates
      parse_first("appointed", c("%Y-%m-%d", "%Y/%m/%d", "%Y-%b-%d")),
      pl$coalesce(
        parse_first("dt", "%Y-%b-%d %H%M", "datetime"),
        parse_first(
          pl$concat_str(pl$col("time")$str$zfill(4), pl$col("date")),
          c("%H%M%Y-%m-%d", "%H%M%Y/%m/%d"),
          "datetime"
        )
      ),
      pl$col("report_created")$
        str$to_datetime(format = "%Y-%m-%dT%H:%M:%S", strict = FALSE)
    )$
    with_columns(
      pl$
        when(
          pl$col("yob")$is_null()
        )$
        then(
          yob_lower()
        )$
        otherwise(
          pl$col("yob")
        )$
        alias("yob_lower")
    )$
    drop(
      c("date", "time")
    )
  trimmed(rows)
}

#' The copies among the report rows `reports` (`reports()`): the released ID
#' of each copy in `force_id`, and the ID of its report in `copy$of` in
#' `.original`.
#' @export
copies <- function(reports) {
  id <- pl$col("force_id")$cast(pl$Int64, strict = FALSE)
  copied <- reports$
    filter(pl$col("release")$eq(copy$release) & id$ge(copy$offset))$
    select("force_id", id$sub(copy$offset)$alias(".id"), !!!copy$agree)
  originals <- reports$
    filter(pl$col("release")$eq(copy$of))$
    select(pl$col("force_id")$alias(".original"), id$alias(".id"), !!!copy$agree)
  copied$join(originals, on = c(".id", copy$agree), how = "inner", nulls_equal = TRUE)$
    select("force_id", ".original")
}

#' `frame`, rows of the files of one table with `release`, with the ID of each
#' copy in `copies` (`copies()`) replaced by the ID of its report in
#' `copy$of`.
#' @export
renumber <- function(frame, copies) {
  copied <- copies$with_columns(pl$lit(copy$release)$alias("release"))
  frame$
    join(copied, on = c("force_id", "release"), how = "left")$
    with_columns(pl$coalesce(".original", "force_id")$alias("force_id"))$
    drop(".original")
}

#' The report rows of the report files `files`, one per report and release,
#' with the copies under the ID of their report in `copy$of`, and without the
#' rows that have no event time (`event_rows()`).
#' @export
report_rows <- function(files) {
  rows <- reports(files)
  event_rows(renumber(rows, copies(rows)), "force$build()")
}

#' The rows of the files `files` of `table` ("action", "charge") with
#' `release`, trimmed (`trimmed()`), with the copies among the report rows
#' `reports` (`reports()`) under the ID of their report in `copy$of`.
#' @export
detail_rows <- function(files, table, reports) renumber(trimmed(scan(files, table)), copies(reports))

#' The rows of `frame`, with `force_id` and `release`, from the newest release
#' of each report among its rows.
#' @export
newest <- function(frame) newest_release(frame, "force_id", rule)
