'.__module__.'

#' The use-of-force (TRR) files of the four releases, as the force importers
#' read them: `import/force.R`, `import/force_action.R`,
#' `import/force_charge.R`, `import/force_weapon.R`,
#' `import/force_discharge.R`, `import/force_review.R`,
#' `import/force_status.R` and, through `import/force.R`,
#' `import/complaint_force.R`. Each release is one packet under `raw/trr/`,
#' and each importer reads the report file (`report`), the action file
#' (`action`), the charge file (`charge`), the subject weapon file (`weapon`),
#' the discharge file (`discharge`), the status file (`status`) or the review
#' file (`review`) of each release, or several of them. Every row takes the
#' release of its file in `release`.
#'
#' - The report file of each packet is `_0`, except in p583646, where it is
#'   `_1`. The action file is `_2`, the discharge file `_3`, the charge file
#'   `_4`, the subject weapon file `_5` and the status file `_6`. The review
#'   file is `_7` of p583646 only: the `_7` of the older packets holds release
#'   notes.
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
#' - A row of the weapon, discharge, status or review file whose report is in
#'   no report file refers to no report and is left out (`reported()`).
#' - A free-text value of these files that holds a line break is null
#'   (`one_line()`).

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
patterns <- c(report = "_0[.]csv$|^p583646_1[.]csv$", action = "_2[.]csv$", charge = "_4[.]csv$",
              discharge = "_3[.]csv$", weapon = "_5[.]csv$", status = "_6[.]csv$",
              review = "^p583646_7[.]csv$")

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
  ),
  # In the order of the older releases' file. p583646 lacks
  # `WEAPON_TYPE_DESCR`, `FIREARM_BARREL_LENGTH` and `FIREARM_CALIBER`.
  discharge = c(
    TRR_REPORT_ID = "force_id",
    WEAPON_TYPE = "weapon_type",
    WEAPON_TYPE_DESCR = "description",
    FIREARM_MAKE = "make",
    FIREARM_MODEL = "model",
    FIREARM_BARREL_LENGTH = "barrel_length",
    FIREARM_CALIBER = "caliber",
    TOTAL_NUMBER_OF_SHOTS = "shots",
    FIREARM_RELOADED = "reloaded",
    NUMBER_OF_CATDRIDGE_RELOADED = "cartridges_reloaded",
    HANDGUN_WORN_TYPE = "handgun_worn",
    HANDGUN_DRAWN_TYPE = "handgun_drawn",
    METHOD_USED_TO_RELOAD = "reload_method",
    SIGHT_USED = "sight_used",
    PROTECTIVE_COVER_USED = "protective_cover",
    DISCHARGE_DISTANCE = "distance",
    OBJECT_STRUCK_OF_DISCHARGE = "object_struck",
    DISCHARGE_POSITION = "position"
  ),
  # p583646 lacks `FIREARM_CALIBER`.
  weapon = c(
    TRR_REPORT_ID = "force_id",
    WEAPON_TYPE = "weapon_type",
    FIREARM_CALIBER = "caliber",
    WEAPON_DESCRIPTION = "description"
  ),
  # The columns of both layouts. The older releases lack `TRR_STATUS`, `MI`,
  # `UNIT_AT_INCIDENT` and `YEAROFBIRTH`, and p583646 lacks `STAR` and
  # `MEMBERAGE`. The names take their labels here, and p583646 swaps them
  # (`swap` in `import/force_status.R`).
  status = c(
    TRR_REPORT_ID = "force_id",
    STATUS = "status",
    TRR_STATUS = "trr_status",
    STATDATETIME = "dt",
    FIRST_NME = "first_name",
    MI = "middle_initial",
    LAST_NME = "last_name",
    STAR = "star",
    RANK = "rank",
    UNIT_AT_INCIDENT = "unit",
    SEX = "gender",
    MEMBERRACE = "race",
    MEMBERAGE = "age",
    YEAROFBIRTH = "yob",
    APPOINTED_DATE = "appointed"
  ),
  review = c(
    TRR_REPORT_ID = "force_id",
    DISTRICT_MEM_RECOMMEND = "district_member",
    DISTRICT_SUP_RECOMMEND = "district_supervisor",
    FRUREC = "fru",
    FRURECDISTACTIONS = "fru_district_actions",
    FRURECEDUCATIONTRAIN = "fru_education_training",
    REVPANELREC = "review_panel"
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
#' The officer's names feed the officer lookup, which cleans them itself, and
#' the UID join cleans the names of the members in the status files alike.
#' @export
untrimmed <- c("last_name", "first_name", "middle_initial")

#' `frame` with every text column outside `untrimmed` without its leading and
#' trailing whitespace, of any kind, and null where nothing is left. Whitespace
#' inside a value stays. A column of another type is left as it is, so the
#' report rows take the rule after the parsing, which reads the released
#' values. `import/force_public.R` applies it to the public reports.
#' @export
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

#' The files of `tables` ("report", "action", "charge", "discharge",
#' "weapon", "status", "review") of every release, as an importer's `path()`.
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

#' The rows of the files `files` of `table` ("action", "charge", "discharge",
#' "weapon", "status", "review") with `release`, trimmed (`trimmed()`), with
#' the copies among the report rows `reports` (`reports()`) under the ID of
#' their report in `copy$of`.
#' @export
detail_rows <- function(files, table, reports) renumber(trimmed(scan(files, table)), copies(reports))

#' `frame`, rows of `detail_rows()`, with `.listed`: true where the report
#' file of the row's release lists its report, false where only the report
#' file of another release does, and null where no report file of `reports`
#' (`reports()`) does. Each copy has the ID of its report in `copy$of`.
#' @export
listed <- function(frame, reports) {
  ids <- renumber(reports, copies(reports))$select("force_id", "release")$unique()
  frame$
    join(ids$with_columns(pl$lit(TRUE)$alias(".own")), on = c("force_id", "release"), how = "left")$
    join(ids$select("force_id")$unique()$with_columns(pl$lit(FALSE)$alias(".other")), on = "force_id",
         how = "left")$
    with_columns(pl$coalesce(".own", ".other")$alias(".listed"))$
    drop(".own", ".other")
}

#' The rows of `frame`, rows of `detail_rows()`, whose report is in a report
#' file of `reports` (`reports()`). A row whose report is in no report file
#' cannot refer to a report, so it is left out. Stops, naming `label`, when
#' the report of a row is only in the report file of another release.
#' @export
reported <- function(frame, reports, label) {
  rows <- listed(frame, reports)
  elsewhere <- as.data.frame(rows$filter(!pl$col(".listed"))$select(pl$len())$collect())[[1L]]
  if (elsewhere > 0) {
    stop(sprintf("%s: %d rows have a report that only the report file of another release lists.", label,
                 elsewhere), call. = FALSE)
  }
  rows$filter(pl$col(".listed"))$drop(".listed")
}

#' Counts of `frame`, rows of `listed()` from the files `files`, for an
#' importer's `tally()`: for each release of `files`, from the newest, the rows
#' read, the rows left out because their report is in no report file
#' (`reported()`), and each count of `counts`, a list of expressions named by
#' what they count. A named vector, each name the release and what it counts.
#' @export
tally <- function(frame, files, counts = list()) {
  counts <- c(list(`rows read` = pl$len(), `rows left out: report in no report file` =
                     pl$col(".listed")$is_null()$sum()), counts)
  n <- as.data.frame(frame$group_by("release")$agg(!!!lapply(names(counts), function(name) {
    counts[[name]]$cast(pl$Float64)$alias(name)
  }))$collect())
  read <- releases[releases %in% vapply(files, release, character(1))]
  unlist(lapply(read, function(r) {
    value <- vapply(names(counts), function(name) {
      x <- n[[name]][n$release == r]
      if (length(x)) x else 0
    }, numeric(1))
    stats::setNames(value, sprintf("%s: %s", r, names(counts)))
  }))
}

#' Whether the text column `name` holds a line break, a line feed or a
#' carriage return.
#' @export
broken <- function(name) pl$col(name)$str$contains("[\n\r]")

#' `frame` with each column of `columns` null where its value holds a line
#' break (`broken()`). Run on trimmed values (`trimmed()`), the rule nulls only
#' a text of more than one line, not one that a line break merely ends.
#' @export
one_line <- function(frame, columns) {
  frame$with_columns(!!!lapply(columns, function(name) pl$when(!broken(name))$then(pl$col(name))$alias(name)))
}

#' The rows of `frame`, with `force_id` and `release`, from the newest release
#' of each report among its rows.
#' @export
newest <- function(frame) newest_release(frame, "force_id", rule)
