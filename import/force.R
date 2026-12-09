'.__module__.'

box::use(
  polars[pl],
  proc/utility[scan_columns, data_files, event_rows, parse_first, yob_lower]
)

#' Path to data. The report file of each packet is `_0`, except in p583646,
#' where it is `_1`.
#' @export
path <- function() {
  packets <- file.path("trr", c("p046360", "p456008", "p461899", "p583646"))
  list(
    report = data_files(packets, "_0[.]csv$|^p583646_1[.]csv$"),
    action = data_files(packets, "_2[.]csv$")
  )
}

#' Raw columns of the report and action files, with the names they take
#' @export
columns <- function() {
  list(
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
    )
  )
}

#' Columns that are not text
#' @export
types <- function() {
  list(
    weapons_discharged = pl$Int32,
    yob = pl$Int32,
    age = pl$Int32,
    civilian_yob = pl$Int32,
    civilian_age = pl$Int32
  )
}

#' Read the data, apply schema, and write dataset.
#'
#' The `dt` filter at the bottom is a canary: a high dropout rate signals
#' upstream schema drift (e.g. a packet whose date columns aren't covered by
#' `columns()`).
#' @export
build <- function(files = path()) {
  tables <- columns()
  scan_files <- function(x, table) {
    pl$concat(!!!lapply(x, \(file) scan_columns(file, table, types())), how = "diagonal")
  }
  rows <- scan_files(files$report, tables$report)$
    with_columns(
      pl$
        col(
          c("notify_oemc",
            "notify_district_sergeant",
            "notify_operational_command",
            "notify_detective_division",
            "duty_status",
            "officer_injured",
            "in_uniform",
            "civilian_armed",
            "civilian_injured",
            "civilian_alleged_injury")
        )$
        is_in(
          pl$lit(c("Y", "True", "TRUE"))$implode()
        ),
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
    )$
    unique()$
    join(
      other = scan_files(files$action, tables$action)$unique(),
      on = "force_id",
      how = "left"
    )

  event_rows(rows, "force$build()")
}
