'.__module__.'

box::use(
  polars[pl],
  proc/utility[scan_columns, data_files, event_rows, parse_first]
)

#' Path to data
#' @export
path <- function() {
  list(
    p701162 = data_files("arrest/p701162"),
    p708085 = data_files("arrest/p708085")
  )
}

#' Raw columns of each packet, with the names they take
#' @export
columns <- function() {
  list(
    p701162 = c(
      `PO FIRST NAME`    = "first_name",
      `PO MIDDLE NAME`   = "middle_initial",
      `PO LAST NAME`     = "last_name",
      `PO RACE`          = "race",
      `PO GENDER`        = "gender",
      `ROLE`             = "role",
      `CB`               = "arrest_id",
      `RD`               = "rd",
      `ARREST DATE/TIME` = "dt",
      `ARRESTEE RACE`    = "civilian_race",
      `ARRESTEE AGE`     = "civilian_age",
      `ARRESTEE GENDER`  = "civilian_gender",
      `STATUTE`          = "statute",
      `CHARGE TYPE`      = "charge_type"
    ),
    p708085 = c(
      `CB NO`            = "arrest_id",
      `DATETIME`         = "dt",
      `EMPLOYEE ROLE`    = "role",
      `FIRST NAME`       = "first_name",
      `LAST NAME`        = "last_name",
      `APPOINTED DATE`   = "appointed",
      `YOB`              = "yob"
    )
  )
}

#' Columns that are not text
#' @export
types <- function() {
  list(civilian_age = pl$Float64, yob = pl$Int32)
}

#' Scan csv with schema, wrangle, and create identifier
query <- function(x, columns) {
  scan_columns(x, columns, types())$
    filter(
      pl$col("arrest_id")$ne("J")
    )$
    with_columns(
      parse_first("dt", c("%d-%b-%Y %H:%M", "%Y-%m-%d %H:%M:%S"), "datetime")
    )$
    unique()
}

#' Execute read, bind, filter and write dataset
#' @export
build <- function(files = path()) {
  tables <- columns()
  rows <- query(files$p701162, tables$p701162)$
    join(
      other = query(files$p708085, tables$p708085),
      on = c(
        "arrest_id",
        "dt",
        "role",
        "last_name",
        "first_name"
      ),
      how = "left"
    )$
    with_columns(
      pl$
        col("appointed")$
        str$strptime(
          pl$Date,
          format = "%Y-%m-%d",
          strict = FALSE
        )
    )
  event_rows(rows, "arrest$build()")
}
