'.__module__.'

box::use(
  polars[pl],
  proc/utility[scan_aliased, data_files]
)

#' Path to data
#' @export
path <- function() {
  list(
    p701162 = data_files("arrest/p701162"),
    p708085 = data_files("arrest/p708085")
  )
}

#' Define the schema
get_schema <- function() {
  list(
    # p701162
    `PO FIRST NAME` = pl$String,
    `PO MIDDLE NAME` = pl$String,
    `PO LAST NAME` = pl$String,
    `PO RACE` = pl$String,
    `PO GENDER` = pl$String,
    `ROLE` = pl$String,
    `CB` = pl$String,
    `RD` = pl$String,
    `ARREST DATE/TIME` = pl$String,
    `ARRESTEE RACE` = pl$String,
    `ARRESTEE AGE` = pl$Float64,
    `ARRESTEE GENDER` = pl$String,
    `STATUTE` = pl$String,
    `CHARGE TYPE` = pl$String,
    # p708085
    `CB NO` = pl$String,
    `DATETIME` = pl$String,
    `EMPLOYEE ROLE` = pl$String,
    `FIRST NAME` = pl$String,
    `LAST NAME` = pl$String,
    `APPOINTED DATE` = pl$String,
    `YOB` = pl$Int32
  )
}

#' Alias for column names
alias <- function() {
  list(
    # p701162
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
    `CHARGE TYPE`      = "charge_type",
    # p708085
    `CB NO`            = "arrest_id",
    `DATETIME`         = "dt",
    `EMPLOYEE ROLE`    = "role",
    `FIRST NAME`       = "first_name",
    `LAST NAME`        = "last_name",
    `APPOINTED DATE`   = "appointed",
    `YOB`              = "yob"
  )
}

#' Scan csv with schema, wrangle, and create identifier
query <- function(x) {
  scan_aliased(x, get_schema(), alias())$
    filter(
      pl$col("arrest_id")$ne("J")
    )$
    with_columns(
      pl$coalesce(
        pl$
          col("dt")$
          str$to_datetime(
            format = "%d-%b-%Y %H:%M",
            strict = FALSE
          ),
        pl$
          col("dt")$
          str$to_datetime(
            format = "%Y-%m-%d %H:%M:%S",
            strict = FALSE
          )
      )
    )$
    unique()
}

#' Execute read, bind, filter and write dataset
#' @export
build <- function() {
  query(
    path()$p701162
  )$
    join(
      other = query(
        path()$p708085
      ),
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
    )$
    filter(
      pl$col("dt")$is_not_null()
    )
}
