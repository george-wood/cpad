'.__module__.'

box::use(
  fs[path_rel],
  polars[pl],
  proc/utility[scan_columns, data_files, event_rows, expand_officer_roles, parse_first,
               yob_lower]
)

packet_path <- "contact/p058306"

#' Path to data
#' @export
path <- function() {
  list(
    p058306 = data_files(packet_path)
  )
}

#' Raw columns of each file layout, by the year in the file name, with the
#' names they take. The 2012/2013 files have UPPERCASE column names with
#' spaces/periods, and the 2014/2015 files Title/CamelCase names.
#'
#' 2015 CSVs have a typo: `FirtsPORace` instead of `FirstPORace`. We
#' handle that by scanning 2015 files with a variant layout that maps the
#' typo'd column to `first.race`. Doing it this way (rather than reading
#' both columns and coalescing post-scan) sidesteps a polars lazy bug where
#' a coalesce over a `missing_columns = "insert"` null column silently
#' fails to materialize, producing ~524k null officer races.
#' @export
columns <- function() {
  legacy <- c(
    DATE = "date",
    TIME = "dt",
    `ST NUM` = "street_number",
    DIR = "direction",
    `STREET NAME` = "street",
    DIST = "district",
    BEAT = "beat",
    `CONTACT TYPE DESCRIPTION` = "contact_type",
    `1st P.O. LAST NAME` = "first.last_name",
    `1st P.O. FIRST NAME` = "first.first_name",
    `1ST P.O. SEX` = "first.gender",
    `1ST P.O. RACE` = "first.race",
    `1st P.O. AGE` = "first.age",
    `2nd P.O. LAST NAME ` = "second.last_name",
    `2nd P.O.FIRST NAME ` = "second.first_name",
    `2ND P.O. SEX` = "second.gender",
    `2ND P.O. RACE` = "second.race",
    `2nd P.O. AGE ` = "second.age",
    `SUBJECT SEX` = "civilian_gender",
    `SUBJECT RACE` = "civilian_race",
    `SUBJECT AGE` = "civilian_age",
    `SUBJECT HEIGHT` = "civilian_height",
    `SUBJECT WEIGHT` = "civilian_weight",
    `SUBJECT BUILD ` = "civilian_build",
    `SUBJECT HAIRCOLOR` = "civilian_hair_color",
    `SUBJECT HAIRSTYLE` = "civilian_hairstyle",
    `SUBJECT COMPLEXION` = "civilian_complexion",
    `SUBJECT CLOTHING DESCRIPTION` = "civilian_clothing"
  )
  modern <- c(
    `Contact Date` = "date",
    `Time of Stop` = "dt",
    `Street Number` = "street_number",
    `Street Direction` = "direction",
    `Street Name` = "street",
    District = "district",
    Beat = "beat",
    `Contact Type` = "contact_type",
    FirstPOLN = "first.last_name",
    FirstPOFN = "first.first_name",
    FirstPOSex = "first.gender",
    FirstPORace = "first.race",
    `FirstPOAge (on date of stop)` = "first.age",
    SecPOLN = "second.last_name",
    SecPOFN = "second.first_name",
    SecPOSex = "second.gender",
    SecPORace = "second.race",
    `SecPOAge (on date of stop)` = "second.age",
    SubSex = "civilian_gender",
    SubRace = "civilian_race",
    SubAge = "civilian_age",
    SubHeight = "civilian_height",
    SubWeight = "civilian_weight",
    SubBuild = "civilian_build",
    `SubHair Color` = "civilian_hair_color",
    `SubHair Style` = "civilian_hairstyle",
    SubComplexion = "civilian_complexion",
    `SubClothing Description` = "civilian_clothing"
  )
  modern_2015 <- modern
  names(modern_2015)[names(modern_2015) == "FirstPORace"] <- "FirtsPORace"
  list(
    p058306 = list(`2012` = legacy, `2013` = legacy, `2014` = modern, `2015` = modern_2015)
  )
}

#' Columns that are not text
#' @export
types <- function() {
  list(
    first.age = pl$Int32,
    second.age = pl$Int32,
    civilian_height = pl$Float64,
    civilian_weight = pl$Float64
  )
}

#' Read each file using its header convention. The packet-relative path and
#' 1-based CSV record number distinguish even identical cards.
#' @export
query <- function(files, packet_root = file.path("raw", packet_path)) {
  year <- sub(".*_([0-9]{4})\\.csv$", "\\1", basename(files))
  layouts <- columns()$p058306
  stopifnot(length(files) > 0L, all(year %in% names(layouts)))

  scans <- Map(function(file, layout) {
    scan_columns(
      file,
      layout,
      types(),
      missing_columns = "insert",
      row_index_name = "source_row",
      row_index_offset = 1L
    )$
      with_columns(
        pl$concat_str(
          pl$lit(paste0("p058306/", path_rel(file, start = packet_root))),
          pl$col("source_row"),
          separator = ":"
        )$alias("contact_id")
      )$
      drop("source_row")
  }, files, layouts[year])

  pl$concat(!!!scans, how = "diagonal")$
    with_columns(
      pl$concat_str("dt", "date")
    )$
    with_columns(
      parse_first("dt", c("%H:%M:%S%Y-%m-%d", "%H:%M%d-%b-%y"), "datetime"),
      parse_first("date", c("%Y-%m-%d", "%d-%b-%y"))
    )
}

#' Emit one row per populated officer role. The columns of every layout
#' take the same names, so they give the canonical role/base column split.
#' @export
melt <- function(q) {
  expand_officer_roles(q, c("contact_id", unname(unlist(columns()$p058306))))$
    with_columns(yob_lower())$
    drop("age")
}

#' Wrapper: scan, wrangle, and drop the rows without an event time `dt`,
#' warning if they are many — that's the canary for future schema drift
#' (the kind that produced the 2014/2015 data-loss bug).
#' @export
build <- function(files = path()) {
  event_rows(melt(query(files$p058306)), "contact$build()")
}
