'.__module__.'

#' Portable assignment identifiers.
#'
#' An identifier is the first 24 lowercase hexadecimal characters (96 bits)
#' of the SHA-256 digest of a canonical UTF-8 string. The string is a domain
#' label followed by every payload field in a fixed order. A null field is
#' `-:`. Any other field is `<UTF-8 byte length>:<value>`, with the value
#' rendered from its column type:
#'   String           as stored
#'   Date             YYYY-MM-DD
#'   naive Datetime   YYYY-MM-DDTHH:MM:SS
#'   Boolean          true or false
#'   integer          decimal
#' Any other type is an error. Optional fields follow the payload, encoded
#' alike, only where one of them is non-null: the squad and team of the
#' assignment row ID, which p602033 records lack. `README.md` documents a
#' worked example.

box::use(
  digest[getVDigest],
  polars[as_polars_series, pl]
)

id_chars <- 24L
sha256 <- getVDigest(algo = "sha256")

#' Domain label and ordered payload for the analytical shift ID.
#' @export
aid_label <- "CPAD AID v2:"
#' @export
aid_fields <- c(
  "uid", "date", "dt_start", "dt_end", "unit", "watch", "beat", "vehicle",
  "present_for_duty", "absence_code"
)

#' Domain label for the released assignment row ID. The importer supplies the
#' ordered payload, which is every normalized released column of p602033
#' except the modifier fields, and the optional squad and team of p254365.
#' @export
row_label <- "CPAD assignment row v2:"

render <- function(name, dtype) {
  column <- pl$col(name)
  if (inherits(dtype, "polars_dtype_string")) {
    column
  } else if (inherits(dtype, "polars_dtype_date")) {
    column$dt$strftime("%Y-%m-%d")
  } else if (inherits(dtype, "polars_dtype_datetime") && is.null(dtype$time_zone)) {
    column$dt$strftime("%Y-%m-%dT%H:%M:%S")
  } else if (inherits(dtype, "polars_dtype_boolean")) {
    pl$when(column)$then(pl$lit("true"))$otherwise(pl$lit("false"))
  } else if (inherits(dtype, "polars_dtype_integer")) {
    column$cast(pl$String)
  } else {
    stop(sprintf("Cannot encode column `%s` of type %s in an ID.", name, format(dtype)))
  }
}

#' Canonical string expression for the named fields of a frame schema. The
#' fields of `optional` follow, encoded alike, only on the rows where one of
#' them is non-null. A row where all are null has the string of `fields`
#' alone. Every field is self-delimiting, so a string with them never equals
#' one without them.
#' @export
canonical <- function(schema, label, fields, optional = character()) {
  absent <- setdiff(c(fields, optional), names(schema))
  if (length(absent)) stop("ID payload columns are missing: ", paste(absent, collapse = ", "))
  part <- function(name) {
    value <- render(name, schema[[name]])
    pl$when(pl$col(name)$is_null())$then(pl$lit("-:"))$
      otherwise(pl$concat_str(value$str$len_bytes()$cast(pl$String), pl$lit(":"), value))
  }
  text <- pl$concat_str(pl$lit(label), !!!lapply(fields, part))
  if (!length(optional)) return(text)
  present <- pl$any_horizontal(!!!lapply(optional, function(name) pl$col(name)$is_not_null()))
  pl$concat_str(text, pl$when(present)$then(pl$concat_str(!!!lapply(optional, part)))$
                  otherwise(pl$lit("")))
}

# Full SHA-256 hex digests of canonical strings. Missing input stays missing.
digest_hex <- function(text) {
  hex <- rep(NA_character_, length(text))
  present <- !is.na(text)
  if (any(present)) hex[present] <- sha256(text[present], serialize = FALSE)
  hex
}

#' Append an ID column, hashing at most `chunk_size` rows at a time in R.
#'
#' The frame is materialized once to a temporary Parquet file. Each chunk is
#' read back, hashed, and written with its IDs to a temporary Parquet part.
#' The returned lazy frame scans those parts, which stay in the session
#' temporary directory. Rows where `when` is false or null get a null ID. The
#' fields of `optional` extend the payload where one of them is non-null
#' (`canonical()`).
#' @export
with_id <- function(frame, name, label, fields, when = NULL, chunk_size = 1e6, optional = character()) {
  dir <- tempfile("cpad-id-")
  dir.create(dir)
  input <- file.path(dir, "input.parquet")
  on.exit(unlink(input), add = TRUE)
  frame$sink_parquet(input)

  staged <- pl$scan_parquet(input)
  text <- canonical(staged$collect_schema(), label, fields, optional)
  if (!is.null(when)) text <- pl$when(when)$then(text)
  n <- as.data.frame(staged$select(pl$len())$collect())[[1]]
  chunk_size <- as.integer(chunk_size)
  starts <- seq(0L, by = chunk_size, length.out = max(1L, ceiling(n / chunk_size)))
  parts <- file.path(dir, sprintf("part-%06d.parquet", seq_along(starts)))
  for (i in seq_along(starts)) {
    chunk <- staged$slice(starts[[i]], chunk_size)$collect()
    hex <- digest_hex(chunk$select(text)$to_series()$to_r_vector())
    chunk$with_columns(pl$lit(as_polars_series(hex))$str$head(id_chars)$alias(name))$
      write_parquet(parts[[i]])
    rm(chunk, hex)
  }
  pl$scan_parquet(parts)
}

#' Fail unless distinct payloads and distinct non-null IDs correspond 1:1.
#' The same payload always yields the same ID, so a shortfall in distinct IDs
#' means that two different payloads share one.
#' @export
assert_unique <- function(frame, name, fields) {
  counts <- as.data.frame(frame$filter(pl$col(name)$is_not_null())$select(
    pl$col(name)$n_unique()$alias("ids"),
    pl$struct(!!!fields)$n_unique()$alias("payloads")
  )$collect())
  if (nrow(counts) && counts$ids != counts$payloads) {
    stop(sprintf("`%s` maps %s distinct payloads to %s distinct IDs.",
                 name, counts$payloads, counts$ids))
  }
  invisible(frame)
}
