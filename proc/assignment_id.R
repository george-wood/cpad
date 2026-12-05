'.__module__.'

box::use(polars[pl])

# The v1 identifiers use two independently seeded Polars struct hashes.
# The schema, field order and locked Polars release are part of v1. A
# Polars upgrade must preserve the v1 test vectors or migrate the IDs.
# Struct hashing retains typed field boundaries and distinguishes nulls.
#' @export
fingerprint <- function(payload, prefix) {
  pl$concat_str(
    pl$lit(prefix),
    payload$hash(0L, 1L, 2L, 3L)$cast(pl$String),
    payload$hash(4L, 5L, 6L, 7L)$cast(pl$String),
    separator = "-"
  )
}

# Confirm the locked native hashing behavior before building either ID.
#' @export
assert_compatible <- local({
  checked <- FALSE
  function() {
    if (checked) return(invisible(NULL))

    dates <- c("2020-01-02", "2020-01-03")
    sample <- pl$DataFrame(
      text = c("alpha", NA_character_),
      time = as.POSIXct(dates, tz = "UTC"),
      date = as.Date(dates),
      number = c(17L, NA_integer_),
      flag = c(TRUE, FALSE)
    )
    payload <- pl$struct("text", "time", "date", "number", "flag")
    result <- as.data.frame(sample$select(fingerprint(payload, "v1")))[[1]]
    expected <- c(
      "v1-14825888563188909027-12879398863487395909",
      "v1-14555799948085702848-14609936540857745596"
    )
    if (!identical(result, expected)) {
      stop("Polars does not reproduce the v1 assignment IDs. Restore the locked version.")
    }
    checked <<- TRUE
    invisible(NULL)
  }
})

# An identifier must never map to multiple payloads. This native Polars
# expression raises an error during collection or sinking on any collision.
#' @export
one_payload <- function(count) {
  count$replace_strict(old = 1L, new = TRUE)
}
