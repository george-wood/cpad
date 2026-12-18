'.__module__.'

#' Parking tickets that the police issued, one row per ticket.
#'
#' ProPublica's release of the City of Chicago's parking tickets
#' (raw/ticket/parking_tickets.zip, one CSV) lists the tickets issued from
#' 1996 to May 2018, with their status as of 2018-05-14, when the data was
#' last updated (raw/ticket/data_dictionary.txt). `unit_description` names
#' the agency that issued each ticket. The tickets of the police, whose
#' agency is CPD, CPD-Other or CPD-Airport, are exported once to
#' parking_tickets_cpd.csv, each record byte for byte as released
#' (raw/ticket/export/export_cpd.py), and this importer reads that file.
#'
#' `ticket_id` is the released ticket number, `dt` the time of issue, `agency`
#' the issuing agency and `star` the released `officer`, the star number of the
#' officer who issued the ticket, as text as released. `address` is the
#' released street address of the violation. The ward and the community area
#' are ProPublica's, from its geocoding of the address. The amounts, the
#' ticket queue and its date, the notice level and the hearing disposition are
#' as of 2018-05-14. The values are as released. The license plate hash, the
#' registration ZIP code, the notice number, ProPublica's normalized address,
#' year, month and hour, census tract and block group, and the geocoding
#' columns are not read.
#'
#' The time of issue is written `YYYY-MM-DD HH:MM:SS`, the queue date
#' `YYYY-MM-DD 00:00:00`, and the amounts as decimal numbers. The build stops
#' on a value that does not parse and on a ticket of another agency.

box::use(
  polars[pl],
  proc/utility[scan_columns, data_files]
)

#' Path to data
#' @export
path <- function() {
  list(
    parking = data_files("ticket", "^parking_tickets_cpd[.]csv$")
  )
}

#' Raw columns, with the names they take
#' @export
columns <- function() {
  list(
    parking = c(
      ticket_number = "ticket_id",
      issue_date = "dt",
      violation_code = "violation_code",
      violation_description = "violation_description",
      violation_location = "address",
      ward = "ward",
      community_area_number = "community_area",
      community_area_name = "community_area_name",
      unit = "unit",
      unit_description = "agency",
      officer = "star",
      license_plate_state = "license_plate_state",
      license_plate_type = "license_plate_type",
      vehicle_make = "vehicle_make",
      fine_level1_amount = "fine_level1_amount",
      fine_level2_amount = "fine_level2_amount",
      current_amount_due = "current_amount_due",
      total_payments = "total_payments",
      ticket_queue = "ticket_queue",
      ticket_queue_date = "ticket_queue_date",
      notice_level = "notice_level",
      hearing_disposition = "hearing_disposition"
    )
  )
}

#' The agencies of the police, whose tickets the export keeps.
#' @export
agencies <- c("CPD", "CPD-Other", "CPD-Airport")

#' The formats of the time of issue (`dt`) and of the queue date
#' (`ticket_queue_date`), and the pattern of an amount.
#' @export
formats <- list(dt = "%Y-%m-%d %H:%M:%S", ticket_queue_date = "%Y-%m-%d 00:00:00",
                amount = "^-?[0-9]+([.][0-9]+)?$")

#' The amount columns, read as numbers.
#' @export
amounts <- c("fine_level1_amount", "fine_level2_amount", "current_amount_due", "total_payments")

# The parsed value of each column that is not text.
parsed <- function() {
  c(
    list(dt = pl$col("dt")$str$to_datetime(format = formats$dt, strict = FALSE),
         ticket_queue_date = pl$col("ticket_queue_date")$str$to_date(format = formats$ticket_queue_date,
                                                                    strict = FALSE)),
    stats::setNames(lapply(amounts, function(column) {
      pl$when(pl$col(column)$str$contains(formats$amount))$then(pl$col(column)$cast(pl$Float64))
    }), amounts)
  )
}

#' Read the data: one row per ticket, with the time of issue, the queue date
#' and the amounts parsed. Stops when a value does not parse or a ticket's
#' agency is not one of `agencies`.
#' @export
build <- function(files = path()) {
  table <- columns()$parking
  rows <- scan_columns(files$parking, table, infer_schema = FALSE)$select(!!!unname(table))
  values <- parsed()
  unparsed <- lapply(names(values), function(column) {
    (pl$col(column)$is_not_null() & values[[column]]$is_null())$sum()$alias(column)
  })
  other <- (!pl$col("agency")$is_in(pl$lit(agencies)$implode())$fill_null(FALSE))$sum()$alias(".agency")
  n <- unlist(as.data.frame(rows$select(!!!unparsed, other)$collect()))
  bad <- n[setdiff(names(n), ".agency")]
  if (any(bad > 0)) {
    stop(sprintf("import/ticket.R: %s do not parse.",
                 paste(sprintf("%d values of `%s`", bad[bad > 0], names(bad)[bad > 0]), collapse = " and ")),
         call. = FALSE)
  }
  if (n[[".agency"]] > 0) {
    stop(sprintf("import/ticket.R: %d tickets have an agency other than %s.", n[[".agency"]],
                 paste(agencies, collapse = ", ")), call. = FALSE)
  }
  rows$with_columns(!!!unname(Map(function(value, column) value$alias(column), values, names(values))))
}

#' Counts for `validation.md`: the rows read, by agency. A named vector, each
#' name the agency and what it counts.
#' @export
tally <- function(files = path()) {
  rows <- scan_columns(files$parking, columns()$parking["unit_description"], infer_schema = FALSE)
  n <- as.data.frame(rows$select(!!!lapply(agencies, function(agency) {
    pl$col("agency")$eq(agency)$fill_null(FALSE)$sum()$cast(pl$Float64)$alias(agency)
  }))$collect())
  stats::setNames(unlist(n, use.names = FALSE), sprintf("%s: rows read", agencies))
}
