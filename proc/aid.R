'.__module__.'

box::use(
  polars[pl],
  proc/assignment_id[assert_compatible, fingerprint, one_payload]
)

#' Add analytical assignment IDs after officer resolution.
#'
#' Each released variant retains its row ID and source references. Only the
#' resolved UID and operational shift fields define the analytical ID.
#' @export
assign <- function(assignments) {
  assert_compatible()
  payload <- pl$struct(
    pl$col("uid")$cast(pl$String),
    pl$col("date")$cast(pl$Date),
    pl$col("dt_start")$dt$epoch("us"),
    pl$col("dt_end")$dt$epoch("us"),
    pl$col("unit")$cast(pl$String),
    pl$col("watch")$cast(pl$String),
    pl$col("beat")$cast(pl$String),
    pl$col("vehicle")$cast(pl$String),
    pl$col("present_for_duty")$cast(pl$Boolean),
    pl$col("absence_code")$cast(pl$String)
  )
  has_uid <- pl$col("uid")$is_not_null()
  aid <- pl$when(has_uid)$then(fingerprint(payload, "aid-v1"))
  payload_count <- pl$when(has_uid)$then(payload$n_unique()$over("aid"))$
    otherwise(1L)

  # Keep source locations public. The raw stage retains the modifiers.
  if ("assignment_source_rows" %in% names(assignments)) {
    source_fields <- pl$element()$struct
    assignments <- assignments$with_columns(
      pl$col("assignment_source_rows")$list$eval(
        pl$struct(source_fields$field("source_file"), source_fields$field("source_row"))
      )
    )
  }
  assignments$
    with_columns(aid$alias("aid"))$
    filter(one_payload(payload_count))$
    with_columns(
      pl$when(has_uid)$then(pl$col("assignment_row_id")$n_unique()$over("aid"))$
        alias("aid_variant_count"),
      pl$when(has_uid)$then(pl$col("star")$n_unique()$over("aid")$gt(1L))$
        alias("aid_badge_ambiguous")
    )
}

#' Link events to eligible assignments for the resolved officer.
#'
#' Check every positive-duration shift whose buffered interval contains the
#' event. The loose interval adds one hour before and three hours after the
#' shift. The strict interval adds one hour at each end. Within the preferred
#' duty class, minimize distance to the unbuffered shift interval. Shifts
#' with missing duty status are ineligible. Ties across distinct AIDs remain
#' unresolved. Multiple released variants of one AID count once.
#' @export
join_asof <- function(db, validate = TRUE,
                      assignment_path = "db/assignment.parquet") {
  hour_us <- 3600 * 1000000
  loose_us <- 3 * hour_us
  day_us <- pl$lit(24 * hour_us)$cast(pl$Int64)
  duty_penalty <- pl$lit(loose_us + 1)$cast(pl$Int64)

  events <- pl$scan_parquet(db)
  event_dt <- pl$col("dt")
  dt_us <- event_dt$dt$epoch("us")
  start <- pl$col("dt_start")$dt$epoch("us")
  end <- pl$col("dt_end")$dt$epoch("us")
  window_start <- start$sub(pl$lit(hour_us)$cast(pl$Int64))
  window_end <- end$add(pl$lit(loose_us)$cast(pl$Int64))

  # Bucket by officer and UTC calendar day to avoid comparing each event
  # with an officer's full assignment history. Shifts are copied into each
  # day touched by their buffered interval, including overnight shifts.
  candidates <- pl$scan_parquet(assignment_path)$
    select("aid", "uid", "dt_start", "dt_end", "present_for_duty")$
    drop_nulls(c("aid", "uid", "dt_start", "dt_end", "present_for_duty"))$
    filter(start$lt(end))$
    unique()$
    with_columns(
      pl$int_ranges(
        window_start$floordiv(day_us),
        window_end$floordiv(day_us)$add(1L)
      )$alias(".aid_day")
    )$
    explode(".aid_day", empty_as_null = FALSE)

  # Compare each officer-time pair once. Joining back on the pair keeps
  # all event rows, including repeated observations and incomplete keys.
  keys <- c("uid", "dt")
  eligible <- events$
    select(!!!keys)$
    drop_nulls(!!!keys)$
    unique()$
    with_columns(dt_us$floordiv(day_us)$alias(".aid_day"))$
    join(candidates, on = c("uid", ".aid_day"), how = "inner")$
    filter(
      dt_us$ge(window_start) & dt_us$le(window_end)
    )

  gap <- pl$max_horizontal(
    start$sub(dt_us),
    dt_us$sub(end),
    pl$lit(0L)
  )
  # All eligible gaps are at most three hours. This penalty makes the
  # rank lexicographic by duty class and then by distance.
  penalty <- pl$col("present_for_duty")$not()$cast(pl$Int64)$
    mul(duty_penalty)
  rank <- pl$col(".aid_rank")
  winners <- pl$col("aid")$filter(rank$eq(rank$min()))
  chosen <- eligible$
    with_columns(gap$add(penalty)$alias(".aid_rank"))$
    group_by(!!!keys)$
    agg(
      winners$first()$alias("aid"),
      winners$n_unique()$alias("aid_candidate_count"),
      rank$min()$mod(duty_penalty)$le(hour_us)$alias("strict")
    )

  matched <- pl$col("aid_candidate_count")$eq(1L)
  events$
    join(chosen, on = keys, how = "left", validate = if (validate) "m:1" else "m:m")$
    with_columns(
      pl$when(matched)$then(pl$col("aid"))$alias("aid"),
      pl$when(matched)$then(pl$col("strict"))$alias("strict"),
      pl$col("aid_candidate_count")$fill_null(0L)
    )$
    with_columns(
      pl$when(pl$col("uid")$is_null())$then(pl$lit("unresolved_uid"))$
        when(event_dt$is_null())$then(pl$lit("missing_event_time"))$
        when(pl$col("aid_candidate_count")$eq(0L))$then(pl$lit("no_eligible_assignment"))$
        when(pl$col("aid_candidate_count")$gt(1L))$then(pl$lit("ambiguous_assignment"))$
        when(pl$col("strict"))$then(pl$lit("matched_strict"))$
        otherwise(pl$lit("matched_loose"))$alias("aid_match_status")
    )$
    sort("dt")
}
