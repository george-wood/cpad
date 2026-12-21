'.__module__.'

box::use(
  polars[pl],
  proc/assignment_id[aid_fields, aid_label, assert_unique, with_id]
)

#' Add analytical assignment IDs after officer resolution.
#'
#' Each released variant retains its row ID and source references. Only the
#' resolved UID and operational shift fields define the analytical ID. Rows
#' without a resolved UID have no AID.
#' @export
assign <- function(assignments, chunk_size = 1e6) {
  # Keep source locations public. The raw stage retains the modifiers.
  if ("assignment_source_rows" %in% names(assignments)) {
    source_fields <- pl$element()$struct
    assignments <- assignments$with_columns(
      pl$col("assignment_source_rows")$list$eval(
        pl$struct(source_fields$field("source_file"), source_fields$field("source_row"))
      )
    )
  }
  has_uid <- pl$col("uid")$is_not_null()
  keyed <- with_id(assignments, "aid", aid_label, aid_fields, when = has_uid,
                   chunk_size = chunk_size)
  assert_unique(keyed, "aid", aid_fields)
  keyed$with_columns(
    pl$when(has_uid)$then(pl$col("assignment_row_id")$n_unique()$over("aid"))$
      alias("aid_variant_count"),
    pl$when(has_uid)$then(pl$col("star")$n_unique()$over("aid")$gt(1L))$
      alias("aid_badge_ambiguous")
  )
}

#' Collapse keyed assignment variants to one row per AID.
#'
#' The AID payload is identical within a shift. Every other released column
#' keeps its value when all variants agree, nulls included, and is otherwise
#' null. Differing `uid_reason` values become `officer_aliases`, as when
#' `proc/uid.R` merges aliases of one UID. Rows without an AID pass through.
#' A shift with one released variant (one keyed row) is already its own
#' collapse, so it also passes through and only multi-variant shifts are
#' grouped. Row IDs and source references remain in the keyed stage.
#' @export
collapse <- function(db) {
  assignments <- pl$scan_parquet(db)
  dropped <- c("assignment_row_id", "assignment_source_rows")
  output <- setdiff(names(assignments), dropped)
  constant <- c(aid_fields, "aid_variant_count", "aid_badge_ambiguous")
  agreed <- setdiff(output, c("aid", constant, "uid_reason"))
  agree <- function(name) {
    column <- pl$col(name)
    pl$when(column$n_unique()$eq(1L))$then(column$first())$alias(name)
  }
  reason <- pl$col("uid_reason")
  resolved <- pl$col("aid")$is_not_null()
  single <- resolved & pl$col("aid_variant_count")$eq(1L)$fill_null(FALSE)
  shifts <- assignments$
    filter(resolved & !single)$
    group_by("aid")$
    agg(
      pl$col(constant)$first(),
      !!!lapply(agreed, agree),
      pl$when(reason$n_unique()$eq(1L))$then(reason$first())$
        otherwise(pl$lit("officer_aliases"))$alias("uid_reason")
    )
  passed <- assignments$filter(!resolved | single)
  pl$concat(shifts$select(!!!output), passed$select(!!!output))
}

hour_us <- 3600 * 1000000

#' Event linkage window in microseconds. An event can link to a shift from
#' `before` the shift start through `after` the shift end. A link within
#' `strict` of the shift, at either end, is a strict match.
#' @export
window_us <- c(before = hour_us, after = 3 * hour_us, strict = hour_us)

#' Values of `aid_match_status`. Only the matched statuses carry an AID.
#' @export
match_statuses <- c(
  no_uid = "unresolved_uid",
  no_time = "missing_event_time",
  no_records = "no_assignment_records",
  no_shift = "no_eligible_assignment",
  ambiguous = "ambiguous_assignment",
  strict = "matched_strict",
  loose = "matched_loose"
)
#' @export
matched_statuses <- match_statuses[c("strict", "loose")]

#' Eligible shifts of the shift-level assignment table at `path`: the rows
#' with an AID, a UID, start and end times and a duty status, that end after
#' they start. Events link only to these shifts.
#' @export
eligible_shifts <- function(path) {
  columns <- c("aid", "uid", "dt_start", "dt_end", "present_for_duty")
  pl$scan_parquet(path)$
    select(!!!columns)$
    drop_nulls(columns)$
    filter(pl$col("dt_start")$lt(pl$col("dt_end")))$
    unique()
}

# The best-ranked eligible shifts of each officer-time pair in `pairs`, a lazy
# frame of distinct `uid` and `dt` without nulls, among `shifts`
# (`eligible_shifts()`): the shifts whose buffered interval contains the time,
# in the preferred duty class and then at the least distance to the
# unbuffered shift interval. One row per pair and shift, with the rank in
# `.aid_rank`. A pair with two or more distinct AIDs is tied. Event linkage
# and the tied candidates both take the shifts from here.
best_shifts <- function(pairs, shifts) {
  before_us <- window_us[["before"]]
  after_us <- window_us[["after"]]
  day_us <- pl$lit(24 * hour_us)$cast(pl$Int64)

  dt_us <- pl$col("dt")$dt$epoch("us")
  start <- pl$col("dt_start")$dt$epoch("us")
  end <- pl$col("dt_end")$dt$epoch("us")
  window_start <- start$sub(pl$lit(before_us)$cast(pl$Int64))
  window_end <- end$add(pl$lit(after_us)$cast(pl$Int64))

  # Bucket by officer and UTC calendar day to avoid comparing each event
  # with an officer's full assignment history. Shifts are copied into each
  # day touched by their buffered interval, including overnight shifts.
  candidates <- shifts$
    with_columns(
      pl$int_ranges(
        window_start$floordiv(day_us),
        window_end$floordiv(day_us)$add(1L)
      )$alias(".aid_day")
    )$
    explode(".aid_day", empty_as_null = FALSE)

  eligible <- pairs$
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
  # No eligible gap exceeds `after_us`, the longer side of the window. This
  # penalty makes the rank lexicographic by duty class and then by distance.
  penalty <- pl$col("present_for_duty")$not()$cast(pl$Int64)$
    mul(duty_penalty())
  rank <- pl$col(".aid_rank")
  eligible$
    with_columns(gap$add(penalty)$alias(".aid_rank"))$
    filter(rank$eq(rank$min()$over("uid", "dt")))$
    select("uid", "dt", "aid", ".aid_rank")
}

# The rank penalty of a shift outside the preferred duty class.
duty_penalty <- function() pl$lit(window_us[["after"]] + 1)$cast(pl$Int64)

#' Link events to eligible assignments for the resolved officer.
#'
#' Check every eligible shift (`eligible_shifts()`) whose buffered interval
#' contains the event. The loose interval adds one hour before and three
#' hours after the shift, and the strict interval adds one hour at each end
#' (`window_us`). Within the preferred duty class, minimize distance to the
#' unbuffered shift interval. Ties across distinct AIDs remain unresolved,
#' and `ties()` lists their candidates. `aid_match_status` takes one of
#' `match_statuses`. An event of an officer without any eligible shift is
#' `no_assignment_records`, and one of an officer whose eligible shifts all
#' lie outside its window is `no_eligible_assignment`. The shift-level
#' assignment table has one row per AID. `db` is the path of the events or a
#' lazy frame of them.
#' @export
join_asof <- function(db, validate = TRUE,
                      assignment_path = "db/assignment.parquet") {
  events <- if (is.character(db)) pl$scan_parquet(db) else db
  event_dt <- pl$col("dt")
  shifts <- eligible_shifts(assignment_path)

  # Compare each officer-time pair once. Joining back on the pair keeps
  # all event rows, including repeated observations and incomplete keys.
  keys <- c("uid", "dt")
  rank <- pl$col(".aid_rank")
  chosen <- best_shifts(events$select(!!!keys)$drop_nulls(!!!keys)$unique(), shifts)$
    group_by(!!!keys)$
    agg(
      pl$col("aid")$first()$alias("aid"),
      pl$col("aid")$n_unique()$alias("aid_candidate_count"),
      rank$min()$mod(duty_penalty())$le(window_us[["strict"]])$alias("strict")
    )

  # Officers with at least one eligible shift, on any date.
  officers <- shifts$select("uid")$unique()$with_columns(pl$lit(TRUE)$alias(".aid_officer"))
  on_record <- pl$col(".aid_officer")$fill_null(FALSE)

  matched <- pl$col("aid_candidate_count")$eq(1L)
  cardinality <- if (validate) "m:1" else "m:m"
  events$
    join(chosen, on = keys, how = "left", validate = cardinality)$
    join(officers, on = "uid", how = "left", validate = cardinality)$
    with_columns(
      pl$when(matched)$then(pl$col("aid"))$alias("aid"),
      pl$when(matched)$then(pl$col("strict"))$alias("strict"),
      pl$col("aid_candidate_count")$fill_null(0L)
    )$
    with_columns(
      pl$when(pl$col("uid")$is_null())$then(pl$lit(match_statuses[["no_uid"]]))$
        when(event_dt$is_null())$then(pl$lit(match_statuses[["no_time"]]))$
        when(!on_record)$then(pl$lit(match_statuses[["no_records"]]))$
        when(pl$col("aid_candidate_count")$eq(0L))$then(pl$lit(match_statuses[["no_shift"]]))$
        when(pl$col("aid_candidate_count")$gt(1L))$then(pl$lit(match_statuses[["ambiguous"]]))$
        when(pl$col("strict"))$then(pl$lit(match_statuses[["strict"]]))$
        otherwise(pl$lit(match_statuses[["loose"]]))$alias("aid_match_status")
    )$
    drop(".aid_officer")
}

#' Tied candidates of the event tables at `event_paths`: one row per tied
#' officer-time pair and candidate shift, with `uid`, `dt` and `aid`. A pair is
#' tied when two or more distinct AIDs share the best rank of `join_asof()`,
#' and its candidates are exactly those AIDs, as many as the event's
#' `aid_candidate_count`. The candidates depend only on `uid` and `dt`, so each
#' pair appears once, whichever event tables have it.
#' @export
ties <- function(event_paths, assignment_path = "db/assignment.parquet") {
  keys <- c("uid", "dt")
  pairs <- pl$concat(!!!lapply(unname(event_paths), function(path) {
    pl$scan_parquet(path)$select(!!!keys)
  }))$drop_nulls(!!!keys)$unique()
  best_shifts(pairs, eligible_shifts(assignment_path))$
    filter(pl$col("aid")$n_unique()$over(!!!keys)$gt(1L))$
    select(!!!keys, "aid")$
    unique()
}
