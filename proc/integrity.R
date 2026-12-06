'.__module__.'

#' Integrity checks of the built CPAD database.
#'
#' The checks scan the built Parquet files lazily and count violations. The
#' tables, their stages, identifiers, unique keys and the sources that drop
#' exact repeats come from `proc/spec.R`.
#' The remaining checks follow the columns that carry the shared keys:
#' `uid`, `uid_status`, `uid_reason`, `aid`, `assignment_row_id` and
#' `aid_match_status`. The event linkage window, the match statuses and the
#' eligible shifts are the constants and the shift filter that
#' `aid$join_asof` uses, imported from `proc/aid.R`.
#'
#' The rows that a distinct source drops as exact repeats or collapses as
#' variants are counted when the pipeline runs (`repeats$tally()`) and passed
#' in as `removed`. They reconcile the row counts of the source's stages.
#'
#' The `sources` of the officer lookup name the sources in `proc/spec.R` or
#' the labels `spec$officer_labels()`, and its `uid_sources` the sources only.
#' Their checks and the officers by supporting sources are in
#' `check_officer_sources()`.
#'
#' The badge history (`spec$badge_path()`) is checked when a source declares
#' badge evidence or a badge consumer: its values, its unique key, its
#' `overlap` flag and its rows against the keyed stages it is built from, in
#' `check_badge()`. For each badge consumer, `check_consumer()` reruns the
#' star + date rule from the consumer's raw stage. The `badge_date` rows must
#' be the rows it resolves, and on the rows resolved by name the rule must
#' return the name-key `uid` at least as often as the consumer's `floor`.
#'
#' `validate()` writes every count to a Markdown report and then stops with
#' the list of failed checks if any check fails. The report holds counts
#' only, in a fixed order.

box::use(
  polars[as_polars_series, pl],
  proc/aid[eligible_shifts, match_statuses, matched_statuses, window_us],
  proc/badge,
  proc/spec,
  proc/uid
)

# Identifier columns and their number of lowercase hexadecimal characters.
formats <- c(uid = 16L, aid = 24L, assignment_row_id = 24L)

# ---------------------------------------------------------------------------
# Checks.
# ---------------------------------------------------------------------------

collect_list <- function(frame) as.list(as.data.frame(frame$collect()))

count_rows <- function(frame) collect_list(frame$select(pl$len()$alias("n")))$n

distinct <- function(columns) {
  if (length(columns) == 1L) pl$col(columns)$n_unique() else pl$struct(!!!columns)$n_unique()
}

in_set <- function(column, values) {
  pl$col(column)$is_in(pl$lit(as_polars_series(values))$implode())$fill_null(FALSE)
}

sorted <- function(x) sort(unname(x), method = "radix")

# "a", "a and b", "a, b and c".
and_list <- function(x, last = "and") {
  if (length(x) < 2L) return(x)
  paste(paste(x[-length(x)], collapse = ", "), last, x[[length(x)]])
}

key_label <- function(columns) {
  if (length(columns) == 1L) columns else paste0("(", paste(columns, collapse = ", "), ")")
}

# Full duplicates: surplus rows among rows that are identical in every column.
# A row with a unique key value has no duplicate, so only rows outside the
# key (`uncovered`) or with a repeated key value are compared.
full_duplicates <- function(frame, key = NULL, uncovered = NULL, key_holds = TRUE) {
  if (!is.null(key)) {
    if (key_holds && is.null(uncovered)) return(0)
    keep <- if (is.null(uncovered)) pl$lit(FALSE) else uncovered
    if (!key_holds) {
      repeated <- if (length(key) == 1L) pl$col(key) else pl$struct(!!!key)
      keep <- keep | repeated$is_duplicated()
    }
    frame <- frame$filter(keep)
  }
  count_rows(frame) - count_rows(frame$unique())
}

# One table file: its checks (`check`, `checked`, `failed`) and its facts.
# `shifts` is the path and lazy frame of the shift stage that event AIDs
# link to, and in `officers` the UIDs with an eligible shift in it.
# `statuses` are the values of `aid_match_status`, named as in
# `match_statuses`, and `matched` those that carry an AID. `entry$distinct`
# marks the raw, keyed and event stages of a distinct source, and
# `entry$removed` holds the rows that its raw or keyed stage dropped as exact
# repeats. In the raw stage, `entry$vary` names the columns its rows may
# differ in and `entry$variants` holds the rows collapsed as variants.
check_table <- function(entry, root, officer_uids, shifts, window, statuses, matched) {
  frame <- pl$scan_parquet(file.path(root, entry$path))
  columns <- names(frame$collect_schema())
  has <- function(...) all(c(...) %in% columns)
  event <- identical(entry$stage, "event")
  checks <- list()
  add <- function(check, checked, failed) {
    checks[[length(checks) + 1L]] <<- data.frame(
      table = entry$path, check = check, checked = checked, failed = failed
    )
  }
  missing_column <- function(check, column) {
    add(sprintf("%s (column `%s` is missing)", check, column), NA_real_, NA_real_)
  }

  # Column-level counts in one scan.
  counts <- list(pl$len()$alias("rows"))
  for (column in intersect(names(formats), columns)) {
    bad <- !pl$col(column)$str$contains(sprintf("^[0-9a-f]{%d}$", formats[[column]]))
    if (identical(column, "assignment_row_id")) bad <- bad$fill_null(TRUE)
    counts[[paste0("format_", column)]] <- bad$sum()$alias(paste0("format_", column))
  }
  if (has("uid")) counts$uid_present <- pl$col("uid")$is_not_null()$sum()$alias("uid_present")
  if (has("aid")) counts$aid_present <- pl$col("aid")$is_not_null()$sum()$alias("aid_present")
  for (column in intersect(c("uid_status", "uid_reason"), columns)) {
    counts[[paste0("null_", column)]] <- pl$col(column)$is_null()$sum()$alias(paste0("null_", column))
  }
  if (has("uid", "uid_status")) {
    counts$status <- pl$col("uid")$is_not_null()$ne(pl$col("uid_status")$eq("resolved")$fill_null(FALSE))$
      sum()$alias("status")
  }
  if (has("uid", "aid") && !event) {
    counts$aid_uid <- pl$col("aid")$is_null()$ne(pl$col("uid")$is_null())$sum()$alias("aid_uid")
  }
  if (event && has("aid", "aid_match_status")) {
    counts$matched <- pl$col("aid")$is_not_null()$ne(in_set("aid_match_status", matched))$
      sum()$alias("matched")
    counts$known <- (!in_set("aid_match_status", statuses))$sum()$alias("known")
  }
  if (length(entry$id) && has(entry$id)) {
    counts$id_null <- pl$col(entry$id)$is_null()$sum()$alias("id_null")
  }
  n <- collect_list(frame$select(!!!unname(counts)))
  rows <- n$rows

  for (column in intersect(names(formats), columns)) {
    rule <- sprintf("%d lowercase hex characters", formats[[column]])
    add(
      if (identical(column, "assignment_row_id")) sprintf("`%s` is %s, never null", column, rule)
      else sprintf("`%s` is null or %s", column, rule),
      rows, n[[paste0("format_", column)]]
    )
  }
  for (column in intersect(c("uid_status", "uid_reason"), columns)) {
    add(sprintf("`%s` is never null", column), rows, n[[paste0("null_", column)]])
  }
  if (has("uid", "uid_status")) {
    add("`uid` is non-null exactly when `uid_status` is resolved", rows, n$status)
  }
  if (has("uid") && !is.null(officer_uids)) {
    orphan <- frame$select("uid")$drop_nulls()$join(officer_uids, on = "uid", how = "anti")
    add("every `uid` is in the officer lookup", n$uid_present, count_rows(orphan))
  }
  if (!is.null(n$aid_uid)) add("`aid` is null exactly when `uid` is null", rows, n$aid_uid)

  # The shift stage has one row per non-null AID.
  aid_distinct <- NULL
  if (identical(entry$stage, "shift")) {
    if (has("aid")) {
      aid_distinct <- collect_list(frame$select(pl$col("aid")$drop_nulls()$n_unique()$alias("n")))$n
      add("`aid` is unique among non-null rows", n$aid_present, n$aid_present - aid_distinct)
    } else {
      missing_column("`aid` is unique among non-null rows", "aid")
    }
  }

  if (event) {
    link <- sprintf("every non-null `aid` is a shift in %s", shifts$path)
    same <- "the linked shift has the event's `uid`"
    inside <- sprintf("the event time is inside the linkage window (%s before the shift start to %s after its end)",
                      duration(window[["before"]]), duration(window[["after"]]))
    carries <- sprintf("`aid` is non-null exactly when `aid_match_status` is %s",
                       and_list(sorted(matched), "or"))
    known <- sprintf("`aid_match_status` is one of %s", and_list(sorted(statuses), "or"))
    no_records <- statuses[["no_records"]]
    no_shift <- statuses[["no_shift"]]
    records <- sprintf(paste("`aid_match_status` is %s exactly on the rows with a `uid` that has no",
                             "eligible shift in %s, among the rows that are %s"),
                       no_records, shifts$path, and_list(sorted(c(no_records, no_shift)), "or"))
    nearby <- sprintf("every %s row has a `uid` with at least one eligible shift in %s",
                      no_shift, shifts$path)
    if (has("aid", "uid", "dt", "aid_match_status")) {
      dt <- pl$col("dt")$dt$epoch("us")
      found <- pl$col(".shift_found")$is_not_null()
      outside <- dt$lt(pl$col(".shift_start")$dt$epoch("us")$sub(pl$lit(window[["before"]])$cast(pl$Int64))) |
        dt$gt(pl$col(".shift_end")$dt$epoch("us")$add(pl$lit(window[["after"]])$cast(pl$Int64)))
      linked <- collect_list(
        frame$filter(pl$col("aid")$is_not_null())$select("aid", "uid", "dt")$
          join(shifts$frame, on = "aid", how = "left")$
          select(
            (!found)$sum()$alias("orphan"),
            (found & pl$col("uid")$ne_missing(pl$col(".shift_uid")))$sum()$alias("uid"),
            (found & outside$fill_null(TRUE))$sum()$alias("outside")
          )
      )
      add(link, n$aid_present, linked$orphan)
      add(same, n$aid_present, linked$uid)
      add(inside, n$aid_present, linked$outside)
      add(carries, rows, n$matched)
      add(known, rows, n$known)
      # The rows without a shift in their window: no eligible shift at all,
      # or eligible shifts elsewhere.
      status <- pl$col("aid_match_status")
      unrecorded <- status$eq(no_records)
      off_shift <- status$eq(no_shift)
      on_record <- pl$col(".shift_officer")$fill_null(FALSE)
      unshifted <- collect_list(
        frame$filter(unrecorded | off_shift)$select("uid", "aid_match_status")$
          join(shifts$officers, on = "uid", how = "left")$
          select(
            pl$len()$alias("rows"),
            off_shift$sum()$alias("off_shift"),
            unrecorded$ne(pl$col("uid")$is_not_null() & !on_record)$sum()$alias("records"),
            (off_shift & !on_record)$sum()$alias("nearby")
          )
      )
      add(records, unshifted$rows, unshifted$records)
      add(nearby, unshifted$off_shift, unshifted$nearby)
    } else {
      absent <- setdiff(c("aid", "uid", "dt", "aid_match_status"), columns)
      for (check in c(link, same, inside, carries, known, records, nearby)) {
        missing_column(check, absent[[1L]])
      }
    }
  }

  if (length(entry$id)) {
    check <- sprintf("identifier `%s` is never null", entry$id)
    if (has(entry$id)) add(check, rows, n$id_null) else missing_column(check, entry$id)
  }
  unique_distinct <- NULL
  if (length(entry$unique)) {
    check <- sprintf("unique key %s holds", key_label(entry$unique))
    if (has(entry$unique)) {
      unique_distinct <- collect_list(frame$select(distinct(entry$unique)$alias("n")))$n
      add(check, rows, rows - unique_distinct)
    } else {
      missing_column(check, setdiff(entry$unique, columns)[[1L]])
    }
  }

  # Facts.
  identifiers <- NA_real_
  if (identical(entry$stage, "shift")) {
    identifiers <- if (is.null(aid_distinct)) NA_real_ else aid_distinct
  } else if (length(entry$id) && has(entry$id)) {
    identifiers <- if (identical(entry$unique, entry$id) && !is.null(unique_distinct)) {
      unique_distinct
    } else {
      collect_list(frame$select(pl$col(entry$id)$drop_nulls()$n_unique()$alias("n")))$n
    }
  }
  key_holds <- !is.null(unique_distinct) && rows == unique_distinct
  duplicates <- if (!is.null(aid_distinct)) {
    full_duplicates(frame, "aid", pl$col("aid")$is_null(), n$aid_present == aid_distinct)
  } else if (!is.null(unique_distinct)) {
    full_duplicates(frame, entry$unique, key_holds = key_holds)
  } else {
    full_duplicates(frame)
  }

  # A distinct source has no exact repeats in its raw stage, no two raw rows
  # that agree outside its `vary` columns, and no repeats among the rows with
  # a non-null `uid` in its later stages.
  if (isTRUE(entry$distinct)) {
    if (identical(entry$stage, "raw")) {
      add("no row repeats another row in every column", rows, duplicates)
      if (length(entry$vary)) {
        check <- sprintf("no two rows agree in every column other than %s",
                         and_list(sprintf("`%s`", entry$vary)))
        if (has(entry$vary)) {
          # A unique key outside the `vary` columns rules out such rows.
          key <- if (!is.null(unique_distinct) && !any(entry$unique %in% entry$vary)) entry$unique
          add(check, rows, full_duplicates(frame$select(!!!setdiff(columns, entry$vary)), key,
                                           key_holds = key_holds))
        } else {
          missing_column(check, setdiff(entry$vary, columns)[[1L]])
        }
      }
    } else if (has("uid")) {
      # Rows with a non-null `uid` are a subset, so they repeat only if some rows do.
      repeats <- if (duplicates == 0) 0 else {
        full_duplicates(frame$filter(pl$col("uid")$is_not_null()),
                        if (!is.null(unique_distinct)) entry$unique, key_holds = key_holds)
      }
      add("no row with a non-null `uid` repeats another row in every column", n$uid_present, repeats)
    } else {
      missing_column("no row with a non-null `uid` repeats another row in every column", "uid")
    }
  }

  facts <- data.frame(
    table = entry$path, rows = rows, identifiers = identifiers,
    null_uid = if (has("uid")) rows - n$uid_present else NA_real_,
    null_aid = if (has("aid")) rows - n$aid_present else NA_real_,
    duplicates = duplicates,
    removed = if (is.null(entry$removed)) NA_real_ else entry$removed,
    variants = if (is.null(entry$variants)) NA_real_ else entry$variants
  )
  list(checks = do.call(rbind, checks), facts = facts)
}

# The `sources` and `uid_sources` of the officer lookup. `sources` lists the
# source names of each alias, or else only labels, sorted and each once.
# `uid_sources` lists source names only, sorted and each once: the union of
# the source names in `sources` over the aliases of the row's `uid`, or in the
# row's own `sources` without one. The facts count officers (distinct non-null
# `uid`) by their supporting sources, those in a source declared `personnel`
# and those only in other sources, and the aliases in no source by label.
check_officer_sources <- function(path, root, sources, labels) {
  sources <- Filter(function(s) !isFALSE(s$lookup), sources)
  frame <- pl$scan_parquet(file.path(root, path))
  columns <- names(frame$collect_schema())
  names <- vapply(sources, function(s) s$name, character(1))
  personnel <- names[vapply(sources, function(s) isTRUE(s$personnel), logical(1))]
  checks <- c(
    "`sources` lists at least one source, or else only labels",
    sprintf("`sources` names only sources in `proc/spec.R` and the labels %s, sorted and each once",
            and_list(sprintf("`%s`", labels))),
    "`uid_sources` names only sources in `proc/spec.R`, sorted and each once",
    paste("`uid_sources` is the union of the source names in `sources` over the aliases with the",
          "row's `uid`, or in the row's `sources` when `uid` is null")
  )
  absent <- setdiff(c("uid", "sources", "uid_sources"), columns)
  if (length(absent)) {
    checks <- sprintf("%s (column `%s` is missing)", checks, absent[[1L]])
    return(list(checks = data.frame(table = path, check = checks, checked = NA_real_,
                                    failed = NA_real_)))
  }

  # A list column's names among `values`, and whether it has any.
  among <- function(column, values) {
    pl$col(column)$list$set_intersection(pl$lit(as_polars_series(list(values))$cast(pl$List(pl$String))))
  }
  any_of <- function(column, values) among(column, values)$list$len()$gt(0)
  misnamed <- function(column, allowed) {
    canonical <- pl$col(column)$list$unique()$list$sort()$list$join(",")
    (among(column, allowed)$list$len()$ne(pl$col(column)$list$len()) |
       pl$col(column)$list$join(",")$ne_missing(canonical))$fill_null(FALSE)
  }
  # The source names of each officer's aliases, an empty list when none.
  source_name <- pl$col("sources")$is_in(pl$lit(as_polars_series(names))$implode())
  union <- frame$filter(pl$col("uid")$is_not_null())$select("uid", "sources")$explode("sources")$
    group_by("uid")$agg(pl$col("sources")$filter(source_name)$unique()$sort()$alias(".union"))
  expected <- pl$when(pl$col("uid")$is_null())$then(among("sources", names)$list$sort())$
    otherwise(pl$col(".union"))
  n <- collect_list(frame$join(union, on = "uid", how = "left")$select(
    pl$len()$alias("rows"),
    (pl$col("sources")$list$len()$fill_null(0)$eq(0) |
       (any_of("sources", labels) & any_of("sources", names)))$sum()$alias("any"),
    misnamed("sources", c(names, labels))$sum()$alias("sources"),
    misnamed("uid_sources", names)$sum()$alias("uid_sources"),
    expected$list$join(",")$ne_missing(pl$col("uid_sources")$list$join(","))$sum()$alias("union")
  ))

  officers <- collect_list(union$select(
    pl$col(".union")$list$len()$alias("supporting"),
    any_of(".union", personnel)$alias("personnel")
  )$group_by("supporting", "personnel")$agg(pl$len()$alias("n")))
  supporting <- officers$supporting
  depth <- seq(0L, max(c(0L, supporting)))
  labelled <- collect_list(frame$select(!!!lapply(labels, function(label) {
    (any_of("sources", label) & !any_of("sources", names))$sum()$alias(label)
  })))
  quoted <- if (length(personnel)) sprintf("`%s`", personnel) else "a source declared `personnel`"
  outside <- if (length(quoted) > 1L) paste("in neither", and_list(quoted, "nor")) else paste("not in", quoted)
  facts <- data.frame(
    fact = c(
      "officers (distinct `uid`)",
      sprintf("officers with %d supporting source%s", depth, ifelse(depth == 1L, "", "s")),
      sprintf("officers in %s", and_list(quoted, "or")),
      sprintf("officers %s, only in other sources", outside),
      "aliases",
      sprintf("aliases in no source, labelled `%s`", labels)
    ),
    count = c(
      sum(officers$n),
      vapply(depth, function(k) sum(officers$n[supporting == k]), numeric(1)),
      sum(officers$n[officers$personnel]),
      sum(officers$n[!officers$personnel & supporting > 0]),
      n$rows,
      vapply(labels, function(label) as.numeric(labelled[[label]]), numeric(1), USE.NAMES = FALSE)
    )
  )
  list(checks = data.frame(table = path, check = checks, checked = n$rows,
                           failed = c(n$any, n$sources, n$uid_sources, n$union)),
       facts = facts)
}

# Row counts must agree across the stages of a source that keep its rows.
# A distinct source's raw stage has its importer's rows less the exact
# repeats removed and the variants collapsed, and its keyed and event stages
# have the raw rows less the repeats with a non-null `uid` removed at the
# keyed stage (`removed`, from `repeats$tally()`). A shift stage has one row
# per non-null keyed AID plus the keyed rows without an AID.
check_rows <- function(s, root, rows, removed = NULL) {
  stages <- spec$stages(s)
  kept <- setdiff(stages, "shift")
  checks <- list()
  label <- paste(s$name, "stages")
  distinct <- isTRUE(s$distinct)
  if (distinct) {
    check <- "the raw stage has the importer's rows less the exact repeats removed"
    if (length(s$vary)) {
      check <- sprintf("%s and the rows collapsed as %s variants", check,
                       and_list(sprintf("`%s`", s$vary)))
    }
    expected <- removed[["source"]] - removed[["raw"]] - removed[["variants"]]
    checks[[1L]] <- data.frame(
      table = label, check = check, checked = removed[["source"]],
      failed = abs(rows[[spec$stage_path(s, "raw")]] - expected)
    )
  }
  if (length(kept) > 1L) {
    counts <- rows[vapply(kept, function(stage) spec$stage_path(s, stage), character(1))]
    check <- sprintf("row count is equal at the %s stages", and_list(kept))
    expected <- rep(counts[[1L]], length(counts))
    if (distinct) {
      check <- paste0(check, ", net of the repeats with a non-null `uid` removed at the keyed stage")
      expected[kept != "raw"] <- counts[[1L]] - removed[["keyed"]]
    }
    checks[[length(checks) + 1L]] <- data.frame(
      table = label, check = check, checked = counts[[1L]], failed = sum(abs(counts - expected))
    )
  }
  if ("shift" %in% stages) {
    keyed <- pl$scan_parquet(file.path(root, spec$stage_path(s, "keyed")))
    n <- collect_list(keyed$select(
      pl$col("aid")$drop_nulls()$n_unique()$alias("ids"),
      pl$col("aid")$is_null()$sum()$alias("none")
    ))
    expected <- n$ids + n$none
    checks[[length(checks) + 1L]] <- data.frame(
      table = label,
      check = "the shift stage has one row per distinct keyed `aid` plus the keyed rows without one",
      checked = expected, failed = abs(rows[[spec$stage_path(s, "shift")]] - expected)
    )
  }
  do.call(rbind, checks)
}

# ---------------------------------------------------------------------------
# Badge history and badge consumers.
# ---------------------------------------------------------------------------

percent <- function(part, whole) {
  if (whole == 0) "—" else sprintf("%.2f%%", 100 * part / whole)
}

# Star-days on which two or more holders hold a star: per star, each holder's
# rows merged into disjoint spans, then the days that two or more spans cover.
# A null `uid` counts as one holder.
shared_star_days <- function(frame) {
  day <- function(column) column$cast(pl$Int32)
  spans <- frame$select(
    "star", "uid", day(pl$col("dt_start"))$alias("s"),
    day(pl$coalesce("dt_end", "as_of"))$alias("e")
  )$sort("star", "uid", "s", "e", nulls_last = TRUE)$
    with_columns(pl$col("e")$cum_max()$shift(1)$over("star", "uid")$alias(".reach"))$
    with_columns(pl$col("s")$gt(pl$col(".reach"))$fill_null(TRUE)$cum_sum()$over("star", "uid")$
                   alias(".block"))$
    group_by("star", "uid", ".block")$
    agg(pl$col("s")$min(), pl$col("e")$max())
  events <- pl$concat(
    spans$select("star", pl$col("s")$alias("t"), pl$lit(1L)$alias("d")),
    spans$select("star", (pl$col("e") + 1L)$alias("t"), pl$lit(-1L)$alias("d")),
    how = "vertical"
  )$group_by("star", "t")$agg(pl$col("d")$sum())$sort("star", "t")$
    with_columns(
      pl$col("d")$cum_sum()$over("star")$alias(".held"),
      (pl$col("t")$shift(-1)$over("star") - pl$col("t"))$alias(".length")
    )
  collect_list(events$select(
    pl$when(pl$col(".held")$ge(2))$then(pl$col(".length"))$otherwise(0L)$sum()$alias("n")
  ))$n
}

# The badge history at `path`: its values, its `overlap` flag, and its rows
# against the keyed stages of the badge roster source and the observed
# evidence. The generic checks of `check_table()` cover `uid` and the unique
# key. Facts count its rows by source and the roster rows left out.
check_badge <- function(path, root, sources, officer_uids) {
  roster <- Filter(spec$badge_roster, sources)[[1L]]
  observed <- Filter(function(s) identical(s$badge_evidence$kind, "observed"), sources)
  observed_names <- vapply(observed, function(s) s$name, character(1))
  precedence <- roster$badge_evidence$precedence
  generic <- check_table(list(path = path, stage = "badge", unique = spec$badge_unique()),
                         root, officer_uids, NULL, NULL, NULL, NULL)
  frame <- pl$scan_parquet(file.path(root, path))
  columns <- names(frame$collect_schema())
  absent <- setdiff(badge$columns, columns)
  checks <- c(
    "`star` is a whole number without leading zeros, never null",
    "`dt_start` and `as_of` are never null",
    "`dt_end` is null or on or after `dt_start`",
    "`dt_start` and `dt_end` are on or before `as_of`",
    sprintf("`badge_source` is one of %s", and_list(sprintf("`%s`", c(precedence, observed_names)), "or")),
    "`uid` is never null on observed rows",
    "`days` is at least 1 exactly on observed rows, which have no `star_type`",
    "`overlap` is true exactly when a row of another holder for the same star overlaps in time",
    paste("roster rows are the keyed", roster$name, "rows less those without a star or start date,",
          "with an end before the start, repeated in one release, or superseded by a higher-ranked release"),
    paste("observed rows are the distinct (`uid`, `star`) pairs of each observed source's rows",
          "resolved by name with a star and a date")
  )
  if (length(absent)) {
    return(list(
      checks = rbind(generic$checks, data.frame(
        table = path, check = sprintf("%s (column `%s` is missing)", checks, absent[[1L]]),
        checked = NA_real_, failed = NA_real_
      )),
      facts = generic$facts, badge = NULL
    ))
  }

  is_observed <- in_set("badge_source", observed_names)
  is_roster <- in_set("badge_source", precedence)
  n <- collect_list(frame$select(
    pl$len()$alias("rows"),
    (!pl$col("star")$str$contains("^[1-9][0-9]*$")$fill_null(FALSE))$sum()$alias("star"),
    (pl$col("dt_start")$is_null() | pl$col("as_of")$is_null())$sum()$alias("dates"),
    pl$col("dt_end")$lt(pl$col("dt_start"))$fill_null(FALSE)$sum()$alias("inverted"),
    (pl$col("dt_start")$gt(pl$col("as_of"))$fill_null(FALSE) |
       pl$col("dt_end")$gt(pl$col("as_of"))$fill_null(FALSE))$sum()$alias("as_of"),
    (!(is_observed | is_roster))$sum()$alias("source"),
    is_observed$sum()$alias("observed"),
    is_roster$sum()$alias("roster"),
    (is_observed & pl$col("uid")$is_null())$sum()$alias("observed_uid"),
    (is_observed$ne(pl$col("days")$ge(1L)$fill_null(FALSE)) |
       (is_observed & pl$col("star_type")$is_not_null()))$sum()$alias("kinds"),
    pl$col("uid")$is_null()$sum()$alias("no_uid"),
    pl$col("overlap")$fill_null(FALSE)$sum()$alias("overlap")
  ))

  # `overlap`, recomputed. Rows are told apart by the unique key.
  key <- spec$badge_unique()
  spans <- frame$with_columns(pl$coalesce("dt_end", "as_of")$alias(".end"))
  others <- spans$select("star", pl$col("uid")$alias(".uid"), pl$col("dt_start")$alias(".start"),
                         pl$col(".end")$alias(".stop"))
  hits <- spans$select(!!!key, ".end")$join(others, on = "star")$
    filter(pl$col("uid")$ne_missing(pl$col(".uid")) & pl$col("dt_start")$le(pl$col(".stop")) &
             pl$col(".start")$le(pl$col(".end")))$
    select(!!!key)$unique()$with_columns(pl$lit(TRUE)$alias(".hit"))
  overlap <- collect_list(spans$join(hits, on = key, how = "left", nulls_equal = TRUE)$select(
    pl$col("overlap")$ne_missing(pl$col(".hit")$fill_null(FALSE))$sum()$alias("n")
  ))$n

  # Roster rows: the keyed roster stage less the rows left out, counted here.
  keyed <- pl$scan_parquet(file.path(root, spec$stage_path(roster, "keyed")))$
    with_columns(badge$normalize_star(pl$col("star"))$alias("star"))
  unusable <- pl$col("star")$is_null() | pl$col("dt_start")$is_null()
  inverted <- pl$col("dt_end")$lt(pl$col("dt_start"))$fill_null(FALSE)
  left_out <- collect_list(keyed$select(
    pl$len()$alias("keyed"), unusable$sum()$alias("unusable"),
    (!unusable & inverted)$sum()$alias("inverted")
  ))
  valid <- keyed$filter(!unusable & !inverted)
  intervals <- valid$select(!!!key)$unique()
  ranks <- pl$LazyFrame(badge_source = precedence, .rank = seq_along(precedence))
  superseded <- count_rows(intervals$join(ranks, on = "badge_source", how = "left")$
    filter(pl$col("uid")$is_not_null())$
    filter(pl$col(".rank")$gt(pl$col(".rank")$min()$over("uid", "star"))))
  repeated <- count_rows(valid) - count_rows(intervals)
  expected_roster <- left_out$keyed - left_out$unusable - left_out$inverted - repeated - superseded

  # Observed rows: one per (uid, star) pair of each observed source.
  observed_rows <- frame$filter(is_observed)$group_by("badge_source")$agg(pl$len()$alias("n"))
  observed_rows <- collect_list(observed_rows)
  pairs <- vapply(observed, function(s) {
    count_rows(pl$scan_parquet(file.path(root, spec$stage_path(s, "keyed")))$
      filter(pl$col("uid_status")$eq("resolved"))$
      select("uid", badge$normalize_star(pl$col("star"))$alias("star"),
             pl$col(s$badge_evidence$date)$cast(pl$Date)$alias("date"))$
      filter(pl$col("star")$is_not_null() & pl$col("date")$is_not_null())$
      select("uid", "star")$unique())
  }, numeric(1))
  actual_pairs <- vapply(observed_names, function(name) {
    as.numeric(sum(observed_rows$n[observed_rows$badge_source == name]))
  }, numeric(1))

  checks <- rbind(generic$checks, data.frame(
    table = path, check = checks,
    checked = c(rep(n$rows, 5L), n$observed, n$rows, n$rows, left_out$keyed, n$observed),
    failed = c(n$star, n$dates, n$inverted, n$as_of, n$source, n$observed_uid, n$kinds, overlap,
               abs(n$roster - expected_roster), sum(abs(actual_pairs - pairs)))
  ))
  by_source <- collect_list(frame$group_by("badge_source")$agg(pl$len()$alias("n")))
  source_rows <- vapply(c(precedence, observed_names), function(name) {
    as.numeric(sum(by_source$n[by_source$badge_source == name]))
  }, numeric(1))
  facts <- data.frame(
    fact = c(
      sprintf("rows from `%s`", c(precedence, observed_names)),
      sprintf("keyed %s rows", roster$name),
      "roster rows left out: no star or no start date",
      "roster rows left out: end before start",
      "roster rows left out: repeated in one release",
      "roster rows left out: superseded by a higher-ranked release",
      "rows without a `uid` (an unknown holder)",
      "rows with `overlap`",
      "star-days held by two or more holders"
    ),
    value = number(c(source_rows, left_out$keyed, left_out$unusable, left_out$inverted, repeated,
                     superseded, n$no_uid, n$overlap, shared_star_days(frame)))
  )
  list(checks = checks, facts = generic$facts, badge = facts)
}

# A badge consumer: the star + date rule rerun from its raw stage, against
# the `badge_date` rows of its keyed stage, and its precision on the rows
# resolved by name against the declared `floor`.
check_consumer <- function(s, root, officer_path, badge_path) {
  dates <- s$badge_consumer$dates
  floor <- s$badge_consumer$floor
  keyed_path <- spec$stage_path(s, "keyed")
  assessed <- uid$badge_outcomes(file.path(root, spec$raw_path(s)), s$on, dates,
                                 file.path(root, badge_path), file.path(root, officer_path))
  n <- badge$tally(assessed)

  # The rows the rule resolves, as a multiset of their identifier, star,
  # dates and uid, against the keyed stage's `badge_date` rows.
  shared <- unique(c(s$id, "star", dates))
  keyed <- pl$scan_parquet(file.path(root, keyed_path))
  expected <- assessed$
    filter(pl$col("uid_status")$ne("resolved") & pl$col(".badge_outcome")$eq("resolved"))$
    select(!!!shared, pl$col(".badge_uid")$alias("uid"), pl$lit(1L)$alias(".side"))
  actual <- keyed$filter(pl$col("uid_reason")$eq("badge_date"))$
    select(!!!shared, "uid", pl$lit(-1L)$alias(".side"))
  mismatch <- collect_list(pl$concat(expected, actual, how = "vertical")$
    group_by(!!!shared, "uid")$agg(pl$col(".side")$sum())$
    select(pl$col(".side")$abs()$sum()$alias("n")))$n
  keyed_rows <- count_rows(keyed)
  # Disagreements beyond the share that the floor allows.
  allowed <- base::floor(n[["one"]] * (1 - floor) + 1e-9)
  excess <- max(0, n[["one"]] - n[["agree"]] - allowed)
  share <- sprintf("%g%%", 100 * floor)
  checks <- data.frame(
    table = keyed_path,
    check = c(
      paste("`uid_reason` is `badge_date` exactly on the rows that the star + date rule resolves",
            "from the raw stage, with its `uid`"),
      sprintf(paste("on rows resolved by name, the star + date rule returns the name-key `uid` on at",
                    "least %s of the rows where it returns one officer (violations: disagreements",
                    "beyond %s)"), share, sprintf("%g%%", 100 * (1 - floor)))
    ),
    checked = c(keyed_rows, n[["one"]]),
    failed = c(mismatch, excess)
  )
  label <- function(text) sprintf("`%s`: %s", s$name, text)
  facts <- data.frame(
    fact = label(c(
      "rows the name key leaves unresolved, with a star and a date",
      "resolved by star and date (`badge_date`)",
      "left unresolved: two or more holders",
      "left unresolved: a holder without a `uid`",
      "left unresolved: no holder",
      "left unresolved: no holder with the row's last name",
      "left unresolved: holder not among the name-key candidates",
      "rows resolved by name, with a star and a date",
      "the rule returns one officer (coverage)",
      "that officer is the name-key `uid` (precision)",
      "least precision (`floor` in `proc/spec.R`)"
    )),
    value = c(
      number(n[c("unresolved", "resolved", "tie", "unknown_holder", "no_holder",
                 "surname_mismatch", "not_a_name_candidate", "named")]),
      sprintf("%s (%s)", number(n[["one"]]), percent(n[["one"]], n[["named"]])),
      sprintf("%s (%s)", number(n[["agree"]]), percent(n[["agree"]], n[["one"]])),
      sprintf("%.2f%%", 100 * floor)
    )
  )
  list(checks = checks, facts = facts)
}

#' Run every check. Paths in `sources` and `officer_path` are relative to
#' `root`. `window`, `statuses` and `matched` are the event linkage window in
#' microseconds, the values of `aid_match_status`, named as in
#' `match_statuses`, and those that carry an AID. `removed` has, for each
#' source declared distinct, a vector of its importer's rows (`source`), the
#' rows removed as exact repeats at the `raw` and `keyed` stages, and the rows
#' collapsed as `variants` at the raw stage, as `repeats$tally()` returns. `officer_labels` are the labels that the
#' lookup's `sources` may hold in place of source names. `badge_path` is the
#' badge history, checked when a source declares badge evidence or a badge
#' consumer. Returns the `checks` (one row per check, with the rows checked
#' and the violations, NA for a missing column), the `facts` of each table,
#' the counts of `officers` by supporting sources and the `badge` facts.
#' @export
check <- function(sources = spec$sources(), officer_path = "private/officer.parquet",
                  officer_unique = spec$officer_unique(),
                  officer_labels = spec$officer_labels(), root = ".",
                  window = window_us, statuses = match_statuses,
                  matched = matched_statuses, removed = list(),
                  badge_path = spec$badge_path()) {
  sources <- spec$check_sources(sources)
  for (s in sources) {
    counts <- removed[[s$name]]
    if (isTRUE(s$distinct) && !all(c("source", "raw", "variants", "keyed") %in% names(counts))) {
      stop("The rows removed from distinct source ", s$name, " are not given.", call. = FALSE)
    }
  }
  officer_uids <- pl$scan_parquet(file.path(root, officer_path))$
    select("uid")$drop_nulls()$unique()
  shift_sources <- Filter(function(s) isTRUE(s$shift), sources)
  shifts <- NULL
  if (any(vapply(sources, function(s) isTRUE(s$event), logical(1)))) {
    if (length(shift_sources) != 1L) stop("Event links need exactly one source with a shift stage.")
    path <- spec$stage_path(shift_sources[[1L]], "shift")
    shifts <- list(path = path, frame = pl$scan_parquet(file.path(root, path))$
      filter(pl$col("aid")$is_not_null())$
      select(
        "aid",
        pl$col("uid")$alias(".shift_uid"),
        pl$col("dt_start")$alias(".shift_start"),
        pl$col("dt_end")$alias(".shift_end"),
        pl$lit(TRUE)$alias(".shift_found")
      ),
      officers = eligible_shifts(file.path(root, path))$select("uid")$unique()$
        with_columns(pl$lit(TRUE)$alias(".shift_officer")))
  }

  checks <- list()
  facts <- list()
  for (s in sources) {
    rows <- numeric()
    distinct <- isTRUE(s$distinct)
    for (stage in spec$stages(s)) {
      kept <- stage != "shift"
      entry <- list(
        path = spec$stage_path(s, stage), stage = stage,
        id = if (kept) s$id, unique = if (kept) s$unique, distinct = distinct && kept,
        removed = if (distinct && stage %in% c("raw", "keyed")) removed[[s$name]][[stage]],
        vary = if (distinct && stage == "raw") s$vary,
        variants = if (distinct && stage == "raw" && length(s$vary)) removed[[s$name]][["variants"]]
      )
      result <- check_table(entry, root, officer_uids, shifts, window, statuses, matched)
      checks[[length(checks) + 1L]] <- result$checks
      facts[[length(facts) + 1L]] <- result$facts
      rows[entry$path] <- result$facts$rows
    }
    checks[[length(checks) + 1L]] <- check_rows(s, root, rows, removed[[s$name]])
  }
  badge_facts <- NULL
  if (any(vapply(sources, spec$badge_roster, logical(1)))) {
    history <- check_badge(badge_path, root, sources, officer_uids)
    checks[[length(checks) + 1L]] <- history$checks
    facts[[length(facts) + 1L]] <- history$facts
    badge_facts <- history$badge
    for (s in Filter(function(s) !is.null(s$badge_consumer), sources)) {
      consumer <- check_consumer(s, root, officer_path, badge_path)
      checks[[length(checks) + 1L]] <- consumer$checks
      badge_facts <- rbind(badge_facts, consumer$facts)
    }
  }
  officer <- check_table(
    list(path = officer_path, stage = "officer", unique = officer_unique),
    root, NULL, NULL, window, statuses, matched
  )
  checks[[length(checks) + 1L]] <- officer$checks
  facts[[length(facts) + 1L]] <- officer$facts
  supported <- check_officer_sources(officer_path, root, sources, officer_labels)
  checks[[length(checks) + 1L]] <- supported$checks
  list(checks = do.call(rbind, checks), facts = do.call(rbind, facts),
       officers = supported$facts, badge = badge_facts)
}

# ---------------------------------------------------------------------------
# Report.
# ---------------------------------------------------------------------------

duration <- function(us) {
  seconds <- us / 1e6
  if (seconds %% 3600 == 0) return(sprintf("%g h", seconds / 3600))
  if (seconds %% 60 == 0) return(sprintf("%g min", seconds / 60))
  sprintf("%g s", seconds)
}

number <- function(x) {
  ifelse(is.na(x), "—", formatC(x, format = "f", digits = 0, big.mark = ","))
}

failed <- function(checks) is.na(checks$failed) | checks$failed != 0

#' Render the result of `check()` as Markdown lines.
#' @export
report <- function(result) {
  checks <- result$checks
  facts <- result$facts
  bad <- failed(checks)
  summary <- if (any(bad)) {
    sprintf("%d of %d checks fail.", sum(bad), nrow(checks))
  } else {
    sprintf("All %d checks pass.", nrow(checks))
  }
  c(
    "# CPAD build validation",
    "",
    summary,
    "",
    "`./make.sh` writes this report from the built files with `proc/integrity.R`, which takes",
    "identifiers and unique keys from `proc/spec.R` and the event linkage window from `proc/aid.R`.",
    "_checked_ counts the rows a check examines and _violations_ the rows that break it. For a",
    "unique key or exact repeats, violations are the rows beyond one per distinct value. For a",
    "row count, they are the difference from the expected count, which subtracts the rows that",
    "a source declared `distinct` removed as exact repeats or collapsed as variants.",
    "",
    "## Checks",
    "",
    "| table | check | checked | violations |",
    "|---|---|---:|---:|",
    sprintf("| %s | %s | %s | %s |", checks$table, checks$check, number(checks$checked),
            ifelse(is.na(checks$failed), "missing column", number(checks$failed))),
    "",
    "## Tables",
    "",
    "Distinct identifiers count the declared identifier or, in the shift stage, `aid`.",
    "Fully duplicate rows count the rows beyond the first of each set of identical rows.",
    "Repeats removed count the rows that the stage of a source declared `distinct` dropped:",
    "repeated source rows in the raw stage and repeated rows with a non-null `uid` in the",
    "keyed stage. Variants collapsed count the further rows that the raw stage merged into a",
    "row identical in every column outside the source's `vary` columns, which keep their value",
    "where the copies agree and are null where they disagree.",
    "",
    paste("| table | rows | distinct identifiers | null uid | null aid | fully duplicate rows |",
          "repeats removed | variants collapsed |"),
    "|---|---:|---:|---:|---:|---:|---:|---:|",
    sprintf("| %s | %s | %s | %s | %s | %s | %s | %s |", facts$table, number(facts$rows),
            number(facts$identifiers), number(facts$null_uid), number(facts$null_aid),
            number(facts$duplicates), number(facts$removed), number(facts$variants)),
    if (!is.null(result$officers)) c(
      "",
      "## Officer sources",
      "",
      "`sources` in the officer lookup lists the sources whose raw stage has each alias. An alias in",
      "no source has a label instead: `clear` or `registry` when it is in the CLEAR witness file or",
      "the UID registry, and otherwise `derived`, for the alias without a middle initial that the",
      "lookup adds to each profile. `uid_sources` lists the sources that support the officer: the",
      "source names in `sources` over the aliases of one `uid`, without labels. Officers count",
      "distinct `uid` values, and their supporting sources are the sources in `uid_sources`.",
      "",
      "| fact | count |",
      "|---|---:|",
      sprintf("| %s | %s |", result$officers$fact, number(result$officers$count))
    ),
    if (!is.null(result$badge)) c(
      "",
      "## Badge history and fallback",
      "",
      "The badge history has one row per released star interval, from the badge roster source,",
      "or per officer, star and observed source, the span of the officer's observed use of the",
      "star (`proc/badge.R`). For each officer and star, only the intervals of the highest-ranked",
      "release that lists the pair are kept. Star-days count, per star, the days on which two or",
      "more holders hold it, a null `uid` counting as one holder. For each badge consumer, the",
      "star + date rule runs on the rows the name key leaves unresolved, and those it cannot",
      "settle keep their name-key status and reason. On the rows resolved by name, coverage is",
      "the share where the rule returns one officer, and precision the share of those where it",
      "is the name-key `uid`.",
      "",
      "| fact | value |",
      "|---|---:|",
      sprintf("| %s | %s |", result$badge$fact, result$badge$value)
    )
  )
}

#' Check the built database, write the report to `out_path` and stop with
#' every failed check if any fails. Returns `out_path`.
#' @export
validate <- function(out_path = "validation.md", ...) {
  result <- check(...)
  writeLines(report(result), out_path)
  checks <- result$checks
  bad <- checks[failed(checks), , drop = FALSE]
  if (nrow(bad)) {
    lines <- sprintf("  %s: %s (%s of %s rows)", bad$table, bad$check,
                     ifelse(is.na(bad$failed), "missing column", number(bad$failed)),
                     number(bad$checked))
    stop(sprintf("CPAD validation failed %d of %d checks (see %s):\n%s",
                 nrow(bad), nrow(checks), out_path, paste(lines, collapse = "\n")),
         call. = FALSE)
  }
  cat(sprintf("CPAD validation: all %d checks pass.\n", nrow(checks)))
  out_path
}
