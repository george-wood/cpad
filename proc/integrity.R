'.__module__.'

#' Integrity checks of the built CPAD database.
#'
#' The checks scan the built Parquet files lazily and count violations. The
#' files, their stages, identifiers and unique keys (`spec$files()`) and the
#' sources that drop exact repeats come from `proc/spec.R`.
#' The remaining checks follow the columns that carry the shared keys:
#' `uid`, `uid_status`, `uid_reason`, `aid`, `assignment_row_id` and
#' `aid_match_status`. The event linkage window, the strict window, the match
#' statuses and the eligible shifts are the constants and the shift filter
#' that `aid$join_asof` uses, imported from `proc/aid.R`. Each event table's
#' `strict` and `aid_candidate_count` must agree with its statuses and links,
#' and each link must be to an eligible shift, in `linkage_checks()`. The
#' keyed stage of a source with a shift stage must list as many source
#' references as its raw stage, in `check_references()`.
#'
#' The rows that a distinct source drops as exact repeats or collapses as
#' variants are counted when the pipeline runs (`repeats$tally()`) and passed
#' in as `removed`, with the rows that the release rule of a source declared
#' with `releases` supersedes (`releases$tally()`). They reconcile the row
#' counts of the source's stages.
#'
#' A source that declares `references` refers to the rows of other sources:
#' every value of each such column in its last stage, among the rows that a
#' reference's `where` selects, must be in the last stage of the source it
#' names, in `check_foreign_keys()`.
#'
#' The tied candidates (`spec$tie_path()`) are checked when a source is an
#' event source, in `check_tie()`: their key, their pairs against the
#' `ambiguous_assignment` rows of the event tables, and their shifts against
#' the eligible shifts and the linkage window. Each event table's
#' `ambiguous_assignment` rows must find `aid_candidate_count` candidates.
#'
#' A source that declares `releases` has one row per record and release in
#' its raw stage, and its release rule keeps one row per record and `uid` at
#' the keyed stage. `check_releases()` checks the releases, the agreement of
#' the releases of one record and the rows the rule keeps, and counts its
#' rows by release.
#'
#' A source that declares `changes` has the end of each change's window at
#' its keyed stage. `check_changes()` recomputes it and counts the changes
#' that share a date, that do not start from the officer's previous value and
#' that lack a value. With `where`, the changes are the rows it selects, and
#' the facts also count how the first change of an officer follows the
#' officer's other rows. With `close`, it also checks that the first change of
#' a `uid` leaves none of its other dated rows without an end.
#'
#' A source that declares `intervals` has its released windows, kept as
#' released, at its keyed stage: with `where`, the rows it selects.
#' `check_intervals()` checks that none starts or ends after the release's
#' `as_of`, but the ends that the source's `changes` with `close` give, and
#' counts the windows without a start, an end or a value, those that end
#' before or on their start, those that share a `uid` and start, how each
#' window of a `uid` meets the next, and those that `close` ends.
#'
#' A source that declares `tally` has its importer's counts, as `tally()`
#' returns them, passed in as `tallies`, and the report lists them.
#'
#' The `sources` of the officer lookup name the sources in `proc/spec.R` or
#' the labels `spec$officer_labels()`, and its `uid_sources` the sources only.
#' Their checks and the officers by supporting sources are in
#' `check_officer_sources()`.
#'
#' The officer crosswalk (`spec$member_path()`) and its private copy with
#' names are checked when a source declares `members`, in `check_members()`:
#' their values and rules, their member IDs against the sources' raw stages,
#' and the rows that the crosswalk resolves. Its facts count the member IDs by
#' source, the coverage of the first-officer rows, an arrest check against a
#' baseline and the rows before the officer's first appointment.
#'
#' The officer table (`spec$officer_table_path()`) has a row for exactly the
#' issued UIDs of the officer lookup, every non-null `uid` of the other files
#' under db/ is one of its rows, and it has no column with officer names, in
#' `check_officer_table()`. Its facts count its nulls and the officers whose
#' aliases or demographics rows disagree (`proc/officer_table.R`), and those
#' that the source of `fill_demographics` fills. Each filled column's
#' `<column>_source` must name a source exactly where the column has a value.
#'
#' A source that declares `appointed_by` rules out later hires in its UID
#' join. `check_later_hires()` checks that no row it resolves so is dated
#' before its officer's first appointment date and counts the rows. A source
#' that declares `yob_fallback` joins the rows its key finds no alias for
#' again without the birth year, and `check_birth_year()` checks that each row
#' it resolves so has the appointment date of an alias of its `uid`.
#'
#' The badge history (`spec$badge_path()`) is checked when a source declares
#' badge evidence or a badge consumer: its values, its unique key, its
#' `overlap` flag and its rows against the keyed stages it is built from, in
#' `check_badge()`. For each badge consumer, `check_consumer()` reruns the
#' star + date rule from the consumer's raw stage. The `badge_date` rows must
#' be the rows it resolves, as the keyed stage of a distinct source merges
#' them, and on the rows resolved by name the rule must return the name-key
#' `uid` at least as often as the consumer's `floor`.
#'
#' `validate()` writes every count to a Markdown report and then stops with
#' the list of failed checks if any check fails. The report holds counts
#' only, in a fixed order.

box::use(
  polars[as_polars_series, pl],
  proc/aid[eligible_shifts, match_statuses, matched_statuses, window_us],
  proc/badge,
  proc/member,
  proc/officer,
  proc/officer_table,
  proc/repeats,
  proc/spec,
  proc/uid
)

# Identifier columns and their number of lowercase hexadecimal characters.
formats <- c(uid = 16L, aid = 24L, assignment_row_id = 24L)

# The column of a shift source's raw and keyed stages that lists the source
# rows of each released record.
source_references <- "assignment_source_rows"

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

# The rows of a `where`, a list of values named by column: those whose value
# in each column is one of its values. Every row without `where`.
in_where <- function(where) {
  if (!length(where)) return(pl$lit(TRUE))
  pl$all_horizontal(!!!unname(Map(in_set, names(where), where)))
}

# "`a` is `x`", "`a` is `x` or `y` and `b` is `z`".
where_text <- function(where) {
  values <- vapply(where, function(v) and_list(sprintf("`%s`", v), "or"), "")
  and_list(sprintf("`%s` is %s", names(where), values))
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

# Rows of the report for the checks `check` of `table`, with the rows checked
# and the violations, NA where a column is missing. NULL without a check.
checks_of <- function(table, check, checked = NA_real_, failed = NA_real_) {
  if (!length(check)) return(NULL)
  data.frame(table = table, check = check, checked = checked, failed = failed)
}

# The checks `check` of `table` when it lacks a column of `needed`: each
# names the first such column and has no counts. NULL when every column of
# `needed` is in `columns`.
missing_checks <- function(table, check, needed, columns) {
  absent <- setdiff(needed, columns)
  if (!length(absent)) return(NULL)
  checks_of(table, sprintf("%s (column `%s` is missing)", check, absent[[1L]]))
}

# A window of `aid$join_asof()` from `before` the shift start to `after` its
# end, in microseconds, as text. By default the linkage window.
window_text <- function(before = window_us[["before"]], after = window_us[["after"]]) {
  sprintf("%s before the shift start to %s after its end", duration(before), duration(after))
}

# Whether the time `dt` is outside the window from `before` the start
# `.shift_start` to `after` the end `.shift_end` of the shift, in
# microseconds, null when a time is null. By default the linkage window.
outside_window <- function(before = window_us[["before"]], after = window_us[["after"]]) {
  dt <- pl$col("dt")$dt$epoch("us")
  dt$lt(pl$col(".shift_start")$dt$epoch("us")$sub(pl$lit(before)$cast(pl$Int64))) |
    dt$gt(pl$col(".shift_end")$dt$epoch("us")$add(pl$lit(after)$cast(pl$Int64)))
}

# The counts that the checks of a table share, as expressions of its one
# scan: its rows, the rows with a `uid` and with an `aid`, in an event table
# the rows whose `aid` and `aid_match_status` disagree and those with an
# unknown status, and the rows without the identifier.
table_counts <- function(t) {
  counts <- list(rows = pl$len())
  if (t$has("uid")) counts$uid_present <- pl$col("uid")$is_not_null()$sum()
  if (t$has("aid")) counts$aid_present <- pl$col("aid")$is_not_null()$sum()
  if (t$event && t$has("aid", "aid_match_status")) {
    counts$matched <- pl$col("aid")$is_not_null()$ne(in_set("aid_match_status", matched_statuses))$sum()
    counts$known <- (!in_set("aid_match_status", match_statuses))$sum()
  }
  if (length(t$entry$id) && t$has(t$entry$id)) counts$id_null <- pl$col(t$entry$id)$is_null()$sum()
  counts
}

# The column checks of a table, in report order: the identifier formats, the
# UID columns and the link to the officer lookup. Each has its text, the
# count of `table_counts()` it checks and its violations: an expression of
# the rows that break it, which `check_table()` sums in its one scan, or a
# count.
column_rules <- function(t, ctx) {
  rules <- list()
  rule <- function(check, failed, checked = "rows") {
    rules[[length(rules) + 1L]] <<- list(check = check, failed = failed, checked = checked)
  }
  for (column in intersect(names(formats), t$columns)) {
    bad <- !pl$col(column)$str$contains(sprintf("^[0-9a-f]{%d}$", formats[[column]]))
    text <- sprintf("%d lowercase hex characters", formats[[column]])
    if (identical(column, "assignment_row_id")) {
      rule(sprintf("`%s` is %s, never null", column, text), bad$fill_null(TRUE))
    } else {
      rule(sprintf("`%s` is null or %s", column, text), bad)
    }
  }
  for (column in intersect(c("uid_status", "uid_reason"), t$columns)) {
    rule(sprintf("`%s` is never null", column), pl$col(column)$is_null())
  }
  if (t$has("uid", "uid_status")) {
    rule("`uid` is non-null exactly when `uid_status` is resolved",
         pl$col("uid")$is_not_null()$ne(pl$col("uid_status")$eq("resolved")$fill_null(FALSE)))
  }
  # The officer lookup is what the others link to.
  if (t$has("uid") && !identical(t$entry$stage, "officer")) {
    orphan <- t$frame$select("uid")$drop_nulls()$join(ctx$officer_uids, on = "uid", how = "anti")
    rule("every `uid` is in the officer lookup", count_rows(orphan), "uid_present")
  }
  if (t$has("uid", "aid") && !t$event) {
    rule("`aid` is null exactly when `uid` is null", pl$col("aid")$is_null()$ne(pl$col("uid")$is_null()))
  }
  rules
}

# The checks of an event table, in report order: its links to the shift
# stage `ctx$shifts`, its `aid_match_status`, and with the tied candidates
# `ctx$ties`, its `ambiguous_assignment` rows. `n` holds the counts of
# `table_counts()`.
event_checks <- function(t, n, ctx) {
  if (!t$event) return(NULL)
  path <- t$entry$path
  shifts <- ctx$shifts
  no_records <- match_statuses[["no_records"]]
  no_shift <- match_statuses[["no_shift"]]
  checks <- c(
    sprintf("every non-null `aid` is a shift in %s", shifts$path),
    "the linked shift has the event's `uid`",
    sprintf("the event time is inside the linkage window (%s)", window_text()),
    sprintf("`aid` is non-null exactly when `aid_match_status` is %s",
            and_list(sorted(matched_statuses), "or")),
    sprintf("`aid_match_status` is one of %s", and_list(sorted(match_statuses), "or")),
    sprintf(paste("`aid_match_status` is %s exactly on the rows with a `uid` that has no",
                  "eligible shift in %s, among the rows that are %s"),
            no_records, shifts$path, and_list(sorted(c(no_records, no_shift)), "or")),
    sprintf("every %s row has a `uid` with at least one eligible shift in %s", no_shift, shifts$path)
  )
  out <- missing_checks(path, checks, c("aid", "uid", "dt", "aid_match_status"), t$columns)
  if (is.null(out)) {
    found <- pl$col(".shift_found")$is_not_null()
    linked <- collect_list(
      t$frame$filter(pl$col("aid")$is_not_null())$select("aid", "uid", "dt")$
        join(shifts$frame, on = "aid", how = "left")$
        select(
          (!found)$sum()$alias("orphan"),
          (found & pl$col("uid")$ne_missing(pl$col(".shift_uid")))$sum()$alias("uid"),
          (found & outside_window()$fill_null(TRUE))$sum()$alias("outside")
        )
    )
    # The rows without a shift in their window: no eligible shift at all,
    # or eligible shifts elsewhere.
    status <- pl$col("aid_match_status")
    unrecorded <- status$eq(no_records)
    off_shift <- status$eq(no_shift)
    on_record <- pl$col(".shift_officer")$fill_null(FALSE)
    unshifted <- collect_list(
      t$frame$filter(unrecorded | off_shift)$select("uid", "aid_match_status")$
        join(shifts$officers, on = "uid", how = "left")$
        select(
          pl$len()$alias("rows"),
          off_shift$sum()$alias("off_shift"),
          unrecorded$ne(pl$col("uid")$is_not_null() & !on_record)$sum()$alias("records"),
          (off_shift & !on_record)$sum()$alias("nearby")
        )
    )
    out <- checks_of(
      path, checks,
      c(rep(n$aid_present, 3L), n$rows, n$rows, unshifted$rows, unshifted$off_shift),
      c(linked$orphan, linked$uid, linked$outside, n$matched, n$known, unshifted$records,
        unshifted$nearby)
    )
  }
  if (!is.null(ctx$ties)) {
    ambiguous <- match_statuses[["ambiguous"]]
    tied <- sprintf("every %s row has `aid_candidate_count` rows in %s for its `uid` and `dt`",
                    ambiguous, ctx$ties$path)
    tie <- missing_checks(path, tied, c("uid", "dt", "aid_candidate_count", "aid_match_status"),
                          t$columns)
    if (is.null(tie)) {
      candidates <- ctx$ties$frame$group_by("uid", "dt")$agg(pl$len()$alias(".tie_rows"))
      found <- collect_list(
        t$frame$filter(pl$col("aid_match_status")$eq(ambiguous))$
          select("uid", "dt", "aid_candidate_count")$
          join(candidates, on = c("uid", "dt"), how = "left")$
          select(
            pl$len()$alias("rows"),
            pl$col(".tie_rows")$fill_null(0L)$ne(pl$col("aid_candidate_count"))$fill_null(TRUE)$
              sum()$alias("wrong")
          )
      )
      tie <- checks_of(path, tied, found$rows, found$wrong)
    }
    out <- rbind(out, tie)
  }
  out
}

# The linkage checks of an event table, in report order: `strict` against
# `aid_match_status` and, on the rows with an `aid`, against the strict window
# of the linked shift in `ctx$shifts`; `aid_candidate_count` against `aid` and
# the `ambiguous_assignment` rows; and the linked shift against the eligible
# shifts. A row whose `aid` is no shift breaks only the link checks of
# `event_checks()`. `n` holds the counts of `table_counts()`.
linkage_checks <- function(t, n, ctx) {
  if (!t$event) return(NULL)
  path <- t$entry$path
  shifts <- ctx$shifts
  strict <- matched_statuses[["strict"]]
  loose <- matched_statuses[["loose"]]
  ambiguous <- match_statuses[["ambiguous"]]
  strict_us <- window_us[["strict"]]
  checks <- c(
    sprintf(paste("`strict` is true exactly on the %s rows, false exactly on the %s rows and null on",
                  "the others"), strict, loose),
    sprintf(paste("`strict` is true exactly when the event time is inside the strict window of the",
                  "linked shift (%s)"), window_text(strict_us, strict_us)),
    "`aid_candidate_count` is never null, and 1 exactly when `aid` is non-null",
    sprintf("`aid_candidate_count` is above 1 exactly on the %s rows", ambiguous),
    sprintf("the linked shift is an eligible shift in %s", shifts$path)
  )
  needed <- c("aid", "dt", "strict", "aid_candidate_count", "aid_match_status")
  missing <- missing_checks(path, checks, needed, t$columns)
  if (!is.null(missing)) return(missing)
  status <- pl$col("aid_match_status")
  count <- pl$col("aid_candidate_count")
  expected <- pl$when(status$eq(strict))$then(pl$lit(TRUE))$when(status$eq(loose))$then(pl$lit(FALSE))
  rows <- collect_list(t$frame$select(
    pl$col("strict")$ne_missing(expected)$sum()$alias("strict"),
    (count$is_null() | pl$col("aid")$is_not_null()$ne(count$eq(1L)$fill_null(FALSE)))$sum()$alias("one"),
    count$gt(1L)$fill_null(FALSE)$ne(status$eq(ambiguous)$fill_null(FALSE))$sum()$alias("tied")
  ))
  found <- pl$col(".shift_found")$is_not_null()
  inside <- !outside_window(strict_us, strict_us)
  linked <- collect_list(
    t$frame$filter(pl$col("aid")$is_not_null())$select("aid", "dt", "strict")$
      join(shifts$frame, on = "aid", how = "left")$
      join(shifts$eligible, on = "aid", how = "left")$
      select(
        (found & pl$col("strict")$ne(inside)$fill_null(TRUE))$sum()$alias("window"),
        (found & pl$col(".shift_eligible")$is_null())$sum()$alias("eligible")
      )
  )
  checks_of(path, checks, c(n$rows, n$aid_present, n$rows, n$rows, n$aid_present),
            c(rows$strict, linked$window, rows$one, rows$tied, linked$eligible))
}

# The key checks of a table, in report order: one row per non-null `aid` in
# the shift stage, the identifier never null, and the unique key. Returns
# the checks and what the facts and the distinct checks reuse: the distinct
# non-null AIDs of the shift stage (`aid_distinct`), the distinct values of
# the unique key (`unique_distinct`) and whether it holds (`key_holds`).
key_checks <- function(t, n) {
  entry <- t$entry
  path <- entry$path
  checks <- NULL
  aid_distinct <- NULL
  if (identical(entry$stage, "shift")) {
    check <- "`aid` is unique among non-null rows"
    checks <- missing_checks(path, check, "aid", t$columns)
    if (is.null(checks)) {
      aid_distinct <- collect_list(t$frame$select(pl$col("aid")$drop_nulls()$n_unique()$alias("n")))$n
      checks <- checks_of(path, check, n$aid_present, n$aid_present - aid_distinct)
    }
  }
  if (length(entry$id)) {
    check <- sprintf("identifier `%s` is never null", entry$id)
    id <- missing_checks(path, check, entry$id, t$columns)
    checks <- rbind(checks, if (is.null(id)) checks_of(path, check, n$rows, n$id_null) else id)
  }
  unique_distinct <- NULL
  keyed_rows <- n$rows
  resolved <- isTRUE(entry$resolved)
  if (length(entry$unique)) {
    check <- sprintf("unique key %s holds", key_label(entry$unique))
    if (resolved) check <- paste(check, "among the rows with a non-null `uid`")
    key <- missing_checks(path, check, entry$unique, t$columns)
    if (is.null(key)) {
      covered <- if (resolved) t$frame$filter(pl$col("uid")$is_not_null()) else t$frame
      if (resolved) keyed_rows <- n$uid_present
      unique_distinct <- collect_list(covered$select(distinct(entry$unique)$alias("n")))$n
      key <- checks_of(path, check, keyed_rows, keyed_rows - unique_distinct)
    }
    checks <- rbind(checks, key)
  }
  list(checks = checks, aid_distinct = aid_distinct, unique_distinct = unique_distinct,
       key_holds = !is.null(unique_distinct) && keyed_rows == unique_distinct)
}

# The checks of a stage of a distinct source. Its raw stage has no exact
# repeats and no two rows that agree outside its `vary` columns, and its
# later stages no repeats among the rows with a non-null `uid` and no two
# such rows that agree outside `uid_reason` and its `vary` columns.
# `duplicates` counts the fully duplicate rows of the stage and `keys` holds
# the result of `key_checks()`.
distinct_checks <- function(t, n, keys, duplicates) {
  entry <- t$entry
  if (!isTRUE(entry$distinct)) return(NULL)
  path <- entry$path
  declared <- if (!is.null(keys$unique_distinct)) entry$unique
  if (identical(entry$stage, "raw")) {
    checks <- checks_of(path, "no row repeats another row in every column", n$rows, duplicates)
    if (!length(entry$vary)) return(checks)
    check <- sprintf("no two rows agree in every column other than %s",
                     and_list(sprintf("`%s`", entry$vary)))
    vary <- missing_checks(path, check, entry$vary, t$columns)
    if (is.null(vary)) {
      # A unique key outside the `vary` columns rules out such rows.
      key <- if (!any(declared %in% entry$vary)) declared
      vary <- checks_of(path, check, n$rows,
                        full_duplicates(t$frame$select(!!!setdiff(t$columns, entry$vary)), key,
                                        key_holds = keys$key_holds))
    }
    return(rbind(checks, vary))
  }
  merged <- c("uid_reason", entry$vary)
  repeats <- "no row with a non-null `uid` repeats another row in every column"
  agree <- sprintf("no two rows with a non-null `uid` agree in every column other than %s",
                   and_list(sprintf("`%s`", merged)))
  unresolvable <- missing_checks(path, c(repeats, agree), "uid", t$columns)
  if (!is.null(unresolvable)) return(unresolvable)
  resolved <- t$frame$filter(pl$col("uid")$is_not_null())
  # Rows with a non-null `uid` are a subset, so they repeat only if some rows do.
  repeated <- if (duplicates == 0) 0 else full_duplicates(resolved, declared, key_holds = keys$key_holds)
  agreed <- missing_checks(path, agree, merged, t$columns)
  if (is.null(agreed)) {
    # A unique key outside the columns that may differ rules out such rows.
    key <- if (!any(declared %in% merged)) declared
    agreed <- checks_of(path, agree, n$uid_present,
                        full_duplicates(resolved$select(!!!setdiff(t$columns, merged)), key,
                                        key_holds = keys$key_holds))
  }
  rbind(checks_of(path, repeats, n$uid_present, repeated), agreed)
}

# One table file: its checks (`check`, `checked`, `failed`) in report order,
# its column, event, key and distinct checks, and its facts. `entry` is its
# entry of `spec$files()`. For a stage of a distinct source, `entry$distinct`
# marks the raw, keyed and event stages, `entry$removed` holds the rows that
# its raw or keyed stage dropped as exact repeats, `entry$vary` names the
# columns its rows may differ in, besides `uid_reason` after the raw stage,
# and `entry$variants` holds the rows that the raw or keyed stage collapsed
# as variants. `ctx` is the context of `check()`.
check_table <- function(entry, ctx) {
  frame <- pl$scan_parquet(file.path(ctx$root, entry$path))
  columns <- names(frame$collect_schema())
  t <- list(entry = entry, frame = frame, columns = columns, event = identical(entry$stage, "event"),
            has = function(...) all(c(...) %in% columns))

  # The counts and the column checks in one scan.
  rules <- column_rules(t, ctx)
  counts <- table_counts(t)
  for (i in seq_along(rules)) {
    if (!is.numeric(rules[[i]]$failed)) counts[[sprintf(".rule%d", i)]] <- rules[[i]]$failed$sum()
  }
  n <- collect_list(frame$select(!!!lapply(names(counts), function(name) counts[[name]]$alias(name))))
  column <- do.call(rbind, lapply(seq_along(rules), function(i) {
    r <- rules[[i]]
    checks_of(entry$path, r$check, n[[r$checked]],
              if (is.numeric(r$failed)) r$failed else n[[sprintf(".rule%d", i)]])
  }))
  keys <- key_checks(t, n)

  # Facts.
  identifiers <- NA_real_
  if (identical(entry$stage, "shift")) {
    identifiers <- if (is.null(keys$aid_distinct)) NA_real_ else keys$aid_distinct
  } else if (length(entry$id) && t$has(entry$id)) {
    identifiers <- if (identical(entry$unique, entry$id) && !is.null(keys$unique_distinct)) {
      keys$unique_distinct
    } else {
      collect_list(frame$select(pl$col(entry$id)$drop_nulls()$n_unique()$alias("n")))$n
    }
  }
  duplicates <- if (!is.null(keys$aid_distinct)) {
    full_duplicates(frame, "aid", pl$col("aid")$is_null(), n$aid_present == keys$aid_distinct)
  } else if (!is.null(keys$unique_distinct)) {
    full_duplicates(frame, entry$unique, if (isTRUE(entry$resolved)) pl$col("uid")$is_null(),
                    keys$key_holds)
  } else {
    full_duplicates(frame)
  }

  # The shift and event checks never both apply, so the event and linkage
  # checks can precede the key checks, which begin with the shift stage's.
  checks <- rbind(column, event_checks(t, n, ctx), linkage_checks(t, n, ctx), keys$checks,
                  distinct_checks(t, n, keys, duplicates))
  facts <- data.frame(
    table = entry$path, rows = n$rows, identifiers = identifiers,
    null_uid = if (t$has("uid")) n$rows - n$uid_present else NA_real_,
    null_aid = if (t$has("aid")) n$rows - n$aid_present else NA_real_,
    duplicates = duplicates,
    removed = if (is.null(entry$removed)) NA_real_ else entry$removed,
    variants = if (is.null(entry$variants)) NA_real_ else entry$variants
  )
  list(checks = checks, facts = facts)
}

# The `sources` and `uid_sources` of the officer lookup. `sources` lists the
# source names of each alias, or else only labels, sorted and each once.
# `uid_sources` lists source names only, sorted and each once: the union of
# the source names in `sources` over the aliases of the row's `uid`, or in the
# row's own `sources` without one. The facts count officers (distinct non-null
# `uid`) by their supporting sources, those in a source declared `personnel`
# and those only in other sources, and the aliases in no source by label.
check_officer_sources <- function(path, root, sources, labels) {
  sources <- spec$lookup_sources(sources)
  frame <- pl$scan_parquet(file.path(root, path))
  columns <- names(frame$collect_schema())
  names <- vapply(sources, function(s) s$name, character(1))
  personnel <- names[vapply(sources, function(s) s$personnel, logical(1))]
  checks <- c(
    "`sources` lists at least one source, or else only labels",
    sprintf("`sources` names only sources in `proc/spec.R` and the labels %s, sorted and each once",
            and_list(sprintf("`%s`", labels))),
    "`uid_sources` names only sources in `proc/spec.R`, sorted and each once",
    paste("`uid_sources` is the union of the source names in `sources` over the aliases with the",
          "row's `uid`, or in the row's `sources` when `uid` is null")
  )
  missing <- missing_checks(path, checks, c("uid", "sources", "uid_sources"), columns)
  if (!is.null(missing)) return(list(checks = missing))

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

# The officer table of `entry`: a `uid` on every row, its `uid` values the
# issued UIDs of the officer lookup at `lookup`, every non-null `uid` of the
# other files of `files` among them, and no column with officer names. The
# generic checks of `check_table()` cover the format of `uid`, its link to the
# lookup and the unique key. The facts count the nulls of each column, the
# officers whose aliases in the lookup, or whose rows in the raw stage of the
# source of the demographics, hold two or more values or a row without one,
# and the officers without such a row.
check_officer_table <- function(entry, ctx, lookup, files, sources) {
  path <- entry$path
  root <- ctx$root
  generic <- check_table(entry, ctx)
  frame <- pl$scan_parquet(file.path(root, path))
  columns <- names(frame$collect_schema())
  named <- officer_table$name_columns()
  checks <- c(
    "`uid` is never null",
    sprintf("the `uid` values are the distinct non-null `uid` values of %s", lookup),
    sprintf("every non-null `uid` of the other files under db/ is in %s", path)
  )
  held <- sprintf("no column holds officer names (%s)", and_list(sprintf("`%s`", named), "or"))
  out <- missing_checks(path, checks, "uid", columns)
  if (is.null(out)) {
    n <- collect_list(frame$select(pl$len()$alias("rows"), pl$col("uid")$is_null()$sum()$alias("null")))
    listed <- frame$select("uid")$drop_nulls()$unique()
    unlisted <- count_rows(ctx$officer_uids$join(listed, on = "uid", how = "anti"))
    unissued <- count_rows(listed$join(ctx$officer_uids, on = "uid", how = "anti"))
    others <- Filter(function(f) !f$stage %in% c("officer_table", "officer"), files)
    scans <- lapply(others, function(f) pl$scan_parquet(file.path(root, f$path)))
    scans <- Filter(function(scan) "uid" %in% names(scan$collect_schema()), scans)
    linked <- list(rows = 0, orphans = 0)
    if (length(scans)) {
      uids <- pl$concat(!!!lapply(scans, function(scan) scan$select("uid")), how = "vertical")$drop_nulls()
      linked <- collect_list(
        uids$join(listed$with_columns(pl$lit(TRUE)$alias(".listed")), on = "uid", how = "left")$
          select(pl$len()$alias("rows"), pl$col(".listed")$is_null()$sum()$alias("orphans"))
      )
    }
    issued <- count_rows(ctx$officer_uids)
    out <- checks_of(path, checks, c(n$rows, issued, linked$rows), c(n$null, unlisted + unissued, linked$orphans))
  }
  out <- rbind(out, checks_of(path, held, length(columns), length(intersect(named, columns))))

  # Facts, from the officer lookup and the sources of the demographics as
  # `officer_table$values()` reads them.
  source <- spec$demographics_source(sources)
  demographics <- if (!is.null(source)) {
    list(path = file.path(root, spec$stage_path(source, "raw")), columns = source$demographics, name = source$name)
  }
  filler <- if (!is.null(source)) spec$fill_demographics_source(sources)
  fill <- if (!is.null(filler)) {
    list(path = file.path(root, spec$stage_path(filler, "raw")), columns = filler$fill_demographics,
         name = filler$name)
  }
  # Each column that `fill` fills names the source of its value: the source
  # of the demographics or `fill`, where the column has a value, and nothing
  # where it has none.
  if (!is.null(fill)) {
    sourced <- officer_table$source_column(fill$columns)
    checks <- sprintf("%s is `%s` or `%s` exactly where %s has a value", sprintf("`%s`", sourced), source$name,
                      fill$name, sprintf("`%s`", fill$columns))
    named_by <- missing_checks(path, checks, c(fill$columns, sourced), columns)
    if (is.null(named_by)) {
      wrong <- collect_list(frame$select(!!!unname(Map(function(column, by) {
        (pl$col(column)$is_null() & pl$col(by)$is_not_null() |
           pl$col(column)$is_not_null() & !pl$col(by)$is_in(pl$lit(c(source$name, fill$name))$implode())$
             fill_null(FALSE))$sum()$alias(by)
      }, fill$columns, sourced))))
      named_by <- checks_of(path, checks, count_rows(frame), unlist(wrong[sourced], use.names = FALSE))
    }
    out <- rbind(out, named_by)
  }
  derived <- c(officer_table$lookup_columns(), demographics$columns)
  values <- officer_table$values(file.path(root, lookup), demographics, fill)
  none <- function(column) pl$col(paste0(".n_", column))$fill_null(0L)$eq(0L)
  counted <- collect_list(values$select(
    !!!if (!is.null(source)) list(pl$col(".rows")$is_null()$sum()$alias("unlisted")),
    !!!unlist(lapply(derived, function(column) list(
      pl$col(paste0(".n_", column))$gt(1L)$fill_null(FALSE)$sum()$alias(paste0("several_", column)),
      pl$col(paste0(".null_", column))$fill_null(FALSE)$sum()$alias(paste0("blank_", column))
    )), recursive = FALSE),
    !!!unlist(lapply(fill$columns, function(column) {
      filled <- officer_table$fill_name(column)
      list(
        none(column)$sum()$alias(paste0("none_", column)),
        (none(column) & pl$col(filled)$is_not_null())$sum()$alias(paste0("filled_", column)),
        (none(column) & pl$col(paste0(".n_", filled))$gt(1L)$fill_null(FALSE))$sum()$alias(paste0("split_", column)),
        (none(column) & pl$col(".fill_rows")$is_null())$sum()$alias(paste0("unfilled_", column))
      )
    }), recursive = FALSE)
  ))
  present <- intersect(derived, columns)
  nulls <- if (length(present)) {
    collect_list(frame$select(!!!lapply(present, function(column) pl$col(column)$is_null()$sum()$alias(column))))
  } else {
    list()
  }
  null_count <- function(column) if (column %in% present) nulls[[column]] else NA_real_
  rows_of <- function(column) {
    if (column %in% officer_table$lookup_columns()) c("aliases hold", "an alias") else {
      c(sprintf("`%s` rows hold", source$name), sprintf("a `%s` row", source$name))
    }
  }
  fill_facts <- function(column) {
    if (!column %in% fill$columns) return(NULL)
    data.frame(
      fact = sprintf("`%s`: officers without a `%s` value%s", column, source$name, c(
        "", sprintf(", filled from `%s`", fill$name),
        sprintf(", whose `%s` rows hold two or more values", fill$name),
        sprintf(", without a `%s` row", fill$name))),
      count = unlist(counted[paste0(c("none_", "filled_", "split_", "unfilled_"), column)], use.names = FALSE)
    )
  }
  facts <- rbind(
    data.frame(
      fact = c(sprintf("officers (rows of %s)", path),
               if (!is.null(source)) sprintf("officers without a `%s` row", source$name)),
      count = c(count_rows(frame), if (!is.null(source)) counted$unlisted)
    ),
    do.call(rbind, lapply(derived, function(column) rbind(
      data.frame(
        fact = c(sprintf("`%s`: null", column),
                 sprintf("`%s`: officers whose %s two or more values", column, rows_of(column)[[1L]]),
                 sprintf("`%s`: officers with %s without one", column, rows_of(column)[[2L]])),
        count = c(null_count(column), counted[[paste0("several_", column)]], counted[[paste0("blank_", column)]])
      ),
      fill_facts(column)
    )))
  )
  list(checks = rbind(generic$checks, out), facts = generic$facts, officer_table = facts)
}

# Row counts must agree across the stages of a source that keep its rows.
# A distinct source's raw stage has its importer's rows less the exact
# repeats removed and the variants collapsed, and its keyed and event stages
# have the raw rows less the rows that its release rule superseded, if it
# declares `releases`, and the rows with a non-null `uid` that the keyed
# stage removed as exact repeats or collapsed as variants (`removed`, from
# `releases$tally()` and `repeats$tally()`). A shift stage has one row per
# non-null keyed AID plus the keyed rows without an AID.
check_rows <- function(s, root, rows, removed = NULL) {
  stages <- spec$stages(s)
  kept <- setdiff(stages, "shift")
  checks <- list()
  label <- paste(s$name, "stages")
  distinct <- s$distinct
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
      released <- !is.null(s$releases)
      check <- paste0(check, ", net of ", if (released) "the rows that the release rule superseded and ",
                      "the rows with a non-null `uid` that the keyed stage removed as exact repeats or ",
                      "collapsed as variants")
      superseded <- if (released) removed[["superseded"]] else 0
      expected[kept != "raw"] <- counts[[1L]] - superseded - removed[["keyed"]] - removed[["keyed_variants"]]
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

# The source references of a source with a shift stage: its keyed stage
# lists as many in `source_references` as its raw stage, which has one row per
# released record and an entry per occurrence.
check_references <- function(s, root) {
  label <- paste(s$name, "stages")
  check <- sprintf("the keyed stage has as many source references in `%s` as the raw stage",
                   source_references)
  frames <- lapply(c(raw = "raw", keyed = "keyed"), function(stage) {
    pl$scan_parquet(file.path(root, spec$stage_path(s, stage)))
  })
  for (frame in frames) {
    missing <- missing_checks(label, check, source_references, names(frame$collect_schema()))
    if (!is.null(missing)) return(missing)
  }
  n <- vapply(frames, function(frame) {
    as.numeric(collect_list(frame$select(pl$col(source_references)$list$len()$sum()$alias("n")))$n)
  }, numeric(1))
  data.frame(table = label, check = check, checked = n[["raw"]], failed = abs(n[["keyed"]] - n[["raw"]]))
}

# The references of a source to the rows of other sources (`references` in
# `proc/spec.R`): every value of each column in its last stage, a null
# counting as a violation, is in the last stage of the source it names. A
# reference with `where` covers only the rows whose value in each of its
# columns is one of the values given.
check_foreign_keys <- function(s, root, sources) {
  last <- function(source) spec$stage_path(source, utils::tail(spec$stages(source), 1L))
  path <- last(s)
  do.call(rbind, lapply(names(s$references), function(target) {
    reference <- s$references[[target]]
    column <- spec$reference_column(reference)
    where <- spec$reference_where(reference)
    referred <- last(Find(function(x) identical(x$name, target), sources))
    check <- sprintf("every `%s` is in %s", column, referred)
    if (length(where)) check <- sprintf("%s, among the rows whose %s", check, where_text(where))
    frames <- list(pl$scan_parquet(file.path(root, path)), pl$scan_parquet(file.path(root, referred)))
    needed <- list(c(column, names(where)), column)
    for (i in seq_along(frames)) {
      missing <- missing_checks(path, check, needed[[i]], names(frames[[i]]$collect_schema()))
      if (!is.null(missing)) return(missing)
    }
    for (name in names(where)) frames[[1L]] <- frames[[1L]]$filter(in_set(name, where[[name]]))
    values <- frames[[2L]]$select(column)$drop_nulls()$unique()
    n <- collect_list(frames[[1L]]$select(column)$
      join(values$with_columns(pl$lit(TRUE)$alias(".referred")), on = column, how = "left")$
      select(pl$len()$alias("rows"), pl$col(".referred")$is_null()$sum()$alias("orphans")))
    checks_of(path, check, n$rows, n$orphans)
  }))
}

# The release rule of `s` (`releases` in `proc/spec.R`). Its raw stage has
# one row per record and release, of a release in the rule's `order`, and the
# rows of one record agree in the `agree` columns, null equal to null. Each
# later stage has every record of the raw stage, and a row with a null `uid`
# only for a record without another row. The facts count the raw rows by
# release, the rows the rule superseded (`superseded`), the rows of the last
# stage by release, and in it the records by their number of rows and the
# rows with a null `uid`.
check_releases <- function(s, root, superseded) {
  rule <- s$releases
  id <- s$id
  stages <- setdiff(spec$stages(s), "shift")
  paths <- vapply(stages, function(stage) spec$stage_path(s, stage), character(1))
  frames <- lapply(paths, function(path) pl$scan_parquet(file.path(root, path)))
  release <- function(text) sprintf("`%s`", text)
  raw_checks <- c(
    sprintf("`%s` is one of %s", rule$column, and_list(release(rule$order), "or")),
    sprintf("(`%s`, `%s`) is unique", id, rule$column),
    sprintf("the rows of one `%s` agree in %s, null equal to null", id, and_list(release(rule$agree)))
  )
  later_checks <- c(sprintf("every `%s` of %s has a row", id, paths[["raw"]]),
                    sprintf("a row with a null `uid` is the only row of its `%s`", id))
  checks <- missing_checks(paths[["raw"]], raw_checks, c(id, rule$column, rule$agree),
                           names(frames$raw$collect_schema()))
  if (is.null(checks)) {
    n <- collect_list(frames$raw$select(
      pl$len()$alias("rows"),
      pl$col(id)$n_unique()$alias("ids"),
      (!in_set(rule$column, rule$order))$sum()$alias("unknown"),
      distinct(c(id, rule$column))$alias("pairs")
    ))
    disagree <- count_rows(frames$raw$select(id, !!!rule$agree)$unique()$
                             group_by(id)$agg(pl$len()$alias("n"))$filter(pl$col("n")$gt(1L)))
    checks <- checks_of(paths[["raw"]], raw_checks, c(n$rows, n$rows, n$ids),
                        c(n$unknown, n$rows - n$pairs, disagree))
  }
  ids <- frames$raw$select(id)$unique()
  for (stage in setdiff(stages, "raw")) {
    frame <- frames[[stage]]
    later <- missing_checks(paths[[stage]], later_checks, c(id, "uid"), names(frame$collect_schema()))
    if (is.null(later)) {
      n <- collect_list(frame$select(
        pl$col("uid")$is_null()$sum()$alias("unresolved"),
        (pl$col("uid")$is_null() & pl$len()$over(id)$gt(1L))$sum()$alias("beside")
      ))
      lost <- count_rows(ids$join(frame$select(id), on = id, how = "anti"))
      later <- checks_of(paths[[stage]], later_checks, c(count_rows(ids), n$unresolved), c(lost, n$beside))
    }
    checks <- rbind(checks, later)
  }
  # Facts.
  label <- function(text) sprintf("`%s`: %s", s$name, text)
  by_release <- function(frame) {
    counts <- as.data.frame(frame$group_by(rule$column)$agg(pl$len()$alias("n"))$collect())
    n <- counts$n[match(rule$order, counts[[rule$column]])]
    ifelse(is.na(n), 0, n)
  }
  last <- frames[[length(frames)]]
  final <- paths[[length(paths)]]
  rows_per_id <- as.data.frame(last$group_by(id)$agg(pl$len()$alias("rows"))$
                                 group_by("rows")$agg(pl$len()$alias("n"))$sort("rows")$collect())
  facts <- data.frame(
    fact = label(c(
      sprintf("rows of %s with `%s` %s", paths[["raw"]], rule$column, release(rule$order)),
      "rows superseded by the release rule",
      sprintf("rows of %s with `%s` %s", final, rule$column, release(rule$order)),
      sprintf("`%s` values with %d row%s in %s", id, rows_per_id$rows, ifelse(rows_per_id$rows == 1L, "", "s"),
              final),
      sprintf("rows of %s with a null `uid`", final)
    )),
    value = number(c(by_release(frames$raw), superseded, by_release(last), rows_per_id$n,
                     count_rows(last$filter(pl$col("uid")$is_null()))))
  )
  list(checks = checks, facts = facts)
}

# The windows of a source of changes `s` (`changes` in `proc/spec.R`) in its
# keyed stage. The end of each row's window is the day before the next later
# date of a change of its `uid`, found here by an asof join, and null on the
# officer's last date and on the rows without a `uid` or a date. With
# `where`, the changes are the rows it selects, and the check and the facts
# cover them alone. With `close` as well, a second check covers the other
# rows with a `uid` and a date whose `uid` has a change: none is without an
# end, as the first change closes the open ones. The facts count the rows
# with a `uid` and with an end, the changes that share their `uid` and date
# with another, and, of the changes after an earlier one of their `uid`, those
# whose `from` is a `to` of the changes on the previous date, those whose
# `from` differs and those without one, and the rows without a `to` or a
# `from`. With `where`, they first count the changes, and then the other rows
# with a `uid` and a date, those of them without an end that a later change
# of their `uid` follows, and the first changes of a `uid` after its other
# rows, by whether their `from` is a `to` of its other rows on their latest
# date before the change.
check_changes <- function(s, root) {
  rule <- s$changes
  date <- rule$date
  end <- rule$end
  where <- rule$where
  path <- spec$stage_path(s, "keyed")
  rows <- pl$scan_parquet(file.path(root, path))
  check <- sprintf(paste("`%s` is the day before the next later `%s` of a row with the row's `uid`, and",
                         "null on the officer's last `%s` and on the rows without a `uid` or a `%s`"),
                   end, date, date, date)
  if (length(where)) check <- sprintf("%s, among the rows whose %s", check, where_text(where))
  closes <- isTRUE(rule$close)
  close_check <- if (closes) {
    sprintf(paste("every row with a `uid` and a `%s` that is not a change has a `%s` when its `uid` has a",
                  "change, as the day before the first change closes an open window, the changes being the",
                  "rows whose %s"), date, end, where_text(where))
  }
  missing <- missing_checks(path, c(check, close_check),
                            c("uid", date, end, rule$from, rule$to, names(where)), names(rows$collect_schema()))
  if (!is.null(missing)) return(list(checks = missing, facts = NULL))
  frame <- rows$filter(in_where(where))
  dated <- pl$col("uid")$is_not_null() & pl$col(date)$is_not_null()
  dates <- frame$filter(dated)$select("uid", pl$col(date)$alias(".next"))$unique()$sort(".next")
  following <- frame$filter(dated)$select("uid", date, end)$
    with_columns(pl$col(date)$dt$offset_by("1d")$alias(".after"))$
    sort(".after")$
    join_asof(dates, left_on = ".after", right_on = ".next", by = "uid", strategy = "forward",
              check_sortedness = FALSE)
  expected <- pl$col(".next")$dt$offset_by("-1d")
  n <- collect_list(following$select(pl$col(end)$ne_missing(expected)$sum()$alias("wrong")))
  undated <- count_rows(frame$filter(!dated & pl$col(end)$is_not_null()))
  checks <- checks_of(path, check, count_rows(frame), n$wrong + undated)

  # The changes of each `uid` on its previous date, with their `to` values.
  previous <- frame$filter(dated)$select("uid", date)$unique()$
    with_columns(pl$col(date)$shift(1L)$over("uid", order_by = date)$alias(".previous"))
  before <- frame$filter(dated)$
    select("uid", pl$col(date)$alias(".previous"), pl$col(rule$to)$alias(rule$from))$
    drop_nulls()$unique()$with_columns(pl$lit(TRUE)$alias(".continues"))
  followed <- frame$filter(dated)$select("uid", date, rule$from)$
    join(previous, on = c("uid", date), how = "left")$
    filter(pl$col(".previous")$is_not_null())$
    join(before, on = c("uid", ".previous", rule$from), how = "left")
  f <- collect_list(followed$select(
    pl$len()$alias("after"),
    pl$col(rule$from)$is_null()$sum()$alias("without"),
    pl$col(".continues")$fill_null(FALSE)$sum()$alias("continues")
  ))
  shared <- collect_list(frame$filter(dated)$select("uid", date)$
    group_by("uid", date)$agg(pl$len()$alias("n"))$filter(pl$col("n")$gt(1L))$
    select(pl$len()$alias("pairs"), pl$col("n")$sum()$alias("rows")))
  totals <- collect_list(frame$select(
    pl$len()$alias("rows"),
    pl$col("uid")$is_not_null()$sum()$alias("uid"),
    pl$col(end)$is_not_null()$sum()$alias("ended"),
    (dated & pl$col(end)$is_null())$sum()$alias("last"),
    pl$col(rule$to)$is_null()$sum()$alias("no_to"),
    pl$col(rule$from)$is_null()$sum()$alias("no_from")
  ))
  if (closes) {
    # The other rows with a `uid` and a date whose `uid` has a change.
    closed <- collect_list(rows$filter(dated & !in_where(where))$
      join(first_changes(rows, rule), on = "uid", how = "semi")$
      select(pl$len()$alias("rows"), pl$col(end)$is_null()$sum()$alias("open")))
    checks <- rbind(checks, checks_of(path, close_check, closed$rows, closed$open))
  }
  label <- function(text) sprintf("`%s`: %s", s$name, text)
  facts <- data.frame(
    fact = label(c(
      "rows with a `uid`",
      sprintf("rows with a `%s`: a later change of the `uid` ends the window", end),
      sprintf("rows with a `uid` and a `%s`, without a `%s`: the officer's last date", date, end),
      sprintf("rows that share their `uid` and `%s` with another row", date),
      sprintf("pairs of `uid` and `%s` with two or more rows", date),
      "changes after an earlier change of their `uid`",
      sprintf("of them, `%s` is a `%s` of the changes on the previous date", rule$from, rule$to),
      sprintf("of them, `%s` differs from every `%s` of the changes on the previous date", rule$from, rule$to),
      sprintf("of them, without a `%s`", rule$from),
      sprintf("rows without a `%s`", rule$to),
      sprintf("rows without a `%s`", rule$from)
    )),
    value = number(c(totals$uid, totals$ended, totals$last, shared$rows, shared$pairs,
                     f$after, f$continues, f$after - f$without - f$continues, f$without, totals$no_to,
                     totals$no_from))
  )
  if (length(where)) {
    facts <- rbind(data.frame(fact = label(sprintf("rows whose %s: the changes", where_text(where))),
                              value = number(totals$rows)),
                   facts, followed_facts(rows, rule, label))
  }
  list(checks = checks, facts = facts)
}

# The first date of a change of each `uid` of a source of changes, from all the
# rows of its keyed stage `rows`, as the columns `uid` and `.first`.
first_changes <- function(rows, rule) {
  rows$filter(pl$col("uid")$is_not_null() & pl$col(rule$date)$is_not_null() & in_where(rule$where))$
    group_by("uid")$agg(pl$col(rule$date)$min()$alias(".first"))
}

# How the changes of a source of changes with `where` follow its other rows,
# from all the rows of its keyed stage `rows`: the other rows with a `uid` and
# a date, those of them without an end that a later change of their `uid`
# follows, and the first changes of a `uid` after its other rows, the changes
# on its first date of a change that has an other row dated before it, by
# whether their `from` is a `to` of its other rows on their latest date before
# that change, differs from every such `to` or is null.
followed_facts <- function(rows, rule, label) {
  date <- rule$date
  dated <- pl$col("uid")$is_not_null() & pl$col(date)$is_not_null()
  changes <- rows$filter(dated & in_where(rule$where))
  others <- rows$filter(dated & !in_where(rule$where))
  first <- first_changes(rows, rule)
  last_change <- changes$group_by("uid")$agg(pl$col(date)$max()$alias(".last"))
  open <- collect_list(others$join(last_change, on = "uid", how = "left")$select(
    pl$len()$alias("rows"),
    (pl$col(rule$end)$is_null() & pl$col(".last")$gt(pl$col(date))$fill_null(FALSE))$sum()$alias("followed")
  ))
  # The latest date of each `uid`'s other rows before its first change, and
  # the `to` values of its other rows on that date.
  latest <- others$join(first, on = "uid", how = "inner")$filter(pl$col(date)$lt(pl$col(".first")))$
    group_by("uid")$agg(pl$col(date)$max()$alias(".latest"))
  continued <- others$select("uid", pl$col(date)$alias(".latest"), pl$col(rule$to)$alias(rule$from))$
    drop_nulls()$unique()$with_columns(pl$lit(TRUE)$alias(".continues"))
  starts <- changes$join(first, on = "uid", how = "inner")$filter(pl$col(date)$eq(pl$col(".first")))$
    join(latest, on = "uid", how = "inner")$
    select("uid", ".latest", rule$from)$
    join(continued, on = c("uid", ".latest", rule$from), how = "left")
  n <- collect_list(starts$select(
    pl$len()$alias("first"),
    pl$col(rule$from)$is_null()$sum()$alias("without"),
    pl$col(".continues")$fill_null(FALSE)$sum()$alias("continues")
  ))
  data.frame(
    fact = label(c(
      sprintf("other rows with a `uid` and a `%s`", date),
      sprintf("of them, without a `%s` and followed by a later change of their `uid`", rule$end),
      sprintf("first changes of a `uid` after its other rows: the changes on its first `%s` of a change", date),
      sprintf("of them, `%s` is a `%s` of the `uid`'s other rows on their latest `%s` before the change",
              rule$from, rule$to, date),
      sprintf("of them, `%s` differs from every such `%s`", rule$from, rule$to),
      sprintf("of them, without a `%s`", rule$from)
    )),
    value = number(c(open$rows, open$followed, n$first, n$continues, n$first - n$without - n$continues,
                     n$without))
  )
}

# The released windows of a source of intervals `s` (`intervals` in
# `proc/spec.R`) in its keyed stage, kept as released: with `where`, the rows
# it selects, which the check and the facts cover alone, and which the facts
# count first. No `start` or `end` is after the release's `as_of`. The facts
# count the rows with a `uid`, the rows without a `start`, an `end`, both, or
# a `value`, the rows that end before their start, of them those that end the
# day before, and those that end on their start; among the rows with a `uid`
# and a `start`, the rows that share both with another row and the pairs with
# two or more rows; and the pairs of consecutive windows of one `uid`, in the
# order of `start`, `end` (an open end last) and `value`, by whether the first
# is open or the next starts on the day after its end, on its end, before it
# or later. When the source's `changes` declare `close`, the first change of a
# `uid` ends its open windows: an `end` after `as_of` is then allowed on a row
# with a `uid` and a `start`, where it is the day before the first change of
# the `uid`, recomputed here, and the facts also count
# the rows with that end, those of them after `as_of`, their `uid`s and the
# `uid`s with two or more.
check_intervals <- function(s, root) {
  rule <- s$intervals
  start <- rule$start
  end <- rule$end
  value <- rule$value
  where <- rule$where
  path <- spec$stage_path(s, "keyed")
  rows <- pl$scan_parquet(file.path(root, path))
  closes <- isTRUE(s$changes$close)
  check <- sprintf("no `%s` or `%s` is after %s, the `as_of` of the release", start, end, rule$as_of)
  if (closes) {
    check <- sprintf(paste("%s, but the `%s` of a row with a `uid` and a `%s`, the day before the first change",
                           "of its `uid`"), check, end, start)
  }
  if (length(where)) check <- sprintf("%s, among the rows whose %s", check, where_text(where))
  needed <- c("uid", start, end, value, names(where))
  if (closes) needed <- c(needed, s$changes$date, names(s$changes$where))
  missing <- missing_checks(path, check, unique(needed), names(rows$collect_schema()))
  if (!is.null(missing)) return(list(checks = missing, facts = NULL))
  frame <- rows$filter(in_where(where))
  first <- pl$col(start)
  last <- pl$col(end)
  as_of <- pl$lit(as.Date(rule$as_of))
  # With `close`, the end that the first change of its `uid` gives a row with a
  # `uid` and a start, recomputed from the changes. A change's own end is never
  # that day, which is before its date.
  closed <- pl$lit(FALSE)
  if (closes) {
    open <- pl$col("uid")$is_not_null() & first$is_not_null()
    frame <- frame$join(first_changes(rows, s$changes), on = "uid", how = "left")$
      with_columns(pl$when(open)$then(pl$col(".first")$dt$offset_by("-1d"))$alias(".closing"))
    closed <- last$eq(pl$col(".closing"))$fill_null(FALSE)
  }
  before <- last$lt(first)$fill_null(FALSE)
  totals <- collect_list(frame$select(
    pl$len()$alias("rows"),
    (first$gt(as_of)$fill_null(FALSE) | (last$gt(as_of)$fill_null(FALSE) & !closed))$sum()$alias("late"),
    closed$sum()$alias("closed"),
    (closed & last$gt(as_of))$sum()$alias("closed_late"),
    pl$col("uid")$is_not_null()$sum()$alias("uid"),
    first$is_null()$sum()$alias("no_start"),
    last$is_null()$sum()$alias("no_end"),
    (first$is_null() & last$is_null())$sum()$alias("neither"),
    pl$col(value)$is_null()$sum()$alias("no_value"),
    before$sum()$alias("before"),
    (before & last$dt$offset_by("1d")$eq(first))$sum()$alias("day_before"),
    last$eq(first)$fill_null(FALSE)$sum()$alias("same_day")
  ))
  checks <- checks_of(path, check, totals$rows, totals$late)

  dated <- frame$filter(pl$col("uid")$is_not_null() & first$is_not_null())
  shared <- collect_list(dated$group_by("uid", start)$agg(pl$len()$alias("n"))$
    filter(pl$col("n")$gt(1L))$select(pl$len()$alias("pairs"), pl$col("n")$sum()$alias("rows")))
  # Each window of a `uid` beside the start of the next.
  following <- dated$select("uid", start, end, value)$
    sort("uid", start, end, value, nulls_last = TRUE)$
    with_columns(first$shift(-1L)$over("uid")$alias(".next"))$
    filter(pl$col(".next")$is_not_null())
  day_after <- last$dt$offset_by("1d")
  meets <- collect_list(following$select(
    pl$len()$alias("pairs"),
    last$is_null()$sum()$alias("open"),
    pl$col(".next")$eq(day_after)$fill_null(FALSE)$sum()$alias("next_day"),
    pl$col(".next")$eq(last)$fill_null(FALSE)$sum()$alias("end_day"),
    pl$col(".next")$lt(last)$fill_null(FALSE)$sum()$alias("overlap"),
    pl$col(".next")$gt(day_after)$fill_null(FALSE)$sum()$alias("gap")
  ))
  label <- function(text) sprintf("`%s`: %s", s$name, text)
  facts <- data.frame(
    fact = label(c(
      "rows with a `uid`",
      sprintf("rows without a `%s`", start),
      sprintf("rows without a `%s`: open windows", end),
      sprintf("rows with neither a `%s` nor a `%s`", start, end),
      sprintf("rows without a `%s`", value),
      sprintf("rows whose `%s` is before their `%s`", end, start),
      sprintf("of them, `%s` is the day before `%s`", end, start),
      sprintf("rows whose `%s` is their `%s`", end, start),
      sprintf("rows with a `uid` that share their `uid` and `%s` with another row", start),
      sprintf("pairs of `uid` and `%s` with two or more rows", start),
      sprintf("pairs of consecutive windows of one `uid`, by `%s`", start),
      sprintf("of them, the first has no `%s`", end),
      sprintf("of them, the next starts on the day after the first's `%s`", end),
      sprintf("of them, the next starts on the first's `%s`", end),
      sprintf("of them, the next starts before the first's `%s`", end),
      sprintf("of them, the next starts later than the day after the first's `%s`", end)
    )),
    value = number(c(totals$uid, totals$no_start, totals$no_end, totals$neither, totals$no_value,
                     totals$before, totals$day_before, totals$same_day, shared$rows, shared$pairs,
                     meets$pairs, meets$open, meets$next_day, meets$end_day, meets$overlap, meets$gap))
  )
  if (length(where)) {
    facts <- rbind(data.frame(fact = label(sprintf("rows whose %s: the windows", where_text(where))),
                              value = number(totals$rows)), facts)
  }
  if (closes) {
    officers <- collect_list(frame$filter(closed)$group_by("uid")$agg(pl$len()$alias("n"))$
      select(pl$len()$alias("uids"), pl$col("n")$gt(1L)$sum()$alias("several")))
    facts <- rbind(facts, data.frame(
      fact = label(c(
        sprintf("rows whose `%s` is the day before the first change of their `uid`: windows the change closes",
                end),
        sprintf("of them, `%s` is after %s, the `as_of`", end, rule$as_of),
        "`uid`s with a window that their first change closes",
        "of them, with two or more such windows"
      )),
      value = number(c(totals$closed, totals$closed_late, officers$uids, officers$several))
    ))
  }
  list(checks = checks, facts = facts)
}

# ---------------------------------------------------------------------------
# Tied candidates.
# ---------------------------------------------------------------------------

# The tied candidates of `entry`: their unique key, no nulls, each (`uid`,
# `dt`) pair an `ambiguous_assignment` row of an event table at
# `event_paths`, and each `aid` an eligible shift of the row's `uid` in the
# shift stage `ctx$shifts`, whose linkage window contains `dt`. The generic
# checks of `check_table()` cover the formats and the officer lookup.
check_tie <- function(entry, ctx, event_paths) {
  path <- entry$path
  root <- ctx$root
  key <- entry$unique
  generic <- check_table(entry, ctx)
  frame <- pl$scan_parquet(file.path(root, path))
  columns <- names(frame$collect_schema())
  ambiguous <- match_statuses[["ambiguous"]]
  checks <- c(
    sprintf("%s are never null", and_list(sprintf("`%s`", key))),
    sprintf("every (`uid`, `dt`) pair is the `uid` and `dt` of an %s row in an event table", ambiguous),
    sprintf(paste("every `aid` is an eligible shift in %s with the row's `uid`, and `dt` is inside",
                  "its linkage window (%s)"), ctx$shifts$path, window_text())
  )
  missing <- missing_checks(path, checks, key, columns)
  if (!is.null(missing)) return(list(checks = rbind(generic$checks, missing), facts = generic$facts))
  n <- collect_list(frame$select(
    pl$len()$alias("rows"),
    pl$any_horizontal(!!!lapply(key, function(column) pl$col(column)$is_null()))$sum()$alias("null"),
    pl$struct("uid", "dt")$n_unique()$alias("pairs")
  ))
  tied <- pl$concat(!!!lapply(unname(event_paths), function(event) {
    pl$scan_parquet(file.path(root, event))$
      filter(pl$col("aid_match_status")$eq(ambiguous))$
      select("uid", "dt")
  }))$unique()
  orphan <- count_rows(frame$select("uid", "dt")$unique()$join(tied, on = c("uid", "dt"), how = "anti"))
  eligible <- eligible_shifts(file.path(root, ctx$shifts$path))$select(
    "aid", pl$col("uid")$alias(".shift_uid"), pl$col("dt_start")$alias(".shift_start"),
    pl$col("dt_end")$alias(".shift_end")
  )
  shifted <- collect_list(frame$join(eligible, on = "aid", how = "left")$select(
    (pl$col(".shift_uid")$is_null() | pl$col("uid")$ne_missing(pl$col(".shift_uid")) |
       outside_window()$fill_null(TRUE))$sum()$alias("n")
  ))$n
  list(
    checks = rbind(generic$checks, data.frame(
      table = path, check = checks, checked = c(n$rows, n$pairs, n$rows),
      failed = c(n$null, orphan, shifted)
    )),
    facts = generic$facts
  )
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

# The badge history of `entry`: its values, its `overlap` flag, and its rows
# against the keyed stages of the badge roster source and the observed
# evidence. The generic checks of `check_table()` cover `uid` and the unique
# key. Facts count its rows by source and the roster rows left out.
check_badge <- function(entry, ctx, sources) {
  path <- entry$path
  root <- ctx$root
  roster <- Filter(spec$badge_roster, sources)[[1L]]
  observed <- Filter(function(s) identical(s$badge_evidence$kind, "observed"), sources)
  observed_names <- vapply(observed, function(s) s$name, character(1))
  precedence <- roster$badge_evidence$precedence
  generic <- check_table(entry, ctx)
  frame <- pl$scan_parquet(file.path(root, path))
  columns <- names(frame$collect_schema())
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
  missing <- missing_checks(path, checks, badge$columns, columns)
  if (!is.null(missing)) {
    return(list(checks = rbind(generic$checks, missing), facts = generic$facts, badge = NULL))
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

# A badge consumer: the star + date rule rerun from its raw stage, on the
# outcome of all the name-key candidates, as the fallback comes before ruling
# out later hires, against the `badge_date` rows of its keyed stage, and its
# precision on the rows resolved by name against the declared `floor`. The keyed stage of a
# distinct source merges the rows of one `uid` that agree outside
# `uid_reason` and `keyed_vary` (`proc/repeats.R`). Copies that the rule
# resolves become one `badge_date` row, and a copy that the name key resolves
# makes the merged row `repeats$aliases_reason`.
check_consumer <- function(s, root, officer_path, badge_path, sources) {
  dates <- s$badge_consumer$dates
  floor <- s$badge_consumer$floor
  keyed_path <- spec$stage_path(s, "keyed")
  raw_path <- file.path(root, spec$stage_path(s, "raw"))
  assessed <- uid$badge_outcomes(raw_path, s$on, dates, file.path(root, badge_path),
                                 file.path(root, officer_path), partition = s$partition)
  n <- badge$tally(assessed)

  # The rows the rule resolves, by their source columns outside the names
  # and their uid, with the `uid_reason` they carry: a multiset against the
  # keyed stage's `badge_date` rows. In a distinct source, whose keyed stage
  # merges copies that agree outside `keyed_vary`, each set of copies is one
  # row, `badge_date`, or `repeats$aliases_reason` where a row resolved by
  # name shares its columns and uid.
  keyed <- pl$scan_parquet(file.path(root, keyed_path))
  merged <- s$distinct
  shared <- c(setdiff(intersect(names(pl$scan_parquet(raw_path)$collect_schema()),
                                names(keyed$collect_schema())), if (merged) s$keyed_vary), "uid")
  ruled <- assessed$
    filter(pl$col("uid_status")$ne("resolved") & pl$col(".badge_outcome")$eq("resolved"))$
    with_columns(pl$col(".badge_uid")$alias("uid"))$
    select(!!!shared)
  actual <- keyed$filter(pl$col("uid_reason")$eq("badge_date"))
  if (merged) {
    # The rows that the join resolves otherwise: by name, or by ruling out
    # later hires or the key without the birth year, which apply only where
    # the rule above does not resolve.
    named <- uid$join(raw_path, s$on, validate = FALSE, officer_path = file.path(root, officer_path),
                      badge_path = file.path(root, badge_path), badge_dates = dates,
                      partition = s$partition, appointed_by = spec$appointed_by_of(s, sources, root),
                      yob_fallback = s$yob_fallback)$
      filter(pl$col("uid")$is_not_null() & pl$col("uid_reason")$ne("badge_date"))$select(!!!shared)$unique()$
      with_columns(pl$lit(TRUE)$alias(".named"))
    ruled <- ruled$unique()
    expected <- ruled$join(named, on = shared, how = "left", nulls_equal = TRUE)$
      select(!!!shared, pl$when(pl$col(".named"))$then(pl$lit(repeats$aliases_reason))$
               otherwise(pl$lit("badge_date"))$alias("uid_reason"))
    actual <- pl$concat(actual, keyed$filter(pl$col("uid_reason")$eq(repeats$aliases_reason))$
                          join(ruled, on = shared, how = "semi", nulls_equal = TRUE))
  } else {
    expected <- ruled$with_columns(pl$lit("badge_date")$alias("uid_reason"))
  }
  mismatch <- collect_list(pl$concat(
    expected$with_columns(pl$lit(1L)$alias(".side")),
    actual$select(!!!shared, "uid_reason", pl$lit(-1L)$alias(".side")),
    how = "vertical"
  )$group_by(!!!shared, "uid_reason")$agg(pl$col(".side")$sum())$
    select(pl$col(".side")$abs()$sum()$alias("n")))$n
  keyed_rows <- count_rows(keyed)
  # Disagreements beyond the share that the floor allows.
  allowed <- base::floor(n[["one"]] * (1 - floor) + 1e-9)
  excess <- max(0, n[["one"]] - n[["agree"]] - allowed)
  share <- sprintf("%g%%", 100 * floor)
  checks <- data.frame(
    table = keyed_path,
    check = c(
      paste0("`uid_reason` is `badge_date` exactly on the rows that the star + date rule resolves ",
             "from the raw stage, with its `uid`",
             if (merged) paste0(", and `", repeats$aliases_reason, "` where the keyed stage merges ",
                                "such a row with a row resolved by name")),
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

# A source that declares `appointed_by` rules out later hires on the keys of
# its UID join without the appointment date and year (`uid$join()`). Every
# row of its last stage with `uid_reason` `uid$later_hires_reason` must be
# dated on or after the first appointment date of its `uid`, the earliest
# appointment date of the aliases of the `uid` in the officer lookup. The
# facts count the rows that join on such a key, those that resolve by the
# rule, and those whose `uid` was first appointed after their date: the rule
# leaves a row the outcome of all its candidates when it rules them all out.
check_later_hires <- function(s, root, officer_path, sources) {
  written <- spec$stages(s)
  path <- spec$stage_path(s, written[[length(written)]])
  frame <- pl$scan_parquet(file.path(root, path))
  dating <- spec$appointed_by_of(s, sources, root)
  dated <- if (is.list(dating)) {
    frame$join(pl$scan_parquet(dating$path)$select(!!!dating$by, pl$col(dating$column)$cast(pl$Date)$alias(".date")),
               on = dating$by, how = "left")
  } else {
    frame$with_columns(pl$col(dating)$cast(pl$Date)$alias(".date"))
  }
  first <- pl$scan_parquet(file.path(root, officer_path))$
    filter(pl$col("uid")$is_not_null())$
    group_by("uid")$
    agg(pl$col("appointed")$min()$alias(".first"))
  unkeyed <- function(key) !any(c("appointed", "appointed_year") %in% key)
  keys <- if (identical(s$key, "asof")) list(s$by) else if (is.list(s$on)) s$on else list(s$on)
  exposed <- if (is.null(s$partition)) pl$lit(TRUE) else {
    in_set(s$partition, names(keys)[vapply(keys, unkeyed, logical(1))])
  }
  ruled <- pl$col("uid_reason")$eq(uid$later_hires_reason)$fill_null(FALSE)
  early <- pl$col(".date")$lt(pl$col(".first"))$fill_null(FALSE)
  n <- collect_list(dated$join(first, on = "uid", how = "left")$select(
    (if (is.null(s$partition)) pl$len() else exposed$sum())$alias("exposed"),
    ruled$sum()$alias("ruled"),
    (ruled & (pl$col(".date")$is_null() | early))$sum()$alias("bad"),
    (exposed & pl$col("uid")$is_not_null() & early)$sum()$alias("early")
  ))
  date_text <- if (is.list(dating)) {
    sprintf("the `%s` of its record in `%s`", dating$column, s$appointed_by$source)
  } else {
    sprintf("`%s`", dating)
  }
  checks <- checks_of(path, sprintf(paste("every row with `uid_reason` `%s` is dated, by %s, on or after the",
                                          "first appointment date of its `uid` in %s"),
                                    uid$later_hires_reason, date_text, officer_path),
                      n$ruled, n$bad)
  label <- function(text) sprintf("`%s`: %s", s$name, text)
  facts <- data.frame(
    fact = label(c(
      sprintf("rows that join on a key without the appointment date and year, dated by %s", date_text),
      sprintf("resolved by ruling out later hires (`%s`)", uid$later_hires_reason),
      "rows with a `uid` first appointed after their date"
    )),
    value = number(c(n$exposed, n$ruled, n$early))
  )
  list(checks = checks, facts = facts)
}

# A source that declares `yob_fallback` joins the rows that its key finds no
# alias for again without the birth year (`uid$join()`). Every row of its last
# stage with `uid_reason` `uid$birth_year_reason` must have the appointment
# date of an alias of its `uid` in the officer lookup. The facts count the
# rows that resolve so and their officers.
check_birth_year <- function(s, root, officer_path) {
  written <- spec$stages(s)
  path <- spec$stage_path(s, written[[length(written)]])
  aliases <- pl$scan_parquet(file.path(root, officer_path))$
    filter(pl$col("uid")$is_not_null() & pl$col("appointed")$is_not_null())$
    select("uid", "appointed")$unique()$
    with_columns(pl$lit(TRUE)$alias(".alias"))
  fallen <- pl$scan_parquet(file.path(root, path))$
    filter(pl$col("uid_reason")$eq(uid$birth_year_reason)$fill_null(FALSE))
  n <- collect_list(fallen$join(aliases, on = c("uid", "appointed"), how = "left")$select(
    pl$len()$alias("rows"),
    pl$col(".alias")$is_null()$sum()$alias("bad"),
    pl$col("uid")$n_unique()$alias("officers")
  ))
  checks <- checks_of(path, sprintf(paste("every row with `uid_reason` `%s` has the appointment date of an alias",
                                          "of its `uid` in %s"), uid$birth_year_reason, officer_path),
                      n$rows, n$bad)
  label <- function(text) sprintf("`%s`: %s", s$name, text)
  facts <- data.frame(
    fact = label(c(sprintf("rows resolved without the birth year (`%s`)", uid$birth_year_reason),
                   "officers of those rows")),
    value = number(c(n$rows, n$officers))
  )
  list(checks = checks, facts = facts)
}

# The officer crosswalk at `entry$path` (`proc/member.R`), its private copy
# with names at `named$path`, and the rows of the sources declared with
# `members` that it resolves. The checks: the crosswalk's values; each named
# member ID meets the rule of its source, and only the beat names one at low
# confidence, on fewer than `member$low_days` stop-days; each inferred member
# ID has a row as the first or second officer; the member IDs are those of
# the sources' raw stages; each exact member ID's resolved rows have its
# `uid`; no row of a source's last stage is left `uid$anonymized_reason`, and
# each row with a crosswalk reason has the crosswalk's `uid` and reason for
# its member ID; and the private copy has the crosswalk's rows and the
# aliases of their UIDs in the officer lookup. The facts count the member IDs
# by source, the UIDs named by two or more, the beat check, the coverage of
# the first-officer rows, the arrest check and the rows before the officer's
# first appointment.
check_members <- function(entry, named, ctx, sources, officer_path) {
  root <- ctx$root
  path <- entry$path
  crosswalk <- pl$scan_parquet(file.path(root, path))
  specs <- spec$member_sources(sources)
  last <- function(s) spec$stage_path(s, utils::tail(spec$stages(s), 1L))
  rule_frame <- data.frame(source = names(member$rules),
                           n = vapply(member$rules, function(r) r[["n"]], 0),
                           share = vapply(member$rules, function(r) r[["share"]], 0) / 100,
                           margin = vapply(member$rules, function(r) r[["margin"]], 0) / 100)
  rules <- pl$DataFrame(!!!as.list(rule_frame))$lazy()
  tolerance <- 1e-9
  source <- pl$col("source")
  confidence <- pl$col("confidence")
  inferred <- source$is_in(pl$lit(names(member$rules))$implode())$fill_null(FALSE)
  values <- collect_list(crosswalk$join(rules, on = "source", how = "left")$select(
    pl$len()$alias("rows"),
    inferred$sum()$alias("inferred"),
    ((source$is_not_null() & !source$is_in(pl$lit(member$methods)$implode())) |
       pl$col("uid")$is_not_null()$ne(source$is_not_null()))$fill_null(TRUE)$sum()$alias("source"),
    (!pl$when(source$is_null())$then(confidence$is_null())$
       when(source$eq("exact"))$then(confidence$eq("exact"))$
       when(source$eq("beat"))$then(confidence$is_in(pl$lit(c("high", "low"))$implode()))$
       otherwise(confidence$eq("high"))$fill_null(FALSE))$sum()$alias("confidence"),
    (inferred & !(pl$col("evidence_n")$ge(pl$col("n")) &
                    pl$col("evidence_share")$ge(pl$col("share") - tolerance) &
                    (pl$col("evidence_share") - pl$col("runner_up_share"))$ge(pl$col("margin") - tolerance))$
       fill_null(FALSE))$sum()$alias("rule"),
    (confidence$eq("low") & !(source$eq("beat") & pl$col("evidence_n")$lt(member$low_days)))$fill_null(FALSE)$
      sum()$alias("low"),
    (inferred & (pl$col("stops_as_first_officer") + pl$col("stops_as_second_officer"))$eq(0L))$sum()$
      alias("roles")
  ))

  # The member IDs of the sources' raw stages.
  ids <- pl$concat(!!!unlist(lapply(specs, function(s) {
    raw <- pl$scan_parquet(file.path(root, spec$stage_path(s, "raw")))
    lapply(c(s$members$column, s$members$others), function(column) raw$select(pl$col(column)$alias("member_id")))
  }), recursive = FALSE), how = "vertical")$drop_nulls()$unique()
  listed <- crosswalk$select("member_id")
  unlisted <- count_rows(ids$join(listed, on = "member_id", how = "anti"))
  extra <- count_rows(listed$join(ids, on = "member_id", how = "anti"))

  # The exact member IDs against the resolved rows of the keyed stages.
  exact <- crosswalk$filter(source$eq("exact"))$select("member_id", pl$col("uid")$alias(".exact_uid"))
  keyed <- Filter(function(s) identical(s$key, "regular"), specs)
  exact_bad <- sum(vapply(keyed, function(s) {
    count_rows(pl$scan_parquet(file.path(root, spec$stage_path(s, "keyed")))$
      filter(pl$col("uid")$is_not_null())$
      select(pl$col(s$members$column)$alias("member_id"), "uid")$
      join(exact, on = "member_id")$filter(pl$col("uid")$ne(pl$col(".exact_uid"))))
  }, 0))
  exact_rows <- sum(vapply(keyed, function(s) {
    count_rows(pl$scan_parquet(file.path(root, spec$stage_path(s, "keyed")))$
      filter(pl$col("uid")$is_not_null())$
      select(pl$col(s$members$column)$alias("member_id"))$join(exact, on = "member_id", how = "semi"))
  }, 0))

  # The rows the crosswalk resolves, in each source's last stage.
  expected <- crosswalk$select("member_id", pl$col("uid")$alias(".member_uid"),
                               uid$member_reason()$alias(".member_reason"))
  reasons <- unname(uid$member_reasons)
  stage_rows <- lapply(specs, function(s) {
    pl$scan_parquet(file.path(root, last(s)))$select(
      pl$col(s$members$column)$alias("member_id"), "role", "dt", "uid", "uid_reason",
      pl$lit(s$name)$alias(".source")
    )
  })
  resolved <- pl$concat(!!!stage_rows, how = "vertical")
  through <- collect_list(resolved$join(expected, on = "member_id", how = "left")$select(
    pl$col("uid_reason")$eq(uid$anonymized_reason)$fill_null(FALSE)$sum()$alias("pending"),
    in_set("uid_reason", reasons)$sum()$alias("rows"),
    (in_set("uid_reason", reasons) & (pl$col("uid")$ne_missing(pl$col(".member_uid")) |
                                        pl$col("uid_reason")$ne_missing(
                                          pl$col(".member_reason")$fill_null(uid$member_reasons[["unmatched"]]))))$
      sum()$alias("bad")
  ))
  total_rows <- sum(vapply(specs, function(s) count_rows(pl$scan_parquet(file.path(root, last(s)))), 0))

  # The private copy against the crosswalk and the officer lookup.
  names_path <- named$path
  copy <- pl$scan_parquet(file.path(root, names_path))
  shared <- c("member_id", "uid", "source", "confidence")
  copied <- copy$select(!!!shared)$unique()
  differ <- count_rows(copied$join(crosswalk$select(!!!shared), on = shared, how = "anti", nulls_equal = TRUE)) +
    count_rows(crosswalk$select(!!!shared)$join(copied, on = shared, how = "anti", nulls_equal = TRUE))
  key <- officer$key()
  aliases <- pl$scan_parquet(file.path(root, officer_path))$filter(pl$col("uid")$is_not_null())$
    select("uid", !!!key)
  copy_n <- collect_list(copy$select(pl$len()$alias("rows"), pl$col("uid")$is_not_null()$sum()$alias("named")))
  strays <- count_rows(copy$filter(pl$col("uid")$is_not_null())$select("uid", !!!key)$
                         join(aliases, on = c("uid", key), how = "anti", nulls_equal = TRUE)) +
    count_rows(crosswalk$filter(pl$col("uid")$is_not_null())$select("member_id", "uid")$
                 join(aliases, on = "uid")$select("member_id", "uid", !!!key)$
                 join(copy$select("member_id", "uid", !!!key), on = c("member_id", "uid", key), how = "anti",
                      nulls_equal = TRUE))

  checks <- rbind(
    checks_of(path, c(
      sprintf("`source` is null or one of %s, and `uid` is non-null exactly when `source` is",
              and_list(sprintf("`%s`", member$methods), "or")),
      "`confidence` is `exact` for the exact source, `high` or `low` for the beat, `high` otherwise, null without a source",
      sprintf("every inferred member ID meets its source's rule (%s)",
              and_list(sprintf("%s: %d, %d%%, %d%%", names(member$rules),
                               vapply(member$rules, function(r) r[["n"]], 0L),
                               vapply(member$rules, function(r) r[["share"]], 0L),
                               vapply(member$rules, function(r) r[["margin"]], 0L)))),
      sprintf("`confidence` is `low` only for the beat source on fewer than %d stop-days", member$low_days),
      "every inferred member ID has a row as the first or second officer",
      "every member ID of the raw stages of the sources with `members` is a row",
      "every row is a member ID of the raw stages of the sources with `members`"
    ), c(values$rows, values$rows, values$inferred, values$rows, values$inferred, count_rows(ids), values$rows),
    c(values$source, values$confidence, values$rule, values$low, values$roles, unlisted, extra)),
    checks_of(paste(and_list(vapply(keyed, function(s) spec$stage_path(s, "keyed"), "")), "and", path),
              "every resolved keyed row of an exact member ID has the member ID's `uid`", exact_rows, exact_bad),
    checks_of(paste(and_list(vapply(specs, last, "")), "and", path), c(
      sprintf("no row keeps `uid_reason` `%s`", uid$anonymized_reason),
      "every row with a crosswalk `uid_reason` has the crosswalk's `uid` and reason for its member ID"
    ), c(total_rows, through$rows), c(through$pending, through$bad)),
    checks_of(names_path, c(
      sprintf("the rows' %s are those of %s", and_list(sprintf("`%s`", shared)), path),
      sprintf("each named row is an alias of its `uid` in %s, and each alias of a crosswalk `uid` is a row",
              officer_path)
    ), c(copy_n$rows, copy_n$named), c(differ, strays))
  )

  # Facts.
  label <- function(text) sprintf("`%s`: %s", basename(path), text)
  by_source <- as.data.frame(crosswalk$with_columns(
    pl$when(source$is_null())$then(pl$lit("unmatched"))$otherwise(source)$alias("source"),
    (pl$col("stops_as_first_officer") + pl$col("stops_as_second_officer") + pl$col("stops_as_supervisor"))$
      alias(".stops")
  )$group_by("source", "confidence")$agg(pl$len()$alias("ids"), pl$col(".stops")$sum()$alias("stops"))$
    sort("source", "confidence", nulls_last = TRUE)$collect())
  kinds <- collect_list(crosswalk$filter(source$is_null())$select(
    (pl$col("stops_as_first_officer") + pl$col("stops_as_second_officer"))$gt(0L)$sum()$alias("roles"),
    ((pl$col("stops_as_first_officer") + pl$col("stops_as_second_officer"))$eq(0L) &
       pl$col("stops_as_supervisor")$gt(0L))$sum()$alias("supervisor"),
    (pl$col("stops_as_first_officer") + pl$col("stops_as_second_officer") + pl$col("stops_as_supervisor"))$
      eq(0L)$sum()$alias("others"),
    pl$col("beat_check")$eq("disagreed")$fill_null(FALSE)$sum()$alias("disagreed")
  ))
  shared_uids <- count_rows(crosswalk$filter(pl$col("uid")$is_not_null())$group_by("uid")$agg(pl$len()$alias("n"))$
                              filter(pl$col("n")$gt(1L)))
  checked <- as.data.frame(crosswalk$filter(pl$col("beat_check")$is_not_null())$group_by("source", "beat_check")$
                             agg(pl$len()$alias("n"))$sort("source", "beat_check")$collect())

  # Coverage of the first-officer rows: the share with a `uid`, and without
  # the low tier.
  after <- pl$lit(member$named_until)
  first <- resolved$filter(pl$col("role")$eq("first"))$with_columns(
    pl$col("dt")$dt$year()$alias(".year"),
    pl$col("dt")$cast(pl$Date)$gt(after)$alias(".after"),
    pl$col("uid")$is_not_null()$alias(".named"),
    (pl$col("uid")$is_not_null() & pl$col("uid_reason")$ne_missing(uid$member_reasons[["beat_low"]]))$alias(".high")
  )
  share <- function(frame) frame$agg(pl$len()$alias("rows"), pl$col(".named")$sum()$alias("named"),
                                     pl$col(".high")$sum()$alias("high"))
  scopes <- c("all", sprintf("after %s", member$named_until), "year")
  cover <- rbind(
    cbind(scope = scopes[[1L]], as.data.frame(share(first$with_columns(pl$lit(NA_integer_)$cast(pl$Int32)$
                                                                          alias(".year"))$group_by(".source", ".year"))$collect())),
    cbind(scope = scopes[[2L]], as.data.frame(share(first$filter(pl$col(".after"))$
                                                      with_columns(pl$lit(NA_integer_)$cast(pl$Int32)$alias(".year"))$
                                                      group_by(".source", ".year"))$collect())),
    cbind(scope = scopes[[3L]], as.data.frame(share(first$group_by(".source", ".year"))$collect()))
  )
  cover <- cover[order(cover$.source, match(cover$scope, scopes), cover$.year), ]
  cover_label <- ifelse(cover$scope == "year", sprintf("%s %s", cover$.source, cover$.year),
                        sprintf("%s, %s", cover$.source, cover$scope))

  # The arrest check: the rows after `named_until` with a crosswalk `uid` and
  # a cited arrest of the arrest table, whose officers include the `uid`, by
  # source, and for a baseline, with the `uid` of another member ID: the
  # member IDs with a `uid` in order, each with the `uid` of the one half the
  # list further on.
  arrest <- spec$arrest_source(sources)
  arrests <- member$arrest_officers(file.path(root, last(arrest)))
  cited <- pl$concat(!!!lapply(specs, function(s) {
    reference <- s$members$arrest
    where <- spec$reference_where(reference)
    rows <- pl$scan_parquet(file.path(root, last(s)))
    if (!is.null(where)) rows <- rows$filter(in_where(where))
    rows$filter(in_set("role", member$evidence_roles) & in_set("uid_reason", reasons) &
                  pl$col("dt")$cast(pl$Date)$gt(after))$
      select(pl$col(s$members$column)$alias("member_id"), "uid", "uid_reason",
             member$arrest_code(pl$col(spec$reference_column(reference)))$alias("cb"))
  }), how = "vertical")$filter(pl$col("cb")$is_not_null() & pl$col("uid")$is_not_null())$
    join(arrests$select("cb")$unique(), on = "cb", how = "semi")
  order <- crosswalk$filter(pl$col("uid")$is_not_null())$select("member_id", "uid")$sort("member_id")$
    with_row_index(".i")
  size <- count_rows(order)
  shift <- size %/% 2L
  other <- order$select(((pl$col(".i") + shift) %% size)$cast(pl$UInt32)$alias(".i"),
                        pl$col("uid")$alias(".other_uid"))
  baseline <- order$join(other, on = ".i")$select("member_id", ".other_uid")
  hits <- arrests$with_columns(pl$lit(TRUE)$alias(".hit"))
  scored <- cited$join(baseline, on = "member_id", how = "left")$
    join(hits, on = c("cb", "uid"), how = "left")$
    join(hits$rename(uid = ".other_uid", .hit = ".other_hit"), on = c("cb", ".other_uid"), how = "left")
  arrest_facts <- as.data.frame(scored$group_by("uid_reason")$agg(
    pl$len()$alias("rows"), pl$col(".hit")$is_not_null()$sum()$alias("hits")
  )$sort("uid_reason")$collect())
  random <- collect_list(scored$select(pl$len()$alias("rows"), pl$col(".other_hit")$is_not_null()$sum()$alias("hits")))

  # The rows dated before the first appointment of their officer.
  hired <- pl$scan_parquet(file.path(root, officer_path))$filter(pl$col("uid")$is_not_null())$
    group_by("uid")$agg(pl$col("appointed")$min()$alias(".hired"))
  early <- as.data.frame(resolved$filter(in_set("uid_reason", reasons) & pl$col("uid")$is_not_null())$
    join(hired, on = "uid", how = "left")$
    group_by("uid_reason")$agg(
      pl$len()$alias("rows"),
      pl$col("dt")$cast(pl$Date)$lt(pl$col(".hired"))$fill_null(FALSE)$sum()$alias("early"),
      pl$col("member_id")$filter(pl$col("dt")$cast(pl$Date)$lt(pl$col(".hired"))$fill_null(FALSE))$n_unique()$
        alias("ids")
    )$sort("uid_reason")$collect())

  facts <- data.frame(
    fact = c(
      label("member IDs"),
      label(sprintf("member IDs, %s%s", by_source$source,
                    ifelse(is.na(by_source$confidence), "", sprintf(" (%s)", by_source$confidence)))),
      label(sprintf("records of the member IDs, %s%s", by_source$source,
                    ifelse(is.na(by_source$confidence), "", sprintf(" (%s)", by_source$confidence)))),
      label("unmatched member IDs with a first- or second-officer row"),
      label("unmatched member IDs only in the supervisor role"),
      label("unmatched member IDs in no role (creators and modifiers alone)"),
      label("unmatched member IDs whose earlier name the beat check removed"),
      label("UIDs named by two or more member IDs"),
      label(sprintf("beat check of the %s member IDs: %s", checked$source, checked$beat_check)),
      label(sprintf("first-officer rows with a `uid`, %s", cover_label)),
      label(sprintf("first-officer rows with a `uid` without the low tier, %s", cover_label)),
      label(sprintf("arrest check after %s, `%s`: rows whose cited arrest names their `uid`",
                    member$named_until, arrest_facts$uid_reason)),
      label(sprintf("arrest check after %s, baseline (another member ID's `uid`)", member$named_until)),
      label(sprintf("`%s` rows dated before their officer's first appointment (member IDs)", early$uid_reason))
    ),
    value = c(
      number(values$rows), number(by_source$ids), number(by_source$stops),
      number(c(kinds$roles, kinds$supervisor, kinds$others, kinds$disagreed, shared_uids)),
      number(checked$n),
      sprintf("%s of %s (%s)", number(cover$named), number(cover$rows), mapply(percent, cover$named, cover$rows)),
      sprintf("%s of %s (%s)", number(cover$high), number(cover$rows), mapply(percent, cover$high, cover$rows)),
      sprintf("%s of %s (%s)", number(arrest_facts$hits), number(arrest_facts$rows),
              mapply(percent, arrest_facts$hits, arrest_facts$rows)),
      sprintf("%s of %s (%s)", number(random$hits), number(random$rows), percent(random$hits, random$rows)),
      sprintf("%s of %s (%s)", number(early$early), number(early$rows), number(early$ids))
    )
  )
  list(checks = checks, facts = facts)
}

#' Run every check on the files of `spec$files(sources)` under `root`.
#' `removed` has, for each source declared distinct, a vector of its
#' importer's rows (`source`), the rows removed as exact repeats at the `raw`
#' and `keyed` stages, and the rows collapsed as `variants` at the raw stage
#' and as `keyed_variants` at the keyed stage, as `repeats$tally()` returns,
#' and for a source that declares `releases`, the rows its release rule
#' `superseded`, as `releases$tally()` returns. `tallies` has, for each source
#' declared `tally`, the named counts of its importer's `tally()`. Returns the
#' `checks` (one row per check, with the rows checked and the violations, NA
#' for a missing column), the `facts` of each table, the counts of `officers`
#' by supporting sources, the counts of the `officer_table`, the `badge`
#' facts, the facts of the sources that declare `releases`, `changes` and
#' `intervals`, the `tallies` of the sources that declare `tally`, the
#' `later_hires` facts of the sources that declare `appointed_by`, the
#' `birth_year` facts of those that declare `yob_fallback` and the `members`
#' facts of the officer crosswalk.
#' @export
check <- function(sources = spec$sources(), root = ".", removed = list(), tallies = list()) {
  sources <- spec$check_sources(sources)
  for (s in sources) {
    counts <- removed[[s$name]]
    tallied <- c("source", "raw", "variants", if (!is.null(s$releases)) "superseded", "keyed",
                 "keyed_variants")
    if (s$distinct && !all(tallied %in% names(counts))) {
      stop("The rows removed from distinct source ", s$name, " are not given.", call. = FALSE)
    }
    if (s$tally && !is.numeric(tallies[[s$name]])) {
      stop("The counts of source ", s$name, ", which declares `tally`, are not given.", call. = FALSE)
    }
  }
  counted <- Filter(function(s) s$tally, sources)
  tally_facts <- do.call(rbind, lapply(counted, function(s) {
    counts <- tallies[[s$name]]
    data.frame(fact = sprintf("`%s`: %s", s$name, names(counts)), value = number(unname(counts)))
  }))
  files <- spec$files(sources)
  of_table <- function(table) Filter(function(f) identical(f$table, table), files)
  officer <- of_table("officer")[[1L]]
  event_sources <- spec$event_sources(sources)

  # What the checks of every table share: the officer lookup's UIDs, and
  # with an event source the shift stage that event AIDs link to, the UIDs
  # with an eligible shift in it, its eligible AIDs, and the tied candidates.
  ctx <- list(
    root = root,
    officer_uids = pl$scan_parquet(file.path(root, officer$path))$select("uid")$drop_nulls()$unique()
  )
  tie <- NULL
  if (length(event_sources)) {
    path <- spec$stage_path(spec$shift_source(sources), "shift")
    ctx$shifts <- list(path = path, frame = pl$scan_parquet(file.path(root, path))$
      filter(pl$col("aid")$is_not_null())$
      select(
        "aid",
        pl$col("uid")$alias(".shift_uid"),
        pl$col("dt_start")$alias(".shift_start"),
        pl$col("dt_end")$alias(".shift_end"),
        pl$lit(TRUE)$alias(".shift_found")
      ),
      officers = eligible_shifts(file.path(root, path))$select("uid")$unique()$
        with_columns(pl$lit(TRUE)$alias(".shift_officer")),
      eligible = eligible_shifts(file.path(root, path))$select("aid")$
        with_columns(pl$lit(TRUE)$alias(".shift_eligible")))
    tie <- of_table("tie")[[1L]]
    ctx$ties <- list(path = tie$path, frame = pl$scan_parquet(file.path(root, tie$path)))
  }

  checks <- list()
  facts <- list()
  release_facts <- NULL
  change_facts <- NULL
  interval_facts <- NULL
  hire_facts <- NULL
  birth_year_facts <- NULL
  for (s in sources) {
    rows <- numeric()
    distinct <- s$distinct
    for (f in of_table(s$name)) {
      stage <- f$stage
      entry <- c(f, list(
        distinct = distinct && stage != "shift",
        removed = if (distinct && stage %in% c("raw", "keyed")) removed[[s$name]][[stage]],
        vary = if (distinct) { if (stage == "raw") s$vary else s$keyed_vary },
        variants = if (distinct && stage == "raw" && length(s$vary)) {
          removed[[s$name]][["variants"]]
        } else if (distinct && stage == "keyed") {
          removed[[s$name]][["keyed_variants"]]
        }
      ))
      result <- check_table(entry, ctx)
      checks[[length(checks) + 1L]] <- result$checks
      facts[[length(facts) + 1L]] <- result$facts
      rows[entry$path] <- result$facts$rows
    }
    checks[[length(checks) + 1L]] <- check_rows(s, root, rows, removed[[s$name]])
    if (!is.null(s$releases)) {
      released <- check_releases(s, root, removed[[s$name]][["superseded"]])
      checks[[length(checks) + 1L]] <- released$checks
      release_facts <- rbind(release_facts, released$facts)
    }
    if (!is.null(s$changes)) {
      windows <- check_changes(s, root)
      checks[[length(checks) + 1L]] <- windows$checks
      change_facts <- rbind(change_facts, windows$facts)
    }
    if (!is.null(s$intervals)) {
      spans <- check_intervals(s, root)
      checks[[length(checks) + 1L]] <- spans$checks
      interval_facts <- rbind(interval_facts, spans$facts)
    }
    if (!is.null(s$appointed_by)) {
      hires <- check_later_hires(s, root, officer$path, sources)
      checks[[length(checks) + 1L]] <- hires$checks
      hire_facts <- rbind(hire_facts, hires$facts)
    }
    if (s$yob_fallback) {
      fallen <- check_birth_year(s, root, officer$path)
      checks[[length(checks) + 1L]] <- fallen$checks
      birth_year_facts <- rbind(birth_year_facts, fallen$facts)
    }
    if (s$shift) checks[[length(checks) + 1L]] <- check_references(s, root)
    if (length(s$references)) checks[[length(checks) + 1L]] <- check_foreign_keys(s, root, sources)
  }
  if (!is.null(tie)) {
    tied <- check_tie(tie, ctx, vapply(event_sources, function(s) spec$stage_path(s, "event"), ""))
    checks[[length(checks) + 1L]] <- tied$checks
    facts[[length(facts) + 1L]] <- tied$facts
  }
  badge_facts <- NULL
  for (f in of_table("badge")) {
    history <- check_badge(f, ctx, sources)
    checks[[length(checks) + 1L]] <- history$checks
    facts[[length(facts) + 1L]] <- history$facts
    badge_facts <- history$badge
    for (s in Filter(function(s) !is.null(s$badge_consumer), sources)) {
      consumer <- check_consumer(s, root, officer$path, f$path, sources)
      checks[[length(checks) + 1L]] <- consumer$checks
      badge_facts <- rbind(badge_facts, consumer$facts)
    }
  }
  member_facts <- NULL
  for (f in of_table("stop_member")) {
    named <- of_table("stop_member_names")[[1L]]
    for (g in list(f, named)) {
      generic <- check_table(g, ctx)
      checks[[length(checks) + 1L]] <- generic$checks
      facts[[length(facts) + 1L]] <- generic$facts
    }
    crosswalk <- check_members(f, named, ctx, sources, officer$path)
    checks[[length(checks) + 1L]] <- crosswalk$checks
    member_facts <- crosswalk$facts
  }
  table <- check_officer_table(of_table("officer_table")[[1L]], ctx, officer$path, files, sources)
  checks[[length(checks) + 1L]] <- table$checks
  facts[[length(facts) + 1L]] <- table$facts
  lookup <- check_table(officer, ctx)
  checks[[length(checks) + 1L]] <- lookup$checks
  facts[[length(facts) + 1L]] <- lookup$facts
  supported <- check_officer_sources(officer$path, root, sources, spec$officer_labels())
  checks[[length(checks) + 1L]] <- supported$checks
  list(checks = do.call(rbind, checks), facts = do.call(rbind, facts),
       officers = supported$facts, officer_table = table$officer_table, badge = badge_facts,
       releases = release_facts, changes = change_facts, intervals = interval_facts, tallies = tally_facts,
       later_hires = hire_facts, birth_year = birth_year_facts, members = member_facts)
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
    "row identical in every column outside the source's `vary` columns, and that the keyed",
    "stage merged into a row with the same non-null `uid` identical in every column outside",
    "`uid_reason` and the source's `keyed_vary` columns. Those columns keep their value where",
    "the copies agree and are null where they disagree, and `uid_reason` keeps its value where",
    "the copies agree and is `officer_aliases` where they differ.",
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
    if (!is.null(result$officer_table)) c(
      "",
      "## Officer table",
      "",
      "The officer table has one row per issued `uid` of the officer lookup and no names. `appointed`",
      "and `yob` come from the aliases of the `uid` in the lookup, and the columns that a source",
      "declares as `demographics` in `proc/spec.R` from the rows of its raw stage whose alias has the",
      "`uid` in the lookup (`proc/officer_table.R`). Each column keeps the value on which the rows",
      "with a value agree, and is null where they hold two or more values or none. An alias or row",
      "without a value leaves the others' value standing. Where the source of the demographics gives",
      "an officer no value of a column that another source declares in `fill_demographics`, the",
      "column takes that source's value by the same rule, as released, and `<column>_source` names",
      "the source of each value.",
      "",
      "| fact | count |",
      "|---|---:|",
      sprintf("| %s | %s |", result$officer_table$fact, number(result$officer_table$count))
    ),
    if (!is.null(result$later_hires)) c(
      "",
      "## Later hires",
      "",
      "A source that declares `appointed_by` in `proc/spec.R` rules out later hires where its UID join",
      "uses a key without the appointment date and year: a candidate whose officer was first appointed",
      "after the row's date, by the earliest appointment date of the aliases of its `uid`, is left out,",
      "and a row whose remaining candidates have one `uid`, none disputed, resolves to it with",
      "`uid_reason` `later_hires_ruled_out` where it would otherwise be unresolved or resolved to",
      "another officer and the star + date fallback, which comes first, leaves it unresolved",
      "(`proc/uid.R`). A row whose candidates were all appointed after its date keeps",
      "the outcome of all of them, so it can have a `uid` first appointed after its date.",
      "",
      "| fact | value |",
      "|---|---:|",
      sprintf("| %s | %s |", result$later_hires$fact, result$later_hires$value)
    ),
    if (!is.null(result$birth_year)) c(
      "",
      "## Birth year fallback",
      "",
      "A source that declares `yob_fallback` in `proc/spec.R` joins a row whose key of first name, last",
      "name, appointment date and birth year finds no alias, and that the star + date fallback, which",
      "comes first, leaves unresolved, again on the key without the birth year. Where that key's",
      "aliases have one `uid` and none is disputed, the row resolves to it, with `uid_reason`",
      "`birth_year_mismatch` (`proc/uid.R`).",
      "",
      "| fact | value |",
      "|---|---:|",
      sprintf("| %s | %s |", result$birth_year$fact, result$birth_year$value)
    ),
    if (!is.null(result$members)) c(
      "",
      "## Officer crosswalk",
      "",
      "The officer crosswalk (`proc/member.R`) names the officer of each anonymized member ID of the",
      "sources that declare `members` in `proc/spec.R`: by the exact join of the stop cards that",
      "both releases hold, then by the cited arrests, the submitting unit and the submitting beat,",
      "each by its least evidence, share and margin. The beat names a member ID at low confidence on",
      "fewer than four stop-days when none of its cited arrests names that officer. A source's rows",
      "take the crosswalk's `uid` with a `uid_reason` of `member_exact`, `member_arrest`, `member_unit`,",
      "`member_beat`, `member_beat_low` or `member_unmatched`. Records count the distinct records of a",
      "member ID's rows in each role. Coverage counts the first-officer rows of each source. The arrest",
      "check counts the first- and second-officer rows after the last date of the named cards that",
      "cite an arrest of the arrest table with a resolved officer, and those among them whose arrest",
      "names the row's `uid`; the baseline gives each row the `uid` of the member ID half the list",
      "further on. The appointment check counts the rows dated before the earliest appointment date of",
      "the aliases of their `uid`, and the member IDs of those rows.",
      "",
      "| fact | value |",
      "|---|---:|",
      sprintf("| %s | %s |", result$members$fact, result$members$value)
    ),
    if (!is.null(result$releases)) c(
      "",
      "## Releases",
      "",
      "A source that declares `releases` in `proc/spec.R` has one row per record and release in its",
      "raw stage. At the keyed stage its release rule (`proc/releases.R`) keeps one row per record",
      "and `uid`, with the officer columns and the UID columns of the newest release that names the",
      "`uid` and the other columns of the newest release of the record, and one row with a null",
      "`uid` for a record that no release resolves. In the later stages, the release column gives",
      "the release of the columns other than the officer columns.",
      "",
      "| fact | value |",
      "|---|---:|",
      sprintf("| %s | %s |", result$releases$fact, result$releases$value)
    ),
    if (!is.null(result$changes)) c(
      "",
      "## Changes",
      "",
      "A source that declares `changes` in `proc/spec.R` has one row per released change of an",
      "officer's value, from one value to another on one date. Its keyed stage ends the window of",
      "each change with a `uid` on the day before the next later date of a change of that `uid`, so",
      "the next window starts on the day after the end and the changes of one `uid` on one date",
      "share their window, and leaves the officer's last date open (`proc/changes.R`). The previous",
      "date of a change is the latest earlier date of a change of its `uid`. With `where`, the changes",
      "are the rows it selects, the facts count them alone, and the other rows keep their released",
      "end. With `close` as well, the first change of a `uid` closes its other rows with a date and",
      "without an end, which then end the day before it. The first changes of a `uid` after its other",
      "rows are its changes on its first date of a change, when one of its other rows is dated before",
      "it.",
      "",
      "| fact | value |",
      "|---|---:|",
      sprintf("| %s | %s |", result$changes$fact, result$changes$value)
    ),
    if (!is.null(result$intervals)) c(
      "",
      "## Intervals",
      "",
      "A source that declares `intervals` in `proc/spec.R` has one row per released window of an",
      "officer's value, from its first to its last day, kept as released: a window without an end is",
      "open, and a window can end before it starts or share its start with another window of the",
      "same officer. No start or end may be after the `as_of` date of the release, but an end that",
      "the source's `changes` with `close` give an open window, the day before the first change of",
      "its `uid`. The consecutive windows of one `uid` are its windows with a start in the order of",
      "their start, their end, an open end last, and their value. With `where`, the windows are the",
      "rows it selects, and the facts count them alone.",
      "",
      "| fact | value |",
      "|---|---:|",
      sprintf("| %s | %s |", result$intervals$fact, result$intervals$value)
    ),
    if (!is.null(result$tallies)) c(
      "",
      "## Importer counts",
      "",
      "The importer of a source that declares `tally` in `proc/spec.R` counts, by release, the rows",
      "it reads from its files, the rows it leaves out and the values it changes by rule, before any",
      "rule that keeps the newest release of each record (`tally()` in `import/<name>.R`).",
      "",
      "| fact | value |",
      "|---|---:|",
      sprintf("| %s | %s |", result$tallies$fact, result$tallies$value)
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
