'.__module__.'

#' Probable split identities: one officer who holds two UIDs.
#'
#' A UID is issued for an officer profile (first name, last name, appointment
#' date and birth year) or for a CLEAR employee number (`proc/officer.R`). A
#' changed surname or a corrected date therefore gives an officer a second UID
#' that the name key never links. Two signals in the built files point to
#' such pairs of UIDs:
#'
#' - Star: the two UIDs hold one star on overlapping days in the badge
#'   history, an open interval running to its `as_of`. Unrelated officers
#'   hand a star over on a shared day, so the signal also needs the UIDs to
#'   agree on at least three of first name, last name, appointment date and
#'   birth year.
#' - Force: the two UIDs are the officer of one use-of-force report.
#'
#' A field agrees when the sets of its values over the lookup aliases of the
#' two UIDs intersect. Nulls never match. `candidates()` is a function of the
#' built files only, so a pair disappears once it is merged.
#'
#' `review()` writes the candidates to a private review sheet, and
#' `apply_merges()` turns its reviewed `merge` decisions into rows of the UID
#' registry, which the next build reads (`officer$generate_key()`). Neither
#' is a target, and nothing in the build reads the sheet.

box::use(
  polars[as_polars_series, pl],
  proc/officer,
  proc/spec
)

#' The review sheet, the UID registry and the officer lookup, relative to the
#' project root.
#' @export
files <- list(
  sheet = "private/identity-review.csv",
  registry = "private/officer-uid-registry.csv",
  officer = "private/officer.parquet"
)

fields <- c("first_name", "last_name", "appointed", "yob")

#' Values of `signal`: the star signal, the force signal or both.
#' @export
signals <- c("star", "force", "both")

#' Values of `differs`: the one field that differs when three agree, `none`
#' when all four agree and otherwise `several`.
#' @export
differences <- c(fields, "none", "several")

among <- function(column, values) {
  pl$col(column)$is_in(pl$lit(as_polars_series(as.character(values)))$implode())$fill_null(FALSE)
}

# Pairs of UIDs that hold one star on overlapping days, with the distinct
# stars and the largest inclusive overlap in days. Rows without a `uid` are
# left out.
star_pairs <- function(badge_path) {
  day <- function(column) column$cast(pl$Int32)
  held <- pl$scan_parquet(badge_path)$
    filter(pl$col("uid")$is_not_null())$
    select("star", pl$col("uid")$alias("uid_a"), day(pl$col("dt_start"))$alias("start_a"),
           day(pl$coalesce("dt_end", "as_of"))$alias("end_a"))$
    unique()
  held$join(held$rename(uid_a = "uid_b", start_a = "start_b", end_a = "end_b"), on = "star")$
    filter(pl$col("uid_a")$lt(pl$col("uid_b")) & pl$col("start_a")$le(pl$col("end_b")) &
             pl$col("start_b")$le(pl$col("end_a")))$
    group_by("uid_a", "uid_b")$
    agg(
      pl$col("star")$n_unique()$cast(pl$Int32)$alias("stars"),
      (pl$min_horizontal("end_a", "end_b") - pl$max_horizontal("start_a", "start_b") + 1L)$
        max()$cast(pl$Int32)$alias("star_overlap_days")
    )
}

# Pairs of UIDs that are the officer of one use-of-force report, with the
# number of such reports.
force_pairs <- function(force_path) {
  id <- spec$get("force")$id
  officers <- pl$scan_parquet(force_path)$
    filter(pl$col("uid")$is_not_null())$
    select(id, pl$col("uid")$alias("uid_a"))$
    unique()
  officers$join(officers$rename(uid_a = "uid_b"), on = id)$
    filter(pl$col("uid_a")$lt(pl$col("uid_b")))$
    group_by("uid_a", "uid_b")$
    agg(pl$col(id)$n_unique()$cast(pl$Int32)$alias("force_reports"))
}

# Whether the sets of each field's values over the lookup aliases of the two
# UIDs of a pair intersect, in `same_<field>`.
agreement <- function(pairs, officer_path) {
  aliases <- pl$scan_parquet(officer_path)$filter(pl$col("uid")$is_not_null())
  for (field in fields) {
    same <- paste0("same_", field)
    values <- aliases$filter(pl$col(field)$is_not_null())$
      select(pl$col("uid")$alias("uid_a"), field)$
      unique()
    shared <- pairs$select("uid_a", "uid_b")$
      join(values, on = "uid_a")$
      join(values$rename(uid_a = "uid_b"), on = c("uid_b", field))$
      select("uid_a", "uid_b")$
      unique()$
      with_columns(pl$lit(TRUE)$alias(same))
    pairs <- pairs$join(shared, on = c("uid_a", "uid_b"), how = "left")$
      with_columns(pl$col(same)$fill_null(FALSE))
  }
  pairs
}

#' Candidate pairs of UIDs that may be one officer, from the officer lookup,
#' the badge history and the force table. One row per unordered pair of
#' distinct UIDs (`uid_a` before `uid_b`), sorted by them:
#' - `signal`: `star`, `force` or `both`.
#' - `stars`: the distinct stars that both hold on overlapping intervals,
#'   an interval ending at `dt_end` or else `as_of`, and `star_overlap_days`
#'   the largest inclusive overlap in days.
#' - `force_reports`: the reports on which both are the officer.
#' - `same_first_name`, `same_last_name`, `same_appointed` and `same_yob`:
#'   whether the sets of the field's values over the two UIDs' lookup aliases
#'   intersect, nulls never matching. `fields_agree` counts them and
#'   `differs` is one of `differences`.
#' A pair is a candidate when it shares a force report, or a star and at
#' least three fields.
#' @export
candidates <- function(officer_path, badge_path, force_path) {
  counts <- c("stars", "star_overlap_days", "force_reports")
  same <- paste0("same_", fields)
  pairs <- star_pairs(badge_path)$
    join(force_pairs(force_path), on = c("uid_a", "uid_b"), how = "full", coalesce = TRUE)$
    with_columns(pl$col(counts)$fill_null(0L))
  agreed <- agreement(pairs, officer_path)$
    with_columns(Reduce(`+`, lapply(same, function(s) pl$col(s)$cast(pl$Int32)))$alias("fields_agree"))
  star <- pl$col("stars")$gt(0L) & pl$col("fields_agree")$ge(3L)
  force <- pl$col("force_reports")$gt(0L)
  differs <- pl$when(pl$col("fields_agree")$eq(4L))$then(pl$lit("none"))$
    when(pl$col("fields_agree")$lt(3L))$then(pl$lit("several"))
  for (field in fields) differs <- differs$when(!pl$col(paste0("same_", field)))$then(pl$lit(field))
  found <- agreed$
    filter(star | force)$
    with_columns(
      pl$when(star & force)$then(pl$lit("both"))$when(star)$then(pl$lit("star"))$
        otherwise(pl$lit("force"))$alias("signal"),
      differs$otherwise(pl$lit(NA_character_))$alias("differs")
    )$
    select(!!!c("uid_a", "uid_b", "signal", counts, same, "fields_agree", "differs"))$
    sort("uid_a", "uid_b")
  as.data.frame(found$collect())
}

#' Candidate pairs by differing field (rows, in the order of `differences`)
#' and signal (columns, in the order of `signals`), with totals, in `pairs`,
#' and the number of distinct UIDs in them, in `uids`.
#' @export
tally <- function(found) {
  pairs <- unclass(table(factor(found$differs, differences), factor(found$signal, signals)))
  pairs <- cbind(pairs, total = rowSums(pairs))
  list(pairs = rbind(pairs, total = colSums(pairs)), uids = length(unique(c(found$uid_a, found$uid_b))))
}

# ---------------------------------------------------------------------------
# The review sheet.
# ---------------------------------------------------------------------------

# Per-side columns, each with an `_a` and a `_b` column side by side.
sides <- c("first_name", "last_name", "appointed", "yob", "middle_initials", "sources", "clear",
           "shifts", "events", "first_seen", "last_seen", "aliases")
side_columns <- as.vector(rbind(paste0(sides, "_a"), paste0(sides, "_b")))
evidence_columns <- c("signal", "stars", "star_overlap_days", "force_reports", paste0("same_", fields),
                      "fields_agree", "differs", side_columns, "shared_shift_days", "clear_differs")
sheet_columns <- c("uid_a", "uid_b", "decision", "keep", "note", "applied", evidence_columns)
decisions <- c("", "merge", "distinct")

# Distinct non-null values, sorted and joined with `|`.
joined <- function(x) {
  x <- unique(x[!is.na(x)])
  paste(as.character(sort(x, method = "radix")), collapse = "|")
}

# An alias as text: its key columns joined with `/`, a null as an empty field.
alias_text <- function(rows) {
  parts <- lapply(rows[officer$key()], function(x) {
    x <- if (inherits(x, "Date")) format(x, "%Y-%m-%d") else as.character(x)
    ifelse(is.na(x), "", x)
  })
  do.call(paste, c(unname(parts), sep = "/"))
}

as_text <- function(frame) {
  frame[] <- lapply(frame, function(x) {
    x <- if (inherits(x, "Date")) format(x, "%Y-%m-%d") else as.character(x)
    ifelse(is.na(x), "", x)
  })
  frame
}

rows_text <- function(lines) paste(lines, collapse = ", ")

# The officer lookup: the key columns, `uid`, `uid_reason` and the officer's
# supporting sources joined with `|`.
lookup <- function(root) {
  as.data.frame(pl$scan_parquet(file.path(root, files$officer))$
    select(!!!c(officer$key(), "uid", "uid_reason"), pl$col("uid_sources")$list$join("|")$alias("sources"))$
    collect())
}

# Shifts and event rows of the UIDs in `uids`: their number and the dates of
# the first and last, from the shift stage's `date` and the events' `dt`.
activity <- function(uids, root) {
  sources <- spec$sources()
  shift <- Filter(function(s) isTRUE(s$shift), sources)[[1L]]
  shifts <- pl$scan_parquet(file.path(root, spec$stage_path(shift, "shift")))$
    filter(among("uid", uids))$
    select("uid", "date")
  events <- pl$concat(!!!lapply(Filter(function(s) isTRUE(s$event), sources), function(s) {
    pl$scan_parquet(file.path(root, spec$stage_path(s, "event")))$
      filter(among("uid", uids))$
      select("uid", pl$col("dt")$cast(pl$Date)$alias("date"))
  }), how = "vertical")
  count <- function(frame) {
    n <- as.data.frame(frame$group_by("uid")$agg(
      pl$len()$cast(pl$Int32)$alias("n"), pl$col("date")$min()$alias("first"),
      pl$col("date")$max()$alias("last")
    )$collect())
    n[match(uids, n$uid), , drop = FALSE]
  }
  s <- count(shifts)
  e <- count(events)
  data.frame(
    uid = uids, shifts = ifelse(is.na(s$n), 0L, s$n), events = ifelse(is.na(e$n), 0L, e$n),
    first_seen = pmin(s$first, e$first, na.rm = TRUE), last_seen = pmax(s$last, e$last, na.rm = TRUE)
  )
}

# The number of dates on which both UIDs of each pair have a shift.
shared_days <- function(found, uids, root) {
  shift <- Filter(function(s) isTRUE(s$shift), spec$sources())[[1L]]
  days <- pl$scan_parquet(file.path(root, spec$stage_path(shift, "shift")))$
    filter(among("uid", uids))$
    select(pl$col("uid")$alias("uid_a"), "date")$
    unique()
  shared <- as.data.frame(pl$DataFrame(uid_a = found$uid_a, uid_b = found$uid_b)$lazy()$
    join(days, on = "uid_a")$
    join(days$rename(uid_a = "uid_b"), on = c("uid_b", "date"))$
    group_by("uid_a", "uid_b")$
    agg(pl$col("date")$n_unique()$cast(pl$Int32)$alias("n"))$
    collect())
  n <- shared$n[match(paste(found$uid_a, found$uid_b), paste(shared$uid_a, shared$uid_b))]
  ifelse(is.na(n), 0L, n)
}

# The evidence of each candidate pair for the sheet, and the suggested `keep`:
# the side with more shifts, then more event rows, then `a`.
describe <- function(found, current, root) {
  uids <- sort(unique(c(found$uid_a, found$uid_b)), method = "radix")
  aliases <- current[current$uid %in% uids, , drop = FALSE]
  by_uid <- split(seq_len(nrow(aliases)), aliases$uid)
  each <- function(f, type) {
    vapply(uids, function(u) f(aliases[by_uid[[u]], , drop = FALSE]), type, USE.NAMES = FALSE)
  }
  side <- data.frame(
    first_name = each(function(a) joined(a$first_name), character(1)),
    last_name = each(function(a) joined(a$last_name), character(1)),
    appointed = each(function(a) joined(a$appointed), character(1)),
    yob = each(function(a) joined(a$yob), character(1)),
    middle_initials = each(function(a) joined(a$middle_initial), character(1)),
    sources = each(function(a) joined(a$sources), character(1)),
    clear = each(function(a) any(a$uid_reason %in% "clear_employee"), logical(1)),
    activity(uids, root)[c("shifts", "events", "first_seen", "last_seen")],
    aliases = each(function(a) joined(alias_text(a)), character(1))
  )
  pick <- function(uid, suffix) stats::setNames(side[match(uid, uids), sides, drop = FALSE], paste0(sides, suffix))
  a <- pick(found$uid_a, "_a")
  b <- pick(found$uid_b, "_b")
  out <- cbind(found, a, b)
  out$shared_shift_days <- shared_days(found, uids, root)
  out$clear_differs <- a$clear_a & b$clear_b
  out$keep <- ifelse(b$shifts_b > a$shifts_a | (b$shifts_b == a$shifts_a & b$events_b > a$events_a), "b", "a")
  out
}

# The sheet at `path`, every column as text, or NULL without one. Stops on a
# malformed pair or an unknown `decision` or `keep`, naming spreadsheet rows
# (the header is row 1), never names or UIDs.
read_sheet <- function(path) {
  if (!file.exists(path)) return(NULL)
  rows <- utils::read.csv(path, colClasses = "character", na.strings = character(),
                          check.names = FALSE, fileEncoding = "UTF-8-BOM")
  absent <- setdiff(c("uid_a", "uid_b", "decision", "keep", "note"), names(rows))
  if (length(absent)) {
    stop(sprintf("%s lacks the columns %s.", path, paste(absent, collapse = ", ")), call. = FALSE)
  }
  line <- seq_len(nrow(rows)) + 1L
  reject <- function(ok, problem) {
    if (!all(ok)) {
      stop(sprintf("%s: %s on rows %s (the header is row 1).", path, problem, rows_text(line[!ok])),
           call. = FALSE)
    }
  }
  well_formed <- function(x) grepl("^[0-9a-f]{16}$", x)
  ordered <- vapply(seq_len(nrow(rows)), function(i) {
    a <- rows$uid_a[[i]]
    b <- rows$uid_b[[i]]
    well_formed(a) && well_formed(b) && a != b && identical(sort(c(a, b), method = "radix")[[1L]], a)
  }, logical(1))
  reject(ordered, "`uid_a` and `uid_b` are not two UIDs in order")
  pair <- paste(rows$uid_a, rows$uid_b)
  reject(!pair %in% pair[duplicated(pair)], "a pair of UIDs repeats")
  reject(rows$decision %in% decisions, "`decision` is not blank, merge or distinct")
  reject(rows$keep %in% c("a", "b"), "`keep` is not a or b")
  rows
}

# The sheet after a refresh. A row already in `old` keeps `decision`, `keep`
# and `note` as typed. Its evidence columns take the values in `evidence`
# while its pair is a candidate and keep their own once it is not. New
# candidates follow in their order in `evidence`, with the suggested `keep`
# and a blank decision. No row is dropped, and other columns are kept.
refresh <- function(old, evidence) {
  fresh <- as_text(evidence)
  fresh$decision <- rep("", nrow(fresh))
  fresh$note <- rep("", nrow(fresh))
  fresh$applied <- rep("FALSE", nrow(fresh))
  if (is.null(old)) return(fresh[sheet_columns])
  extra <- setdiff(names(old), sheet_columns)
  for (column in setdiff(sheet_columns, names(old))) old[[column]] <- rep("", nrow(old))
  pair <- function(x) paste(x$uid_a, x$uid_b)
  m <- match(pair(old), pair(fresh))
  current <- !is.na(m)
  old[current, evidence_columns] <- fresh[m[current], evidence_columns]
  added <- fresh[!pair(fresh) %in% pair(old), , drop = FALSE]
  for (column in extra) added[[column]] <- rep("", nrow(added))
  out <- rbind(old[c(sheet_columns, extra)], added[c(sheet_columns, extra)])
  row.names(out) <- NULL
  out
}

# Each `merge` row drops one UID into the other. Rows that share a UID form a
# group, which must resolve to one surviving UID: no UID is dropped into two
# others, and exactly one UID of the group is never dropped. Returns, for each
# row, its kept and dropped UID and its group's survivor, NA when the group
# does not resolve.
plan_merges <- function(merges) {
  kept <- ifelse(merges$keep == "a", merges$uid_a, merges$uid_b)
  dropped <- ifelse(merges$keep == "a", merges$uid_b, merges$uid_a)
  nodes <- unique(c(kept, dropped))
  label <- stats::setNames(seq_along(nodes), nodes)
  repeat {
    edge <- pmin(label[kept], label[dropped])
    lowest <- tapply(c(edge, edge), c(kept, dropped), min)
    joined <- label
    joined[names(lowest)] <- pmin(joined[names(lowest)], lowest)
    if (identical(joined, label)) break
    label <- joined
  }
  targets <- tapply(kept, dropped, function(k) length(unique(k)))
  split_up <- names(targets)[targets > 1L]
  group <- unname(label[kept])
  survivor <- vapply(group, function(g) {
    members <- nodes[label == g]
    sinks <- setdiff(members, dropped)
    if (length(sinks) == 1L && !any(members %in% split_up)) sinks else NA_character_
  }, character(1))
  list(kept = kept, dropped = dropped, survivor = survivor)
}

# Whether each row is a merge that has taken effect: every alias recorded for
# either side now has the UID that its group of merges keeps.
applied <- function(rows, current) {
  out <- rep(FALSE, nrow(rows))
  merge <- which(rows$decision == "merge")
  if (!length(merge)) return(out)
  plan <- plan_merges(rows[merge, , drop = FALSE])
  keys <- alias_text(current)
  out[merge] <- vapply(seq_along(merge), function(i) {
    recorded <- unlist(strsplit(c(rows$aliases_a[merge[i]], rows$aliases_b[merge[i]]), "|", fixed = TRUE))
    !is.na(plan$survivor[i]) && length(recorded) > 0L &&
      all(current$uid[match(recorded, keys)] %in% plan$survivor[i])
  }, logical(1))
  out
}

# Write `rows` as CSV to `path` through a private temporary file in the same
# directory, keeping the previous file as `<path>.bak`. Writes nothing when
# the file would not change. Returns whether it wrote.
write_private <- function(rows, path) {
  mask <- Sys.umask("077")
  on.exit(Sys.umask(mask))
  temporary <- tempfile(".identity-", tmpdir = dirname(path), fileext = ".csv")
  on.exit(unlink(temporary), add = TRUE)
  utils::write.csv(rows, temporary, row.names = FALSE, na = "", fileEncoding = "UTF-8")
  if (file.exists(path) && identical(unname(tools::md5sum(temporary)), unname(tools::md5sum(path)))) {
    return(FALSE)
  }
  if (file.exists(path)) {
    backup <- paste0(path, ".bak")
    if (!file.copy(path, backup, overwrite = TRUE)) stop("Cannot write ", backup, ".", call. = FALSE)
    Sys.chmod(backup, "0600")
  }
  if (!file.rename(temporary, path)) stop("Cannot write ", path, ".", call. = FALSE)
  TRUE
}

#' Write or refresh the review sheet `files$sheet` under `root`, one row per
#' candidate pair (see `candidates()`):
#' - `uid_a` and `uid_b`, and `decision` (blank, `merge` or `distinct`), `keep`
#'   (`a` or `b`, the UID a merge keeps) and `note`, typed by the reviewer.
#'   `keep` starts as the side with more shifts, then more event rows, then
#'   `a`.
#' - `applied`, kept by the tool: whether every alias recorded for either side
#'   now has the UID that the row's group of merges keeps.
#' - The pair's evidence from `candidates()`, and per side (`_a`, `_b`) the
#'   names, appointment dates, birth years and middle initials of its
#'   aliases, its supporting sources, whether an alias resolves through a
#'   CLEAR employee number (`clear`), its shifts in the shift stage, its event
#'   rows, the first and last date of either, and its aliases (`aliases`,
#'   each as its key columns joined with `/`). Several values are joined with
#'   `|`.
#' - `shared_shift_days`, the dates on which both have a shift, and
#'   `clear_differs`, true when both sides rest on a CLEAR employee number.
#' A refresh keeps the typed columns of every row, refreshes the evidence of
#' the rows whose pair is still a candidate, keeps that of the others as it
#' was, never drops a row and appends new candidates. The previous sheet is
#' kept as `<sheet>.bak`. Prints counts only.
#' @export
review <- function(root = ".") {
  path <- file.path(root, files$sheet)
  old <- read_sheet(path)
  found <- candidates(file.path(root, files$officer), file.path(root, spec$badge_path()),
                      file.path(root, spec$stage_path(spec$get("force"), "event")))
  current <- lookup(root)
  rows <- refresh(old, describe(found, current, root))
  rows$applied <- ifelse(applied(rows, current), "TRUE", "FALSE")
  wrote <- write_private(rows, path)
  n <- function(x) format(sum(x), big.mark = ",")
  pair <- paste(rows$uid_a, rows$uid_b)
  cat(sprintf(paste("identity-review: %s candidate pairs (%s star, %s force, %s both). The sheet has",
                    "%s rows: %s new, %s no longer candidates, %s merge decisions (%s applied) and %s",
                    "distinct. %s\n"),
              n(rep(1L, nrow(found))), n(found$signal == "star"), n(found$signal == "force"),
              n(found$signal == "both"), n(rep(1L, nrow(rows))),
              n(!pair %in% paste(old$uid_a, old$uid_b)), n(!pair %in% paste(found$uid_a, found$uid_b)),
              n(rows$decision == "merge"), n(rows$applied == "TRUE"), n(rows$decision == "distinct"),
              if (wrote) paste0("Wrote ", path, ".") else paste(path, "is unchanged.")))
  invisible(path)
}

# ---------------------------------------------------------------------------
# Merges into the UID registry.
# ---------------------------------------------------------------------------

registry_columns <- c(officer$key(), "uid")

read_registry <- function(path) {
  if (!file.exists(path)) {
    return(as.data.frame(stats::setNames(rep(list(character()), length(registry_columns)), registry_columns)))
  }
  rows <- utils::read.csv(path, colClasses = "character", na.strings = "", check.names = FALSE,
                          fileEncoding = "UTF-8-BOM")
  absent <- setdiff(registry_columns, names(rows))
  if (length(absent)) {
    stop(sprintf("%s lacks the columns %s.", path, paste(absent, collapse = ", ")), call. = FALSE)
  }
  rows
}

# Registry aliases normalized as the lookup reads them, as `alias_text()`.
registry_keys <- function(rows) {
  if (!nrow(rows)) return(character())
  frame <- pl$DataFrame(!!!lapply(rows[officer$key()], as.character))$
    with_columns(pl$col("appointed")$str$to_date("%Y-%m-%d", strict = FALSE))
  alias_text(as.data.frame(officer$normalize(frame)))
}

# The registry rows that move every alias of a UID in `aliases`, its aliases
# in the lookup, to another UID. For each profile (name, appointment date and
# birth year) of the UID: one row for each of its middle initials, or one
# without a middle initial when it has none. A profile with a registry UID and
# every middle initial in the registry resolves entirely to that UID,
# including its alias without a middle initial, so its other aliases need no
# row. One row for a single middle initial is not enough when CLEAR verifies
# another, which would keep the old UID. Undated aliases follow the dated
# aliases of their name and appointment date, so they need no row either.
needed_rows <- function(aliases) {
  dated <- aliases[!is.na(aliases$yob), , drop = FALSE]
  bare <- dated
  bare$middle_initial <- rep(NA_character_, nrow(bare))
  rows <- lapply(split(seq_len(nrow(dated)), paste(alias_text(bare), dated$uid)), function(i) {
    tokens <- sort(unique(dated$middle_initial[i][!is.na(dated$middle_initial[i])]), method = "radix")
    out <- dated[rep(i[[1L]], max(1L, length(tokens))), registry_columns, drop = FALSE]
    out$middle_initial <- if (length(tokens)) tokens else NA_character_
    out
  })
  out <- do.call(rbind, c(list(dated[0, registry_columns, drop = FALSE]), unname(rows)))
  out <- out[do.call(order, c(unname(as.list(out[registry_columns])), method = "radix")), , drop = FALSE]
  row.names(out) <- NULL
  out
}

# The registry with the merges of `plan` (rows on spreadsheet `lines`): rows
# that point at a dropped UID point at its survivor, and the rows each dropped
# UID needs (`needed_rows()`) are appended unless the registry already binds
# that alias to the survivor. Stops when it binds one to another UID. `merges`
# counts the merge rows of the groups whose rows were added or repointed.
update_registry <- function(existing, current, plan, lines) {
  survivor_of <- stats::setNames(plan$survivor, plan$dropped)
  uid <- tolower(existing$uid)
  repoint <- uid %in% names(survivor_of)
  existing$uid[repoint] <- unname(survivor_of[uid[repoint]])
  uid <- tolower(existing$uid)
  aliases <- current[current$uid %in% plan$dropped, , drop = FALSE]
  wanted <- needed_rows(aliases)
  owner <- wanted$uid
  wanted$uid <- unname(survivor_of[owner])
  keys <- registry_keys(existing)
  wanted_keys <- alias_text(wanted)
  clash <- vapply(seq_along(wanted_keys), function(i) {
    any(keys == wanted_keys[[i]] & !uid %in% wanted$uid[[i]])
  }, logical(1))
  if (any(clash)) {
    stop(sprintf(paste("identity-apply: the registry already binds %d aliases of the officers that the",
                       "merges on rows %s drop to a UID that no merge drops. Nothing changed."),
                 sum(clash), rows_text(sort(unique(lines[plan$dropped %in% owner[clash]])))),
         call. = FALSE)
  }
  bound <- match(paste(wanted_keys, wanted$uid), paste(keys, uid))
  added <- wanted[is.na(bound), , drop = FALSE]
  added <- data.frame(
    first_name = added$first_name, middle_initial = added$middle_initial, last_name = added$last_name,
    appointed = format(added$appointed, "%Y-%m-%d"), yob = as.character(added$yob), uid = added$uid
  )
  for (column in setdiff(names(existing), registry_columns)) added[[column]] <- rep(NA_character_, nrow(added))
  rows <- rbind(existing, added[names(existing)])
  row.names(rows) <- NULL
  list(rows = rows, added = nrow(added), repointed = sum(repoint),
       merges = sum(plan$survivor %in% c(added$uid, existing$uid[repoint])))
}

# The inputs of the officer lookup, as the targets store under `root` records
# them: the raw stages it reads, named by source, and the evidence and key
# files. The call is qualified: a module imported by the pipeline that
# imports from targets hashes differently in each session, which would leave
# `diagnostics_md` always outdated.
store_inputs <- function(root) {
  store <- file.path(root, "_targets")
  read <- function(name) {
    path <- tryCatch(targets::tar_read_raw(name, store = store), error = function(e) NULL)
    if (is.null(path)) {
      stop("identity-apply needs a built project. Run ./make.sh first.", call. = FALSE)
    }
    file.path(root, path)
  }
  lookup_sources <- Filter(function(s) !isFALSE(s$lookup), spec$sources())
  list(
    paths = stats::setNames(
      vapply(lookup_sources, function(s) file.path(root, spec$raw_path(s)), character(1)),
      vapply(lookup_sources, function(s) s$name, character(1))
    ),
    clear_path = read("clear_officer_evidence"),
    supplemental_path = read("supplemental_officer_evidence"),
    uid_key_path = read("officer_uid_key")
  )
}

# Build the lookup in memory with `registry` and check that every alias of
# each merged UID takes its group's survivor and that no other alias changes
# its UID. Stops otherwise, with counts and spreadsheet rows only.
check_merges <- function(registry, current, plan, lines, inputs, dir) {
  mask <- Sys.umask("077")
  on.exit(Sys.umask(mask))
  temporary <- tempfile(".registry-", tmpdir = dir, fileext = ".csv")
  on.exit(unlink(temporary), add = TRUE)
  utils::write.csv(registry[registry_columns], temporary, row.names = FALSE, na = "")
  rebuilt <- as.data.frame(officer$generate_key(
    inputs$paths, clear_path = inputs$clear_path, supplemental_path = inputs$supplemental_path,
    uid_key_path = inputs$uid_key_path, registry_path = temporary
  )$select(!!!c(officer$key(), "uid", "uid_reason"))$collect())
  m <- match(alias_text(current), alias_text(rebuilt))
  after <- rebuilt$uid[m]
  target <- stats::setNames(c(plan$survivor, plan$survivor), c(plan$kept, plan$dropped))[current$uid]
  merged <- !is.na(current$uid) & !is.na(target)
  missed <- merged & (is.na(after) | after != target)
  other <- !merged & !is.na(current$uid) & (is.na(after) | after != current$uid)
  if (!any(missed) && !any(other)) return(invisible(TRUE))
  cause <- ifelse(is.na(m), "not in the rebuilt lookup",
                  ifelse(is.na(after), rebuilt$uid_reason[m], "another UID"))[missed]
  causes <- table(cause)
  failing <- plan$survivor %in% target[missed]
  stop(sprintf(paste("identity-apply: with these registry rows, %d aliases of the merges on rows %s would",
                     "not take the surviving UID (%s), and %d aliases of other officers would change their",
                     "UID%s. Nothing changed."),
               sum(missed), if (any(failing)) rows_text(lines[failing]) else "none",
               if (length(causes)) paste(names(causes), causes, sep = ": ", collapse = ", ") else "none",
               sum(other), if (any(other)) " (if the lookup is out of date, run ./make.sh first)" else ""),
       call. = FALSE)
}

#' Turn the `merge` rows of the review sheet under `root` into rows of the UID
#' registry `files$registry`, which `./make.sh` then reads. Merges that share
#' a UID form a group that must resolve to one surviving UID, which must be in
#' the officer lookup. Each dropped UID gets the registry rows that move all
#' of its aliases to the survivor (`needed_rows()`), and existing rows that
#' point at a dropped UID point at its survivor. The lookup is first rebuilt
#' in memory from `inputs` (by default as the targets store records them) to
#' check that every alias of each group takes the survivor and no other alias
#' changes its UID. Existing rows are kept, a second run changes nothing, and
#' the previous registry is kept as `<registry>.bak`. Stops without writing
#' on any problem. Prints counts only.
#' @export
apply_merges <- function(root = ".", inputs = NULL) {
  sheet_file <- file.path(root, files$sheet)
  sheet <- read_sheet(sheet_file)
  if (is.null(sheet)) {
    stop("identity-apply: there is no review sheet. Run ./make.sh identity-review first.", call. = FALSE)
  }
  merge <- which(sheet$decision == "merge")
  if (!length(merge)) {
    cat("identity-apply: the review sheet has no merge decisions. Nothing changed.\n")
    return(invisible(0L))
  }
  lines <- merge + 1L
  plan <- plan_merges(sheet[merge, , drop = FALSE])
  if (anyNA(plan$survivor)) {
    stop(sprintf(paste("identity-apply: the merges on rows %s share UIDs but do not resolve to one",
                       "surviving UID. Nothing changed."), rows_text(lines[is.na(plan$survivor)])),
         call. = FALSE)
  }
  current <- lookup(root)
  absent <- !plan$survivor %in% current$uid
  if (any(absent)) {
    stop(sprintf(paste("identity-apply: the UID that the merges on rows %s keep is not in the officer",
                       "lookup. Nothing changed."), rows_text(lines[absent])), call. = FALSE)
  }
  path <- file.path(root, files$registry)
  update <- update_registry(read_registry(path), current, plan, lines)
  if (!update$added && !update$repointed) {
    cat(sprintf("identity-apply: the registry already holds the %d merges. Nothing changed.\n", length(merge)))
    return(invisible(0L))
  }
  check_merges(update$rows, current, plan, lines, if (is.null(inputs)) store_inputs(root) else inputs,
               dirname(path))
  write_private(update$rows, path)
  cat(sprintf(paste("identity-apply: wrote %d merges to %s (%d registry rows added, %d repointed).",
                    "Run ./make.sh to rebuild the officer lookup.\n"),
              update$merges, path, update$added, update$repointed))
  invisible(update$merges)
}
