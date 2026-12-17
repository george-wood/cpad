options(box.path = normalizePath(if (file.exists("proc/spec.R")) "." else ".."))
box::use(
  polars[pl], proc/spec,
  testthat[expect_equal, expect_false, expect_true, skip_if, test_that]
)

# The release diff of `tests/verify-builds.py` and its comparison of two
# builds run on small builds laid out by `proc/spec.R`. It needs Python with DuckDB: `CPAD_PYTHON`, or `python3`
# on PATH. The script reads the spec through Rscript, so the key names it
# reports must be the ones `proc/spec.R` declares.
script <- file.path(getOption("box.path"), "tests", "verify-builds.py")
python <- local({
  candidates <- c(Sys.getenv("CPAD_PYTHON"), Sys.which(c("python3", "python")))
  found <- ""
  for (candidate in candidates[nzchar(candidates)]) {
    status <- suppressWarnings(system2(candidate, c("-I", "-c", shQuote("import duckdb")),
                                       stdout = FALSE, stderr = FALSE))
    if (identical(status, 0L)) {
      found <- candidate
      break
    }
  }
  found
})

contact <- spec$get("contact")  # event table with a unique key
force <- spec$get("force")      # raw stage with an identifier only
arrest <- spec$get("arrest")    # event table with a unique key among the rows with a uid
award <- spec$get("award")      # unique key, no event stage
assignment <- spec$get("assignment")
beat <- spec$get("beat")

frame <- function(columns) {
  times <- names(columns)[vapply(columns, inherits, logical(1), "POSIXct")]
  out <- pl$DataFrame(!!!columns)
  if (length(times)) out <- naive(out, times)
  out
}
with_id <- function(source, id, columns) frame(c(setNames(list(id), source$id), columns))
# Status columns of event rows from their match status.
linked <- function(status, uids, aids) {
  matched <- status %in% c("matched_strict", "matched_loose")
  list(uid = uids, uid_status = ifelse(is.na(uids), "unmatched", "resolved"),
       uid_reason = ifelse(is.na(uids), "no_officer_candidate", "officer_profile"),
       aid = aids, aid_candidate_count = as.numeric(matched),
       strict = ifelse(matched, status == "matched_strict", NA), aid_match_status = status)
}

# Values that must never appear in the output.
secrets <- c("ZEBRAFINCH", "QUOKKA", "NARWHAL", "PANGOLIN", "AXOLOTL", "OKAPI", "SEVEN GECKO",
             "CARD-0001", "CARD-0006", "REPORT-0001", "ARREST-0001", "AWARD-0001", "district-x1", "district-x2",
             "STAR-0001", "STAR-0002", id16(1:9), id16(41), id24(1:6))

# OLD: every table below. NEW: the same, with `change = TRUE`:
# - contact: one row loses its AID, one gains a UID and an AID, one changes
#   another column, one is removed and one added; its raw stage is unchanged.
# - force: in its raw stage, which has an identifier and no unique key, two
#   rows of one identifier that differ only in `star` become one row with a
#   null star.
# - assignment: one shift and one row without an AID change unit.
# - award: a column is added and one retyped.
# - officer: one alias loses its UID, one gains one, one has a different UID,
#   one is removed and one added.
tables <- function(change = FALSE) {
  status <- c("matched_strict", "matched_loose", "unresolved_uid", "no_eligible_assignment",
              "matched_strict", "no_eligible_assignment")
  uids <- c(id16(1), id16(2), NA, id16(1), id16(3), id16(2))
  aids <- c(id24(1), id24(2), NA, NA, id24(3), NA)
  ids <- sprintf("CARD-%04d", 1:6)
  role <- c("a", "b", "a", "a", "a", "a")
  district <- c(rep("district-x1", 6))
  if (change) {
    status[2:3] <- c("no_eligible_assignment", "matched_strict")
    uids[3] <- id16(4)
    aids[2:3] <- c(NA, id24(4))
    district[5] <- "district-x2"
    ids[6] <- "CARD-0007"
    status[6] <- "unresolved_uid"
    uids[6] <- NA
  }
  times <- at("2020-01-01 09:00:00") + 3600 * (1:6)
  contact_event <- with_id(contact, ids, c(list(role = role, dt = times, district = district),
                                            linked(status, uids, aids)))
  contact_raw <- with_id(contact, sprintf("CARD-%04d", 1:6), list(
    role = role, dt = times,
    last_name = c("ZEBRAFINCH", "QUOKKA", "NARWHAL", "ZEBRAFINCH", "PANGOLIN", "QUOKKA")
  ))

  # The first two force rows differ only in `star`.
  rows <- if (change) 2:3 else 1:3
  star <- if (change) c(NA, NA, "STAR-0001") else c("STAR-0001", "STAR-0002", "STAR-0001")
  force_raw <- with_id(force, c("REPORT-0001", "REPORT-0001", "REPORT-0002")[rows], list(
    release = "p046360", star = star[rows], dt = at("2020-02-01 10:00:00") + c(0, 0, 60)[rows],
    last_name = "AXOLOTL"
  ))

  shift <- frame(list(uid = c(id16(1), id16(2), NA), aid = c(id24(1), id24(2), NA),
                      dt_start = at("2020-01-01 08:00:00") + c(0, 0, 86400),
                      unit = if (change) c("001", "003", "004") else c("001", "002", "003")))

  award_frame <- with_id(award, c("AWARD-0001", "AWARD-0002"), list(
    uid = c(id16(1), id16(2)), award_type = c("honorable_mention", "commendation"),
    points = if (change) c(1, 2) else c(1L, 2L)
  ))
  if (change) award_frame <- award_frame$with_columns(pl$lit(TRUE)$alias("ceremony"))

  first <- c("ZEBRAFINCH", "QUOKKA", "NARWHAL", "PANGOLIN", "AXOLOTL", "SEVEN GECKO")
  officer <- frame(list(
    first_name = first, middle_initial = c(NA, NA, "X", NA, NA, NA),
    last_name = c("ONE", "TWO", "THREE", "FOUR", "FIVE", "SEVEN"),
    appointed = as.Date("2000-01-01") + 0:5, yob = 1970L + 0:5,
    uid = c(id16(1), id16(2), NA, id16(5), id16(6), NA),
    uid_reason = c("officer_profile", "officer_profile", "conflicting_middle_initial",
                   "clear_employee", "officer_profile", "SEVEN GECKO"),
    uid_status = c("resolved", "resolved", "ambiguous", "resolved", "resolved", "ambiguous")
  ))
  if (change) {
    officer <- officer$with_columns(
      pl$Series("first_name", replace(first, 5, "OKAPI")),
      pl$Series("uid", c(id16(1), NA, id16(7), id16(8), id16(9), NA)),
      pl$Series("uid_reason", c("officer_profile", "multiple_birth_years", "middle_initial_variant",
                                "clear_employee", "officer_profile", "SEVEN GECKO")),
      pl$Series("uid_status", c("resolved", "ambiguous", "resolved", "resolved", "resolved",
                                "ambiguous"))
    )
  }

  out <- list(contact_event, contact_raw, force_raw, shift, award_frame,
              frame(list(beat = c("0111", "0112"), unit = c("001", "001"))), officer)
  names(out) <- c(spec$stage_path(contact, "event"), spec$stage_path(contact, "raw"),
                  spec$stage_path(force, "raw"), spec$stage_path(assignment, "shift"),
                  spec$final_path(award$name), spec$final_path(beat$name), "private/officer.parquet")
  out
}

build <- function(frames, edit = function(frame, path) frame) {
  write_tree(frames, tempfile("cpad-diff-"), edit)
}

run_script <- function(...) {
  err <- tempfile()
  lines <- suppressWarnings(system2(python, c("-I", shQuote(script), ...), stdout = TRUE, stderr = err))
  status <- attr(lines, "status")
  list(status = if (is.null(status)) 0L else status, lines = lines,
       stderr = paste(readLines(err), collapse = "\n"))
}
release_diff <- function(old, new, ...) run_script("diff", shQuote(old), shQuote(new), ...)
compare_builds <- function(first, second, ...) run_script(shQuote(first), shQuote(second), ...)

# The build records of `root`, synthetic text, each passed through
# `edit(name, text)` first. Returns the root.
records <- c("diagnostics.md", "validation.md", "manifest.tsv")
with_records <- function(root, edit = function(name, text) text) {
  for (name in records) writeLines(edit(name, paste("synthetic", name)), file.path(root, name))
  root
}

# The lines of one section, from its heading to the next numbered heading.
section <- function(result, n) {
  lines <- result$lines
  start <- grep(sprintf("^%d\\. ", n), lines)
  end <- c(grep("^[0-9]\\. ", lines), length(lines) + 1L)
  lines[start:(min(end[end > start]) - 1L)]
}

# The block of lines that report one file in a section.
block <- function(lines, path) {
  start <- which(lines == path)
  if (!length(start)) return(character())
  next_file <- which(seq_along(lines) > start & grepl("^[a-z]", lines))
  lines[start:(c(next_file, length(lines) + 1L)[[1L]] - 1L)]
}

has <- function(lines, pattern) any(grepl(pattern, lines, perl = TRUE))
quote_re <- function(x) gsub("([][{}()+*^$|\\\\.?])", "\\\\\\1", x)

test_that("identical builds and the same build report no difference", {
  skip_if(!nzchar(python), "no Python with DuckDB; set CPAD_PYTHON")
  old <- build(tables())
  new <- build(tables())
  on.exit(unlink(c(old, new), recursive = TRUE))
  for (result in list(release_diff(old, new), release_diff(old, old))) {
    expect_equal(result$status, 0L, info = result$stderr)
    expect_true(has(result$lines, "^VERDICT: PASS$"))
    expect_true(has(result$lines, "^note  0 of 7 files differ in content$"))
    expect_true(has(section(result, 2), "^  none$"))
    expect_true(has(result$lines, "issued uid changed: 0$"))
  }
})

test_that("two builds compare with nothing allowed to differ and the same build records", {
  skip_if(!nzchar(python), "no Python with DuckDB; set CPAD_PYTHON")
  first <- with_records(build(tables()))
  second <- with_records(build(tables()))
  changed <- with_records(build(tables(change = TRUE)))
  reworded <- with_records(build(tables()), function(name, text) if (name == "validation.md") "other" else text)
  partial <- with_records(build(tables()))
  unlink(file.path(partial, "manifest.tsv"))
  on.exit(unlink(c(first, second, changed, reworded, partial), recursive = TRUE))

  result <- compare_builds(first, second)
  expect_equal(result$status, 0L, info = result$stderr)
  expect_true(has(result$lines, "^Allowed to differ: nothing$"))
  for (name in records) {
    expect_true(has(result$lines, sprintf("^PASS  %s is byte-identical in both builds$", quote_re(name))))
  }
  expect_true(has(result$lines, "^VERDICT: PASS$"))

  # A table that differs fails, as no table may differ, and so does a lost UID.
  result <- compare_builds(first, changed)
  expect_equal(result$status, 1L, info = result$stderr)
  expect_true(has(result$lines, "^FAIL  content is identical outside the allowed set \\(5 other files differ\\)$"))
  expect_true(has(result$lines, "^FAIL  no alias in both builds lost or changed its issued uid "))
  expect_true(has(result$lines, "^VERDICT: FAIL \\(2 expectations failed\\)$"))
  for (secret in secrets) expect_false(any(grepl(secret, result$lines, fixed = TRUE)), info = secret)

  # A build record with other bytes, or one missing, fails.
  result <- compare_builds(first, reworded)
  expect_equal(result$status, 1L, info = result$stderr)
  expect_true(has(result$lines, "^FAIL  validation\\.md is byte-identical in both builds \\(bytes differ\\)$"))
  expect_true(has(result$lines, "^VERDICT: FAIL \\(1 expectation failed\\)$"))
  result <- compare_builds(partial, first)
  expect_equal(result$status, 1L, info = result$stderr)
  expect_true(has(result$lines, "^FAIL  manifest\\.tsv is byte-identical in both builds \\(missing in OLD\\)$"))

  # One build twice, and the options of the release diff, are refused.
  expect_equal(compare_builds(first, first)$status, 2L)
  expect_equal(compare_builds(first, second, "--allow", contact$name)$status, 2L)
})

test_that("the release diff counts row, key, officer and linkage changes", {
  skip_if(!nzchar(python), "no Python with DuckDB; set CPAD_PYTHON")
  old <- build(tables())
  new <- build(tables(change = TRUE))
  on.exit(unlink(c(old, new), recursive = TRUE))
  result <- release_diff(old, new)
  lines <- result$lines
  expect_equal(result$status, 1L, info = result$stderr)

  # Files.
  files <- section(result, 1)
  expect_true(has(files, paste0("^", quote_re(spec$stage_path(contact, "raw")),
                                " +yes +yes +identical +identical +6 +6 +same$")))
  expect_true(has(files, paste0("^", quote_re(spec$stage_path(force, "raw")),
                                " +yes +yes +differ +differ +3 +2 +same$")))
  expect_true(has(files, "award.parquet: added ceremony; retyped points \\(INTEGER -> DOUBLE\\)$"))

  # Rows: the contact table pairs rows by its unique key.
  rows <- block(section(result, 2), spec$stage_path(contact, "event"))
  expect_true(has(rows, "^  rows only in OLD: 4 +rows only in NEW: 4 +net: \\+0$"))
  expect_true(has(rows, sprintf("^  key \\(%s\\), unique key in proc/spec\\.R:$",
                                paste(contact$unique, collapse = ", "))))
  expect_true(has(rows, "same key, different content: 3 keys$"))
  expect_true(has(rows, "key only in OLD: 1 key \\(1 row\\)$"))
  expect_true(has(rows, "key only in NEW: 1 key \\(1 row\\)$"))
  expect_true(has(rows, "^ +aid +2 +gained 1, lost 1, replaced 0$"))
  expect_true(has(rows, "^ +uid +1 +gained 1, lost 0, replaced 0$"))
  expect_true(has(rows, "^ +district +1$"))
  expect_true(has(rows, "^ +aid_match_status +2$"))
  # The raw force stage has an identifier only.
  rows <- block(section(result, 2), spec$stage_path(force, "raw"))
  expect_true(has(rows, "^  rows only in OLD: 2 +rows only in NEW: 1 +net: -1$"))
  expect_true(has(rows, sprintf("^  identifier %s \\(no unique key declared\\): 1 identifier on differing rows; 0 no longer in NEW; 0 not in OLD$",
                                force$id)))
  # The shift table pairs rows by AID.
  rows <- block(section(result, 2), spec$stage_path(assignment, "shift"))
  expect_true(has(rows, "same key, different content: 1 key$"))
  expect_true(has(rows, "rows with a null key: 1 OLD, 1 NEW$"))
  expect_true(has(rows, "^ +unit +1$"))
  # The award table is compared on the columns with the same type.
  rows <- block(section(result, 2), spec$final_path(award$name))
  expect_true(has(rows, "^  compared on 3 of 5 columns"))
  expect_true(has(rows, "^  rows identical as a multiset on the compared columns$"))

  # Officers.
  officers <- section(result, 3)
  expect_true(has(officers, "aliases: OLD 6, NEW 6; in both 5, added 1, removed 1$"))
  expect_true(has(officers, "issued uid changed: 1$"))
  expect_true(has(officers, "uid gained: 1 +uid lost: 1$"))
  expect_true(has(officers, "uid unchanged: 1 +unresolved in both: 1$"))
  expect_true(has(officers, "distinct uids: OLD 4, NEW 4; issued 3, retired 3$"))
  expect_true(has(officers, "^ +conflicting_middle_initial +-> +middle_initial_variant +1$"))
  expect_true(has(officers, "^ +officer_profile +-> +multiple_birth_years +1$"))
  expect_true(has(officers, "^ +officer_profile +-> +\\(absent\\) +1$"))
  expect_true(has(officers, "^ +\\(absent\\) +-> +officer_profile +1$"))
  expect_true(has(officers, "^ +\\(other value\\) +-> +\\(other value\\) +1$"))

  # Linkage of the contact table: rows pair on their non-linkage columns.
  link <- block(section(result, 4), spec$stage_path(contact, "event"))
  expect_true(has(link, "rows in both builds: 4 \\(2 unchanged, 2 with changed linkage\\)$"))
  expect_true(has(link, "rows only in OLD: 2 +rows only in NEW: 2 "))
  expect_true(has(link, "^  uid: gained 1, lost 0, replaced 0$"))
  expect_true(has(link, "^  aid: gained 1, lost 1, replaced 0$"))
  expect_true(has(link, "^ +matched_loose +-> +no_eligible_assignment +1$"))
  expect_true(has(link, "^ +unresolved_uid +-> +matched_strict +1$"))
  expect_true(has(link, "^ +matched_strict +-> +matched_strict +1$"))
  expect_true(has(link, "^ +matched_strict +-> +\\(absent\\) +1$"))
  expect_true(has(link, "^ +\\(absent\\) +-> +unresolved_uid +1$"))
  expect_false(has(section(result, 4), quote_re(spec$stage_path(force, "raw"))))

  # Verdict: both expectations fail; the unchanged files are not listed.
  verdict <- section(result, 5)
  expect_true(has(verdict, "^FAIL  content is identical outside the allowed set \\(5 other files differ\\)$"))
  expect_true(has(verdict, "^FAIL  no alias in both builds lost or changed its issued uid \\(1 changed, 1 lost\\)$"))
  expect_false(has(verdict, quote_re(spec$stage_path(contact, "raw"))))
  expect_false(has(verdict, "beat\\.parquet"))
  expect_true(has(lines, "^VERDICT: FAIL \\(2 expectations failed\\)$"))

  # No name, identifier or row value reaches the output.
  for (secret in secrets) expect_false(any(grepl(secret, lines, fixed = TRUE)), info = secret)
})

test_that("expectations follow the allowed tables and the UID option", {
  skip_if(!nzchar(python), "no Python with DuckDB; set CPAD_PYTHON")
  old <- build(tables())
  new <- build(tables(change = TRUE))
  # Also change a table that is not allowed.
  other <- build(tables(change = TRUE), function(frame, path) {
    if (identical(path, spec$final_path(beat$name))) frame$with_columns(pl$lit("009")$alias("unit"))
    else frame
  })
  on.exit(unlink(c(old, new, other), recursive = TRUE))
  allowed <- paste(c(contact$name, force$name, assignment$name, award$name, "officer"),
                   collapse = ",")

  result <- release_diff(old, new, "--allow", allowed)
  expect_equal(result$status, 1L, info = result$stderr)
  expect_true(has(result$lines, "^PASS  content is identical outside the allowed set"))
  expect_true(has(result$lines, "^VERDICT: FAIL \\(1 expectation failed\\)$"))

  result <- release_diff(old, new, "--allow", allowed, "--allow-uid-changes")
  expect_equal(result$status, 0L, info = result$stderr)
  expect_true(has(result$lines, "^NOTE  no alias in both builds lost or changed its issued uid \\(1 changed, 1 lost\\) \\[allowed\\]$"))
  expect_true(has(result$lines, "^VERDICT: PASS$"))

  # A file path allows one stage only: the raw contact stage is unchanged.
  result <- release_diff(old, new, "--allow", spec$stage_path(contact, "event"),
                         "--allow", paste(c(force$name, assignment$name, award$name, "officer"),
                                          collapse = ","),
                         "--allow-uid-changes")
  expect_equal(result$status, 0L, info = result$stderr)

  result <- release_diff(old, other, "--allow", allowed, "--allow-uid-changes")
  expect_equal(result$status, 1L, info = result$stderr)
  expect_true(has(result$lines, sprintf("^        %s: rows differ$",
                                        quote_re(spec$final_path(beat$name)))))

  # Unknown names and a missing database cannot be compared.
  expect_equal(release_diff(old, new, "--allow", "no_such_table")$status, 2L)
  expect_equal(release_diff(old, tempfile())$status, 2L)
})

test_that("a renamed column is compared under its new name", {
  skip_if(!nzchar(python), "no Python with DuckDB; set CPAD_PYTHON")
  old <- build(tables(), function(frame, path) {
    if (startsWith(basename(path), paste0(contact$name, "."))) frame$rename(!!!setNames(list("old_id"), contact$id))
    else frame
  })
  new <- build(tables())
  on.exit(unlink(c(old, new), recursive = TRUE))

  result <- release_diff(old, new, "--rename", paste0(contact$name, ":old_id=", contact$id))
  expect_equal(result$status, 0L, info = result$stderr)
  expect_true(has(result$lines, sprintf("^  %s: renamed old_id -> %s$",
                                        quote_re(spec$stage_path(contact, "event")), contact$id)))

  # Without the rename, the column is removed and another added, the rows
  # agree on the remaining columns and are not paired by key.
  result <- release_diff(old, new)
  expect_equal(result$status, 1L, info = result$stderr)
  rows <- block(section(result, 2), spec$stage_path(contact, "event"))
  expect_true(has(result$lines, sprintf("^  %s: added %s; removed old_id",
                                        quote_re(spec$stage_path(contact, "event")), contact$id)))
  expect_true(has(rows, "rows identical as a multiset on the compared columns$"))
})

test_that("a lost AID is counted when every changed row lost it", {
  skip_if(!nzchar(python), "no Python with DuckDB; set CPAD_PYTHON")
  old <- build(tables())
  new <- build(tables(), function(frame, path) {
    if (!identical(path, spec$stage_path(contact, "event"))) return(frame)
    frame$with_columns(pl$Series("aid", c(NA, id24(2), NA, NA, id24(3), NA)))
  })
  on.exit(unlink(c(old, new), recursive = TRUE))
  result <- release_diff(old, new, "--allow", contact$name)
  expect_equal(result$status, 0L, info = result$stderr)
  rows <- block(section(result, 2), spec$stage_path(contact, "event"))
  expect_true(has(rows, "^ +aid +1 +gained 0, lost 1, replaced 0$"))
  link <- block(section(result, 4), spec$stage_path(contact, "event"))
  expect_true(has(link, "rows in both builds: 6 \\(5 unchanged, 1 with changed linkage\\)$"))
  expect_true(has(link, "^  aid: gained 0, lost 1, replaced 0$"))
  expect_false(has(result$lines, "—"))
})

test_that("list columns added to the officer lookup change no alias or UID", {
  skip_if(!nzchar(python), "no Python with DuckDB; set CPAD_PYTHON")
  old <- build(tables())
  new <- build(tables(), function(frame, path) {
    if (!identical(path, "private/officer.parquet")) return(frame)
    sources <- list("assignment", c("arrest", "stop"), "derived", "clear", "roster", "award")
    supporting <- list("assignment", c("arrest", "stop"), character(), character(), "roster", "award")
    frame$with_columns(
      pl$Series("sources", sources)$cast(pl$List(pl$String)),
      pl$Series("uid_sources", supporting)$cast(pl$List(pl$String))
    )
  })
  on.exit(unlink(c(old, new), recursive = TRUE))
  result <- release_diff(old, new, "--allow", "officer")
  expect_equal(result$status, 0L, info = result$stderr)
  expect_true(has(section(result, 1), "^private/officer\\.parquet +yes +yes +differ +differ +6 +6 +\\+2$"))
  expect_true(has(result$lines, "^  private/officer\\.parquet: added sources, uid_sources$"))
  rows <- block(section(result, 2), "private/officer.parquet")
  expect_true(has(rows, "^  compared on 8 of 10 columns"))
  expect_true(has(rows, "^  rows identical as a multiset on the compared columns$"))
  officers <- section(result, 3)
  expect_true(has(officers, "aliases: OLD 6, NEW 6; in both 6, added 0, removed 0$"))
  expect_true(has(officers, "issued uid changed: 0$"))
  expect_true(has(result$lines, "^note  1 of 7 files differ in content: private/officer\\.parquet$"))
  expect_true(has(result$lines, "^VERDICT: PASS$"))
})

test_that("the script places the badge history, the tied candidates, the officer table and stood-in stages", {
  skip_if(!nzchar(python), "no Python with DuckDB; set CPAD_PYTHON")
  star <- spec$get("star")
  code <- paste0(
    "import runpy; m = runpy.run_path(", deparse(script), "); s = m['read_spec'](); ",
    "b = s.files[s.final('badge')]; t = s.files[s.final('tie')]; ",
    "print(s.final('star')); print(s.final('warrant')); print(b.path); print(b.stage); ",
    "print(','.join(b.unique)); print(','.join(b.order)); print(repr(b.among)); ",
    "print(t.path); print(','.join(t.unique)); print(','.join(t.order)); print(repr(t.among)); ",
    "a = s.files[s.stage('arrest', 'raw')]; k = s.files[s.stage('arrest', 'keyed')]; ",
    "print(repr(','.join(a.unique))); print(','.join(k.unique)); print(k.among); ",
    "o = s.files[s.final('officer_table')]; print(s.final('roster')); print(o.path); print(o.stage); ",
    "print(','.join(o.unique)); print(repr(o.among)); print(m['table_name'](o.path, s)); ",
    "print(m['table_name']('db/roster.parquet', s)); print('officer_table' in s.sources); ",
    "print('officer' in s.sources)"
  )
  lines <- system2(python, c("-I", "-c", shQuote(code)), stdout = TRUE)
  expect_identical(lines, c(spec$stage_path(star, "keyed"), spec$final_path("warrant"),
                            spec$badge_path(), "badge", paste(spec$badge_unique(), collapse = ","),
                            paste(spec$badge_order(), collapse = ","), "''",
                            spec$tie_path(), paste(spec$tie_unique(), collapse = ","),
                            paste(spec$tie_order(), collapse = ","), "''",
                            "''", paste(arrest$unique, collapse = ","), "uid",
                            # Roster's stage, under db/stages/; the officer table, keyed by uid on
                            # every row; an older build's roster table, named by its file.
                            spec$stage_path(spec$get("roster"), "raw"), spec$officer_table_path(),
                            "officer_table", "uid", "''", "officer_table", "roster", "True", "False"))
})

test_that("a unique key with uid pairs only the rows with a uid", {
  skip_if(!nzchar(python), "no Python with DuckDB; set CPAD_PYTHON")
  # Two officers on one arrest, one of them unresolved, and a second arrest.
  # NEW changes a column of the resolved officer and of the unresolved one.
  arrests <- function(change = FALSE) {
    charge <- if (change) c("theft", "fraud", "battery") else c("assault", "assault", "battery")
    frame <- with_id(arrest, c("ARREST-0001", "ARREST-0001", "ARREST-0002"), c(
      list(role = "r", charge = charge, dt = at("2020-02-01 10:00:00") + c(0, 0, 60)),
      linked(c("matched_strict", "unresolved_uid", "matched_strict"), c(id16(1), NA, id16(2)),
             c(id24(1), NA, id24(2)))
    ))
    setNames(list(frame), spec$stage_path(arrest, "event"))
  }
  old <- build(c(tables(), arrests()))
  new <- build(c(tables(), arrests(change = TRUE)))
  on.exit(unlink(c(old, new), recursive = TRUE))
  result <- release_diff(old, new, "--allow", arrest$name)
  expect_equal(result$status, 0L, info = result$stderr)
  rows <- block(section(result, 2), spec$stage_path(arrest, "event"))
  expect_true(has(rows, sprintf("^  key \\(%s\\), unique key in proc/spec\\.R, among the rows with a non-null uid:$",
                                paste(arrest$unique, collapse = ", "))))
  expect_true(has(rows, "same key, different content: 1 key$"))
  expect_true(has(rows, "key only in OLD: 0 keys \\(0 rows\\)$"))
  expect_true(has(rows, "rows with a null key: 1 OLD, 1 NEW$"))
  expect_true(has(rows, "^ +charge +1$"))
  expect_true(has(result$lines, "^note  1 of 8 files differ in content: db/arrest\\.parquet$"))
})

test_that("a table only in NEW differs unless it is allowed", {
  skip_if(!nzchar(python), "no Python with DuckDB; set CPAD_PYTHON")
  old <- build(tables())
  added <- tables()
  added[[spec$badge_path()]] <- frame(list(star = c("1", "2"), uid = c(id16(1), NA),
                                           dt_start = as.Date(c("2020-01-01", "2020-02-01"))))
  new <- build(added)
  on.exit(unlink(c(old, new), recursive = TRUE))
  result <- release_diff(old, new)
  expect_equal(result$status, 1L, info = result$stderr)
  expect_true(has(section(result, 1), "^db/badge\\.parquet +no +yes +— +— +— +2 +—$"))
  expect_true(has(result$lines, "^        db/badge\\.parquet: only in NEW$"))
  result <- release_diff(old, new, "--allow", "badge")
  expect_equal(result$status, 0L, info = result$stderr)
  expect_true(has(result$lines, "^note  1 of 8 files differ in content: db/badge\\.parquet$"))
})
