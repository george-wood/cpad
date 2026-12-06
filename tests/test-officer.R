options(box.path = normalizePath(if (file.exists("proc/officer.R")) "." else ".."))
box::use(polars[pl], proc/officer, proc/spec, proc/uid, testthat[expect_equal, expect_error, expect_true, test_that])

fixture <- function() {
  dir <- tempfile("officer")
  dir.create(dir)
  key <- file.path(dir, "uid.key")
  writeLines(strrep("a", 64), key)
  list(
    key = key,
    stage = file.path(dir, "stage.parquet"),
    other = file.path(dir, "other.parquet"),
    lookup = file.path(dir, "lookup.parquet"),
    clear = file.path(dir, "clear.csv"),
    supplemental = file.path(dir, "roster.csv"),
    registry = file.path(dir, "registry.csv")
  )
}

officers <- function(first, middle, birth, date = "2000-06-01") {
  data.frame(
    first_name = first, middle_initial = middle, last_name = "EXAMPLE",
    appointed = as.Date(date), yob = as.integer(birth)
  )
}

write_officer_parquet <- function(rows, path) pl$DataFrame(!!!as.list(rows))$write_parquet(path)

collect_lookup <- function(inputs, paths = inputs$stage, ...) {
  as.data.frame(officer$generate_key(paths, uid_key_path = inputs$key, ...)$collect())
}

test_that("UIDs survive reordering, unrelated arrivals, and registered corrections", {
  f <- fixture()
  alice <- officers(c("  Alice ", "ALICE"), c(" d. ", NA), c(1950, NA))
  write_officer_parquet(alice, f$stage)
  before <- collect_lookup(f)
  # The first 16 hex characters of HMAC-SHA256 with the ASCII key line as the
  # key and "CPAD officer UID v1:profile:5:ALICE7:EXAMPLE10:2000-06-014:1950"
  # as the message, computed outside R.
  expect_true(all(grepl("^[0-9a-f]{16}$", before$uid)))
  expect_equal(unique(before$uid), "002cce80ec60e210")
  expect_equal(before$uid_reason[is.na(before$yob)], "unique_birth_year")
  # The officer table has the columns of its declared sort key.
  expect_equal(setdiff(spec$officer_order(), names(before)), character())

  write_officer_parquet(alice[2:1, ], f$stage)
  unrelated <- officers("BEA", "F", 1945, "1975-01-01")
  write_officer_parquet(unrelated, f$other)
  after <- collect_lookup(f, c(f$other, f$stage))
  expect_equal(after[after$first_name == "ALICE", , drop = FALSE], before)

  revised <- officers("ALISE", "D", 1951)
  registry <- transform(revised, uid = before$uid[1])
  utils::write.csv(registry, f$registry, row.names = FALSE, na = "")
  write_officer_parquet(revised, f$stage)
  corrected <- collect_lookup(f, registry_path = f$registry)
  expect_equal(unique(corrected$uid), before$uid[1])
  expect_equal(corrected$uid_reason[!is.na(corrected$middle_initial)], "registered_alias")

  # A registry accepts only 16-character UIDs, in either letter case.
  registry$uid <- toupper(before$uid[1])
  utils::write.csv(registry, f$registry, row.names = FALSE, na = "")
  expect_equal(unique(collect_lookup(f, registry_path = f$registry)$uid), before$uid[1])
  registry$uid <- "002cce80ec60e2102fe485d1003de7776ed144cdf8069aec942a1f7daf67be67"
  utils::write.csv(registry, f$registry, row.names = FALSE, na = "")
  expect_error(collect_lookup(f, registry_path = f$registry), "valid UID")
})

test_that("CLEAR separates employee numbers while evidence can support middle variants", {
  f <- fixture()
  staged <- rbind(
    officers(
      c(rep("PAIR", 3), rep("ALIAS", 2), rep("UNSUPPORTED", 2), rep("SUSPECT", 2), "SAME",
        rep("SPLIT", 3), rep("COLLIDE", 2)),
      c("K", "T", NA, "B", "P", "B", "P", "B", NA, "D", "K", "T", "X", "B", "P"),
      1960
    ),
    # Undated aliases: a token seen on a resolved variant, and an unseen token
    # of a profile whose dated aliases are unresolved.
    officers(c("UNSUPPORTED", "COLLIDE"), c("B", "Q"), NA)
  )
  write_officer_parquet(staged, f$stage)
  utils::write.csv(
    data.frame(
      FIRST_NAME = c("Pair", "Pair", "Alias", "Alias", "Alias", "Same", "Same", "Split", "Split"),
      MIDDLE_NAME = c("K.", "T", "B", "P", "P", "D", "D", "K", "T"),
      LAST_NAME = "EXAMPLE", APPOINTED_DATE = c("06/01/00", "01-Jun-00", rep("2000/06/01", 7)),
      BIRTH_YEAR = 1960, EMPLOYEE_NO = c("1", "2", "3", "3", "3", "4", "5", "7", "8")
    ), f$clear, row.names = FALSE
  )
  utils::write.csv(
    data.frame(
      first_name = c("Pair", "Pair", "Suspect", "Suspect", "Collide", "Collide"),
      middle_initial = c("K", "T", "B", NA, "B", "P"), last_name = "EXAMPLE",
      appointed_date = "2000/06/01", birth_year = "1960.0",
      UID = c("Z1", "Z2", "Z3", "Z4", "Z5", "Z6")
    ), f$supplemental, row.names = FALSE, na = ""
  )
  map <- collect_lookup(f, clear_path = f$clear, supplemental_path = f$supplemental)

  pair <- map[map$first_name == "PAIR", ]
  expect_equal(length(unique(stats::na.omit(pair$uid))), 2L)
  expect_equal(pair$uid_status[is.na(pair$middle_initial)], "ambiguous")
  expect_equal(pair$uid_reason[is.na(pair$middle_initial)], "conflicting_clear_employees")
  alias <- map[map$first_name == "ALIAS", ]
  expect_true(all(!is.na(alias$uid)))
  expect_equal(length(unique(alias$uid)), 1L)
  # Unverified middle-initial variants, the blank alias and an undated alias
  # share the UID the profile would have with a single token.
  unsupported <- map[map$first_name == "UNSUPPORTED", ]
  write_officer_parquet(officers("UNSUPPORTED", "B", 1960), f$other)
  single <- collect_lookup(f, f$other)
  expect_equal(nrow(unsupported), 4L)
  expect_equal(unique(unsupported$uid), unique(single$uid))
  expect_true(all(unsupported$uid_status == "resolved" & unsupported$uid_reason == "middle_initial_variant"))
  suspect <- map[map$first_name == "SUSPECT", ]
  expect_true(all(is.na(suspect$uid) & suspect$uid_reason == "supplemental_roster_collision"))
  same <- map[map$first_name == "SAME", ]
  expect_true(all(is.na(same$uid) & same$uid_reason == "conflicting_clear_employees"))
  # Two employee numbers still split a profile, and an unverified token
  # stays unresolved.
  split <- map[map$first_name == "SPLIT", ]
  verified <- split$middle_initial %in% c("K", "T")
  expect_equal(length(unique(split$uid[verified])), 2L)
  expect_true(all(split$uid_reason[verified] == "clear_employee"))
  expect_true(all(is.na(split$uid[!verified]) & split$uid_reason[!verified] == "conflicting_clear_employees"))
  # A supplemental roster collision still blocks the variants. The undated
  # unseen token stays unresolved because no dated alias has a UID.
  collide <- map[map$first_name == "COLLIDE", ]
  dated <- !is.na(collide$yob)
  expect_true(all(is.na(collide$uid)))
  expect_true(all(collide$uid_reason[dated] == "supplemental_roster_collision"))
  expect_equal(collide$uid_reason[!dated], "conflicting_middle_initial")
})

test_that("a later middle-initial variant keeps issued UIDs", {
  f <- fixture()
  columns <- c("middle_initial", "yob", "uid", "uid_status", "uid_reason")
  by_alias <- function(map) map[order(map$middle_initial, map$yob, na.last = TRUE), columns]
  write_officer_parquet(officers("LATER", "B", 1960), f$stage)
  single <- by_alias(collect_lookup(f))
  expect_equal(single$uid_reason, c("officer_profile", "missing_middle_initial"))

  # A second token keeps the UID. Without verifying evidence, the strict rule
  # would leave every alias unresolved, so all of them are variants.
  write_officer_parquet(officers("LATER", c("B", "P"), 1960), f$stage)
  pair <- by_alias(collect_lookup(f))
  expect_equal(unique(pair$uid), unique(single$uid))
  expect_true(all(pair$uid_reason == "middle_initial_variant"))

  # Further dated and undated variants change no alias that already resolved.
  write_officer_parquet(officers("LATER", c("B", "P", "Q", "R"), c(1960, 1960, 1960, NA)), f$stage)
  more <- by_alias(collect_lookup(f))
  kept <- paste(more$middle_initial, more$yob) %in% paste(pair$middle_initial, pair$yob)
  earlier <- more[kept, ]
  row.names(earlier) <- row.names(pair) <- NULL
  expect_equal(earlier, pair)
  expect_equal(unique(more$uid), unique(single$uid))
  expect_true(all(more$uid_reason[!kept] == "middle_initial_variant"))

  # A CLEAR-verified alias keeps its reason when an unverified token arrives.
  utils::write.csv(data.frame(
    FIRST_NAME = "Later", MIDDLE_NAME = "B", LAST_NAME = "EXAMPLE",
    APPOINTED_DATE = "2000-06-01", BIRTH_YEAR = 1960, EMPLOYEE_NO = "9"
  ), f$clear, row.names = FALSE)
  write_officer_parquet(officers("LATER", "B", 1960), f$stage)
  verified <- by_alias(collect_lookup(f, clear_path = f$clear))
  write_officer_parquet(officers("LATER", c("B", "P"), 1960), f$stage)
  variant <- by_alias(collect_lookup(f, clear_path = f$clear))
  expect_equal(variant$uid[variant$middle_initial %in% "B"], verified$uid[verified$middle_initial %in% "B"])
  expect_equal(variant$uid_reason[variant$middle_initial %in% "B"], "clear_employee")
  expect_equal(unique(variant$uid), unique(verified$uid))
  expect_equal(variant$uid_reason[!variant$middle_initial %in% "B"], rep("middle_initial_variant", 2))

  # A registry UID on one token and a different CLEAR UID on another are
  # evidence of two people, so the other aliases stay unresolved.
  utils::write.csv(transform(officers("LATER", "B", 1960), uid = "00000000000000aa"),
                   f$registry, row.names = FALSE)
  utils::write.csv(data.frame(
    FIRST_NAME = "Later", MIDDLE_NAME = "P", LAST_NAME = "EXAMPLE",
    APPOINTED_DATE = "2000-06-01", BIRTH_YEAR = 1960, EMPLOYEE_NO = "9"
  ), f$clear, row.names = FALSE)
  write_officer_parquet(officers("LATER", c("B", "P", "Q"), 1960), f$stage)
  mixed <- by_alias(collect_lookup(f, clear_path = f$clear, registry_path = f$registry))
  expect_equal(mixed$uid_reason, c("registered_alias", "clear_employee",
                                   "conflicting_middle_initial", "conflicting_middle_initial"))
  expect_equal(mixed$uid[1], "00000000000000aa")
  expect_true(mixed$uid[2] != mixed$uid[1] && all(is.na(mixed$uid[3:4])))
})

test_that("single-profile CLEAR corroboration preserves a UID and a registry carries it across corrections", {
  f <- fixture()
  original <- officers("Original", "G", 1960)
  corrected <- officers("Corrected", "J", 1961, "2000-06-02")
  write_officer_parquet(original, f$stage)
  prior <- collect_lookup(f)$uid[1]

  witness <- data.frame(
    FIRST_NAME = c("Original", "Corrected"), MIDDLE_NAME = c("G", "J"),
    LAST_NAME = "EXAMPLE", APPOINTED_DATE = c("2000-06-01", "2000-06-02"),
    BIRTH_YEAR = c(1960, 1961), EMPLOYEE_NO = "600"
  )
  utils::write.csv(witness[1, ], f$clear, row.names = FALSE)
  expect_equal(unique(collect_lookup(f, clear_path = f$clear)$uid), prior)

  write_officer_parquet(rbind(original, corrected), f$stage)
  utils::write.csv(witness, f$clear, row.names = FALSE)
  linked <- collect_lookup(f, clear_path = f$clear)
  expect_true(length(unique(linked$uid)) == 1L && !is.na(linked$uid[1]))
  utils::write.csv(transform(original, uid = prior), f$registry, row.names = FALSE)
  reviewed <- collect_lookup(f, clear_path = f$clear, registry_path = f$registry)
  expect_equal(unique(reviewed$uid), prior)
})

test_that("undated aliases resolve only when their name and appointment date have one birth year", {
  f <- fixture()
  staged <- officers(c("MULTIPLE", "MULTIPLE", "MULTIPLE", "UNKNOWN", "DIFF", "DIFF"),
    c("A", "A", NA, "C", "F", "G"), c(1959, 1960, NA, NA, 1959, NA))
  write_officer_parquet(staged, f$stage)
  map <- collect_lookup(f)
  expect_equal(map$uid_reason[map$first_name == "MULTIPLE" & is.na(map$yob)], "multiple_birth_years")
  expect_equal(map$uid_status[map$first_name == "UNKNOWN"], "unmatched")
  expect_equal(map$uid_reason[map$first_name == "UNKNOWN"], "missing_birth_year")
  # An unseen undated token joins the dated profile when every dated alias
  # shares one UID.
  diff <- map[map$first_name == "DIFF", ]
  expect_equal(diff$uid_reason[is.na(diff$yob)], "middle_initial_variant")
  expect_equal(unique(diff$uid), diff$uid[diff$middle_initial %in% "F"])
})

test_that("exact and asof joins normalize consistently and preserve ties and reasons", {
  f <- fixture()
  staged <- rbind(
    officers("Morgan", "H", 1960, "2000-01-01"),
    officers("Morgan", "H", 1960, "2000-03-01"),
    officers("Morgan", "H", 1963, "2001-06-01"),
    officers("Unique", "K", 1960),
    officers("Yearless", "J", NA_integer_),
    officers("AliasYear", "J", c(1960, NA))
  )
  write_officer_parquet(staged, f$stage)
  officer$generate_key(f$stage, uid_key_path = f$key)$collect()$write_parquet(f$lookup)

  warrants <- data.frame(
    row = 1:7, first_name = c("morgan", " unique ", "new", " ", "Yearless", "AliasYear", "Unique"),
    middle_initial = c(" h.", " k.", "D", "K", "J", "J", "K"),
    last_name = " example ", appointed_year = 2000L, yob = c(rep(1960L, 4), rep(NA_integer_, 3))
  )
  write_officer_parquet(warrants, f$other)
  exact <- as.data.frame(uid$join(f$other,
    on = c("first_name", "last_name", "middle_initial", "appointed_year", "yob"),
    officer_path = f$lookup)$collect())
  exact <- exact[order(exact$row), ]
  expect_equal(exact$uid_status,
    c("ambiguous", "resolved", "unmatched", "unmatched", "unmatched", "resolved", "unmatched"))
  expect_equal(exact$uid_reason,
    c("multiple_uid_candidates", "officer_profile", "no_officer_candidate", "incomplete_officer_key",
      "missing_birth_year", "unique_birth_year", "no_officer_candidate"))
  expect_true(is.na(exact$appointed[1]))

  contacts <- data.frame(
    row = 1:8, first_name = c(rep(" morgan ", 4), "unique", "Yearless", "nobody", " "),
    last_name = "example", yob_lower = c(1960L, 1961L, 1963L, 1964L, NA, 1960L, 1960L, 1960L)
  )
  write_officer_parquet(contacts, f$other)
  asof <- as.data.frame(uid$join_asof(f$other,
    by = c("first_name", "last_name"), tolerance = 1L, officer_path = f$lookup)$collect())
  asof <- asof[order(asof$row), ]
  expect_equal(asof$uid_status,
    c("ambiguous", "unmatched", "resolved", "unmatched", "resolved", "unmatched", "unmatched", "unmatched"))
  expect_equal(asof$uid_reason,
    c("multiple_uid_candidates", "no_birth_year_in_range", "officer_aliases", "no_birth_year_in_range",
      "unique_officer_without_birth_year", "missing_birth_year", "no_officer_candidate", "incomplete_officer_key"))
  expect_equal(names(asof), c("row", "uid", "uid_status", "uid_reason"))
})
