options(box.path = normalizePath(if (file.exists("proc/officer.R")) "." else ".."))
box::use(
  polars[pl], proc/officer, proc/parquet, proc/spec, proc/uid,
  testthat[expect_equal, expect_error, expect_identical, expect_true, test_that]
)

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

test_that("undated aliases resolve only when their name and appointment date have one birth year or UID", {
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

test_that("an undated alias takes the one UID that a merge gives several birth years", {
  f <- fixture()
  # Profiles that differ only in birth year: two, and three. Undated aliases
  # of the dated token, without a token and with a token seen on neither. A
  # profile whose aliases a supplemental collision leaves unresolved, and
  # profiles whose merged side has a middle-initial variant. ONCE has the
  # same aliases with one birth year.
  staged <- rbind(
    officers("TWICE", c("A", "A", "A", NA, "Z"), c(1959, 1960, NA, NA, NA)),
    officers("THRICE", "A", c(1958, 1959, 1960, NA)),
    officers("HALF", "A", c(1959, 1960, NA)),
    officers("VARIANT", c("A", "B", "C", "A"), c(1959, 1960, 1960, NA)),
    officers("ONCE", c("B", "C", "B"), c(1960, 1960, NA))
  )
  write_officer_parquet(staged, f$stage)
  utils::write.csv(data.frame(
    first_name = "Half", middle_initial = "A", last_name = "EXAMPLE", appointed_date = "2000/06/01",
    birth_year = "1960", UID = c("Z1", "Z2")
  ), f$supplemental, row.names = FALSE)
  undated <- function(map, first) {
    rows <- map[map$first_name == first & is.na(map$yob), ]
    rows[order(rows$middle_initial, na.last = TRUE), c("middle_initial", "uid", "uid_status", "uid_reason")]
  }
  unresolved <- function(map, first) {
    rows <- undated(map, first)
    all(is.na(rows$uid) & rows$uid_reason == "multiple_birth_years")
  }
  uid_of <- function(map, first, birth) unique(map$uid[map$first_name == first & map$yob %in% birth])
  apart <- collect_lookup(f, supplemental_path = f$supplemental)
  for (first in c("TWICE", "THRICE", "HALF", "VARIANT")) expect_true(unresolved(apart, first))
  expect_true(is.na(uid_of(apart, "HALF", 1960)))

  # The registry merges the 1960 profiles into the 1959 ones, and for VARIANT
  # binds only the middle initial B, as it does for ONCE.
  kept <- vapply(c("TWICE", "THRICE", "HALF", "VARIANT"), function(first) uid_of(apart, first, 1959), "")
  merge <- transform(officers(c("TWICE", "THRICE", "VARIANT", "ONCE"), c("A", "A", "B", "B"), 1960),
                     uid = c(kept[-3], "00000000000000cc"))
  utils::write.csv(merge, f$registry, row.names = FALSE)
  merged <- collect_lookup(f, supplemental_path = f$supplemental, registry_path = f$registry)
  twice <- undated(merged, "TWICE")
  expect_equal(twice$uid, rep(kept[["TWICE"]], 3))
  expect_equal(twice$uid_status, rep("resolved", 3))
  # The dated token and the alias without one take the UID through the dated
  # aliases. A token seen on neither profile is a middle-initial variant.
  expect_equal(twice$uid_reason, c("multiple_birth_years_one_uid", "middle_initial_variant",
                                   "multiple_birth_years_one_uid"))
  # Another UID, or an unresolved dated alias, among the birth years.
  for (first in c("THRICE", "HALF")) expect_true(unresolved(merged, first))
  # With a variant among the dated aliases, the undated alias is a variant
  # too, although its token is that of the other profile's verified alias.
  expect_equal(unique(merged$uid[merged$first_name == "VARIANT"]), kept[["VARIANT"]])
  expect_equal(merged$uid_reason[merged$first_name == "VARIANT" & merged$middle_initial %in% "C"],
               "middle_initial_variant")
  expect_equal(undated(merged, "VARIANT")$uid_reason, "middle_initial_variant")
  # With one birth year, the undated alias of the verified token is not.
  expect_equal(merged$uid_reason[merged$first_name == "ONCE" & merged$middle_initial %in% "C"],
               "middle_initial_variant")
  expect_equal(undated(merged, "ONCE")$uid_reason, "unique_birth_year")

  # An undated registry row decides as it does with one birth year.
  for (uid in c(kept[["TWICE"]], "00000000000000bb")) {
    utils::write.csv(rbind(merge, transform(officers("TWICE", "A", NA), uid = uid)), f$registry,
                     row.names = FALSE, na = "")
    reviewed <- undated(collect_lookup(f, supplemental_path = f$supplemental, registry_path = f$registry),
                        "TWICE")
    same <- uid == kept[["TWICE"]]
    expect_equal(reviewed$uid[1], if (same) uid else NA_character_)
    expect_equal(reviewed$uid_reason, c(if (same) "registered_alias" else "conflicting_registry",
                                        "middle_initial_variant", "multiple_birth_years_one_uid"))
  }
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

test_that("the lookup records the sources of each alias and those that support its officer", {
  f <- fixture()
  write_officer_parquet(rbind(officers("ALICE", "D", 1950), officers("CARL", "M", 1960)), f$stage)
  write_officer_parquet(rbind(
    officers("ALICE", "D", 1950), officers("BEA", "F", 1945, "1975-01-01"),
    transform(officers("ERIN", "R", 1970), first_name = NA_character_)
  ), f$other)
  # CLEAR has ALICE with another birth year, a profile in no source.
  utils::write.csv(data.frame(
    FIRST_NAME = "Alice", MIDDLE_NAME = "D", LAST_NAME = "EXAMPLE", APPOINTED_DATE = "2000-06-01",
    BIRTH_YEAR = 1951, EMPLOYEE_NO = "1"
  ), f$clear, row.names = FALSE)
  utils::write.csv(transform(officers("DORA", "K", 1955), uid = "00000000000000dd"),
                   f$registry, row.names = FALSE)
  paths <- c(assignment = f$stage, arrest = f$other)
  map <- collect_lookup(f, paths, clear_path = f$clear, registry_path = f$registry)

  expect_identical(names(map)[10:11], c("sources", "uid_sources"))
  alias <- function(first, middle, birth) {
    which(map$first_name %in% first & map$middle_initial %in% middle & map$yob %in% birth)
  }
  expect_sources <- function(first, middle, birth, sources, uid_sources) {
    i <- alias(first, middle, birth)
    expect_equal(length(i), 1L)
    expect_identical(as.character(map$sources[[i]]), sources)
    expect_identical(as.character(map$uid_sources[[i]]), uid_sources)
  }
  # Sorted source names; the alias without a middle initial is derived. The
  # officer's sources leave the labels out.
  expect_sources("ALICE", "D", 1950, c("arrest", "assignment"), c("arrest", "assignment"))
  expect_sources("ALICE", NA, 1950, "derived", c("arrest", "assignment"))
  expect_sources("BEA", "F", 1945, "arrest", "arrest")
  expect_sources("CARL", "M", 1960, "assignment", "assignment")
  # Aliases from the evidence files are labelled by origin. Officers that
  # no source supports have no sources.
  expect_sources("ALICE", "D", 1951, "clear", character())
  expect_sources("ALICE", NA, 1951, "derived", character())
  expect_sources("DORA", "K", 1955, "registry", character())
  # An alias without a UID keeps its own sources.
  unresolved <- which(is.na(map$first_name))
  expect_true(is.na(map$uid[unresolved]))
  expect_identical(as.character(map$uid_sources[[unresolved]]), "arrest")
  expect_true(all(unlist(map$sources) %in% c(names(paths), officer$labels())))
  expect_true(all(unlist(map$uid_sources) %in% names(paths)))
  expect_identical(spec$officer_labels(), officer$labels())

  # The sources change no other column. Unnamed paths are named by their files.
  plain <- collect_lookup(f, unname(paths), clear_path = f$clear, registry_path = f$registry)
  expect_equal(plain[1:9], map[1:9])
  expect_identical(sort(unique(unlist(plain$sources))),
                   sort(c("derived", "clear", "registry", "stage", "other")))
})

test_that("a source named in `complete` adds its complete aliases and none of its incomplete ones", {
  f <- fixture()
  undated <- function(rows) transform(rows, appointed = as.Date(NA))
  # An existing-style source: a complete alias and an alias without an
  # appointment date.
  write_officer_parquet(rbind(officers("ALICE", "D", 1950), undated(officers("ALICE", "D", 1950))), f$stage)
  # A source of complete aliases, a known one and one of a new profile, and
  # of incomplete ones: the other source's alias without an appointment
  # date, one with a new name and birth year and no appointment date, and one
  # without a first name.
  accused <- rbind(
    officers("ALICE", "D", 1950), officers("GWEN", "H", 1965, "2003-02-01"),
    undated(officers(c("ALICE", "HANK"), "D", c(1950, 1970))),
    transform(officers("IRIS", "K", 1975), first_name = NA_character_)
  )
  write_officer_parquet(accused, f$other)
  paths <- c(arrest = f$stage, complaint_accused = f$other)
  map <- collect_lookup(f, paths, complete = "complaint_accused")

  # The same lookup as from the source's complete aliases alone, named alike.
  write_officer_parquet(accused[1:2, ], f$other)
  expect_equal(map, collect_lookup(f, paths))
  # The incomplete aliases add no row, and the one that the other source has
  # keeps only that source.
  expect_false(any(map$first_name %in% c("HANK", NA)))
  shared <- which(map$first_name %in% "ALICE" & is.na(map$appointed))
  expect_equal(length(shared), 1L)
  expect_identical(as.character(map$sources[[shared]]), "arrest")
  expect_equal(map$uid_reason[shared], "incomplete_officer_key")
  # The complete aliases resolve, and each officer's sources name it.
  gwen <- map[map$first_name %in% "GWEN", ]
  expect_true(nrow(gwen) == 2L && all(!is.na(gwen$uid)))
  expect_identical(lapply(gwen$uid_sources, as.character), rep(list("complaint_accused"), 2))
  alice <- map[map$first_name %in% "ALICE" & !is.na(map$appointed), ]
  expect_identical(lapply(alice$uid_sources, as.character), rep(list(c("arrest", "complaint_accused")), 2))
})

test_that("a lookup source not named in `complete` still records its incomplete aliases", {
  f <- fixture()
  rows <- rbind(
    officers("ALICE", "D", 1950), transform(officers("ALICE", "D", 1950), appointed = as.Date(NA)),
    transform(officers("IRIS", "K", 1975), first_name = NA_character_)
  )
  write_officer_parquet(rows, f$stage)
  write_officer_parquet(officers("GWEN", "H", 1965), f$other)
  for (complete in list(character(), "complaint_accused")) {
    map <- collect_lookup(f, c(arrest = f$stage, complaint_accused = f$other), complete = complete)
    incomplete <- is.na(map$first_name) | is.na(map$appointed)
    expect_equal(sum(incomplete), 2L)
    expect_true(all(is.na(map$uid[incomplete]) & map$uid_reason[incomplete] == "incomplete_officer_key"))
    expect_identical(lapply(map$sources[incomplete], as.character), rep(list("arrest"), 2))
  }
})

test_that("a lookup source without every key column stops the lookup, naming it", {
  f <- fixture()
  write_officer_parquet(officers("ALICE", "D", 1950), f$stage)
  write_officer_parquet(data.frame(first_name = "FRAN", last_name = "EXAMPLE"), f$other)
  expect_error(collect_lookup(f, c(assignment = f$stage, contact = f$other)),
               "lookup source `contact` has no column `middle_initial`, `appointed`, `yob`")
})

test_that("the lookup with its source lists is written identically from any path order", {
  f <- fixture()
  write_officer_parquet(officers(c("ALICE", "ALICE", "BEA"), c("D", NA, "F"), c(1950, 1950, 1945)), f$stage)
  write_officer_parquet(officers(c("BEA", "ALICE"), c("F", "D"), c(1945, 1950)), f$other)
  out <- replicate(2, tempfile(fileext = ".parquet"))
  on.exit(unlink(out))
  write <- function(paths, path) {
    parquet$write(officer$generate_key(paths, uid_key_path = f$key), path, spec$officer_order())
  }
  write(c(stop = f$stage, arrest = f$other), out[[1]])
  write(c(arrest = f$other, stop = f$stage), out[[2]])
  expect_identical(unname(tools::md5sum(out[[2]])), unname(tools::md5sum(out[[1]])))
  written <- as.data.frame(pl$read_parquet(out[[1]]))
  expect_identical(lapply(written$uid_sources, as.character),
                   rep(list(c("arrest", "stop")), 4))
})

# Aliases with the placeholder name of roster p058155, before normalizing.
placeholder <- function(middle, birth, date = "2000-06-01") {
  transform(officers("Police", middle, birth, date), last_name = " officer ")
}

test_that("an alias with a placeholder name gets no UID and changes no other alias", {
  f <- fixture()
  # CLEAR has an observed placeholder alias and another one.
  utils::write.csv(data.frame(
    FIRST_NAME = "Police", MIDDLE_NAME = c("A", "Z"), LAST_NAME = "Officer",
    APPOINTED_DATE = "2000-06-01", BIRTH_YEAR = 1960, EMPLOYEE_NO = c("9", "10")
  ), f$clear, row.names = FALSE)
  real <- officers("REAL", c("C", NA), c(1960, NA))
  write_officer_parquet(real, f$stage)
  alone <- collect_lookup(f, c(roster = f$stage), clear_path = f$clear)
  # Two placeholder aliases share the real officer's appointment date and
  # birth year but have different middle initials. An undated one would
  # otherwise join them, and one has no appointment date.
  staged <- rbind(real, placeholder(c("A", "B", "A"), c(1960, 1960, NA)), placeholder(NA, 1960, NA))
  write_officer_parquet(staged, f$stage)
  map <- collect_lookup(f, c(roster = f$stage), clear_path = f$clear)

  # The CLEAR rows add no alias.
  named <- map$first_name == "POLICE" & map$last_name == "OFFICER"
  expect_equal(sum(named), 4L)
  stand_in <- map[named, ]
  expect_true(all(is.na(stand_in$uid)))
  expect_true(all(stand_in$uid_status == "unmatched" & stand_in$uid_reason == "placeholder_name"))
  # Each alias is its own row, and none is derived without a middle initial.
  expect_equal(sum(!is.na(stand_in$yob) & !is.na(stand_in$appointed)), 2L)
  expect_true(all(!is.na(stand_in$middle_initial) | is.na(stand_in$appointed)))
  expect_identical(lapply(stand_in$sources, as.character), rep(list("roster"), 4))
  expect_identical(lapply(stand_in$uid_sources, as.character), rep(list("roster"), 4))
  # A placeholder name takes precedence over an incomplete key.
  expect_equal(stand_in$uid_reason[is.na(stand_in$appointed)], "placeholder_name")

  # The real officer's aliases are those of a lookup without the placeholders.
  kept <- map[!named, ]
  row.names(kept) <- row.names(alone) <- NULL
  expect_equal(kept, alone)
})

test_that("a registry row with a placeholder name stops the lookup", {
  f <- fixture()
  write_officer_parquet(rbind(officers("REAL", "C", 1960), placeholder("A", 1960)), f$stage)
  utils::write.csv(transform(placeholder("A", 1960), uid = "00000000000000aa"), f$registry,
                   row.names = FALSE)
  expect_error(collect_lookup(f, registry_path = f$registry),
               "registry binds the placeholder name POLICE OFFICER")
})

test_that("an event row keyed on a placeholder alias is unmatched, and its star and date can resolve it", {
  f <- fixture()
  # A real officer whose last name is the placeholder's, so the star + date
  # rule can keep it as a holder, and one with another last name.
  staged <- rbind(
    placeholder(c("A", "B"), 1960), transform(officers("ALEX", "D", 1970), last_name = "OFFICER"),
    officers("REAL", "C", 1960)
  )
  write_officer_parquet(staged, f$stage)
  officer$generate_key(c(roster = f$stage), uid_key_path = f$key)$collect()$write_parquet(f$lookup)
  map <- as.data.frame(pl$read_parquet(f$lookup))
  holder <- map$uid[map$first_name %in% "ALEX" & map$middle_initial %in% "D"]
  other <- map$uid[map$first_name %in% "REAL" & map$middle_initial %in% "C"]
  history <- file.path(dirname(f$lookup), "badge.parquet")
  badge_rows(list(list("500", holder, "2010-01-01", "2010-12-31"),
                  list("600", other, "2010-01-01", "2010-12-31")))$write_parquet(history)

  # Rows keyed on one placeholder alias: without a star, with the holder's
  # star, and with a star held by an officer of another last name.
  events <- transform(placeholder(rep("a.", 3), 1960), row = 1:3, star = c(NA, "500", "600"),
                      date = as.Date("2010-05-01"))
  write_officer_parquet(events, f$other)
  plain <- as.data.frame(uid$join(f$other, officer_path = f$lookup)$sort("row")$collect())
  expect_true(all(is.na(plain$uid)))
  expect_equal(plain$uid_status, rep("unmatched", 3))
  expect_equal(plain$uid_reason, rep("placeholder_name", 3))

  badged <- as.data.frame(uid$join(f$other, officer_path = f$lookup, badge_path = history,
                                   badge_dates = "date")$sort("row")$collect())
  expect_equal(badged$uid, c(NA, holder, NA))
  expect_equal(badged$uid_status, c("unmatched", "resolved", "unmatched"))
  expect_equal(badged$uid_reason, c("placeholder_name", "badge_date", "placeholder_name"))
})
