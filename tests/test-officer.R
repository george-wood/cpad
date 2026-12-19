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

# A lookup of normalized aliases for the rule that rules out later hires,
# as `officer$generate_key()` stores them: namesakes appointed before and
# after the rows' dates. u6 has a later alias of its reappointment and an
# earlier one; the unresolved aliases of JO EVANS and RAY FOX are disputed,
# the first without an appointment date.
hires <- function() {
  frame <- data.frame(
    first_name = c("KIM", "KIM", "LEE", "PAT", "PAT", "SAM", "SAM", "SAM", "JO", "JO", "RAY", "RAY", "MAX", "MAX"),
    middle_initial = c(NA, NA, NA, NA, NA, NA, "Q", NA, NA, "Z", NA, "Z", NA, NA),
    last_name = c("ADAMS", "ADAMS", "BAKER", "CRUZ", "CRUZ", "DIAZ", "DIAZ", "DIAZ", "EVANS", "EVANS", "FOX", "FOX",
                  "GRAY", "GRAY"),
    appointed = as.Date(c("2000-01-01", "2022-01-01", "2023-06-01", "2021-01-01", "2022-01-01", "2015-01-01",
                          "1995-01-01", "2010-01-01", "2000-01-01", NA, "2000-01-01", "2021-01-01", "1990-01-01",
                          "2021-01-01")),
    yob = c(1970L, 1970L, 1980L, 1975L, 1976L, 1975L, 1975L, 1975L, 1960L, 1960L, 1961L, 1961L, 1965L, 1962L),
    uid = c(id16(1), id16(2), id16(3), id16(4), id16(5), id16(6), id16(6), id16(7), id16(8), NA, id16(9), NA,
            id16(10), id16(11)),
    uid_reason = c(rep("officer_profile", 9), "conflicting_middle_initial", "officer_profile",
                   "conflicting_middle_initial", "officer_profile", "officer_profile"),
    uid_status = c(rep("resolved", 9), "ambiguous", "resolved", "ambiguous", "resolved", "resolved")
  )
  pl$DataFrame(!!!as.list(frame))
}

# Rows named by first and last name alone, dated by `on_date`.
hired_rows <- function() {
  data.frame(
    row = 1:8,
    first_name = c("kim", "KIM", "KIM", "LEE", "PAT", "SAM", "JO", "RAY"),
    last_name = c("ADAMS", "ADAMS", "ADAMS", "BAKER", "CRUZ", "DIAZ", "EVANS", "FOX"),
    on_date = as.Date(c("2015-05-01", "2023-01-01", NA, "2010-01-01", "2015-01-01", "2005-01-01", "2010-01-01",
                        "2010-01-01")),
    record = sprintf("r%d", 1:8)
  )
}

test_that("a key without the appointment date rules out the officers appointed after the row's date", {
  f <- fixture()
  hires()$write_parquet(f$lookup)
  write_officer_parquet(hired_rows(), f$other)
  key <- c("first_name", "last_name")
  joined <- function(...) {
    out <- as.data.frame(uid$join(f$other, key, officer_path = f$lookup, ...)$collect())
    out[order(out$row), ]
  }
  ruled <- joined(appointed_by = "on_date")
  # 1: the namesake appointed later is ruled out. 2: both were appointed by
  # then. 3: no date. 4: the one candidate, appointed later, stays. 5: both
  # were appointed later, so both stay. 6: u6 was first appointed in 1995, by
  # its earlier alias. 7: a disputed alias without a date stays. 8: a
  # disputed alias appointed later is ruled out.
  expect_equal(ruled$uid, c(id16(1), NA, NA, id16(3), NA, id16(6), NA, id16(9)))
  expect_equal(ruled$uid_status, c("resolved", "ambiguous", "ambiguous", "resolved", "ambiguous", "resolved",
                                   "ambiguous", "resolved"))
  expect_equal(ruled$uid_reason, c(uid$later_hires_reason, "multiple_uid_candidates", "multiple_uid_candidates",
                                   "officer_profile", "multiple_uid_candidates", uid$later_hires_reason,
                                   "disputed_officer_candidates", uid$later_hires_reason))
  expect_identical(uid$later_hires_reason, "later_hires_ruled_out")
  # A resolved row takes the appointment date of its officer's aliases as of
  # its date; the source keeps its columns and gains no other.
  expect_equal(ruled$appointed, as.Date(c("2000-01-01", NA, NA, "2023-06-01", NA, NA, NA, "2000-01-01")))
  expect_identical(names(ruled), c("row", "on_date", "record", "uid", "uid_status", "uid_reason", "appointed"))
  # Without `appointed_by` every candidate stays.
  plain <- joined()
  expect_equal(plain$uid, c(NA, NA, NA, id16(3), NA, NA, NA, NA))
  # The date can come from another table, by the record's key.
  dates <- file.path(dirname(f$lookup), "dates.parquet")
  pl$DataFrame(record = sprintf("r%d", 1:8), when = hired_rows()$on_date)$write_parquet(dates)
  write_officer_parquet(hired_rows()[names(hired_rows()) != "on_date"], f$other)
  elsewhere <- joined(appointed_by = list(path = dates, column = "when", by = "record"))
  expect_equal(elsewhere$uid, ruled$uid)
  expect_equal(elsewhere$uid_reason, ruled$uid_reason)
  expect_identical(names(elsewhere), c("row", "record", "uid", "uid_status", "uid_reason", "appointed"))
  # A key with the appointment date rules out later hires by itself, so the
  # rule leaves it alone.
  dated <- transform(hired_rows(), appointed = as.Date("2000-01-01"))
  write_officer_parquet(dated, f$other)
  with_date <- c(key, "appointed")
  expect_equal(as.data.frame(uid$join(f$other, with_date, officer_path = f$lookup, appointed_by = "on_date")$collect()),
               as.data.frame(uid$join(f$other, with_date, officer_path = f$lookup)$collect()))
})

test_that("the star + date fallback comes before ruling out later hires", {
  f <- fixture()
  hires()$write_parquet(f$lookup)
  rows <- transform(hired_rows(), star = c("700", NA, NA, NA, NA, "800", NA, "900"))
  write_officer_parquet(rows, f$other)
  # u2, first appointed in 2022, holds star 700 in 2015; u6 holds star 800 in
  # 2005; nobody holds star 900.
  history <- file.path(dirname(f$lookup), "badge.parquet")
  badge_rows(list(list("700", id16(2), "2014-01-01", "2016-12-31"),
                  list("800", id16(6), "2004-01-01", "2006-12-31")))$write_parquet(history)
  key <- c("first_name", "last_name")
  out <- as.data.frame(uid$join(f$other, key, officer_path = f$lookup, badge_path = history,
                                badge_dates = "on_date", appointed_by = "on_date")$collect())
  out <- out[order(out$row), ]
  # 1: the star resolves the row to its holder, whom the date would rule out.
  # 6: the star resolves it to the officer the date would leave. 8: without a
  # holder of its star, the date resolves it.
  expect_equal(out$uid, c(id16(2), NA, NA, id16(3), NA, id16(6), NA, id16(9)))
  expect_equal(out$uid_reason, c("badge_date", "multiple_uid_candidates", "multiple_uid_candidates",
                                 "officer_profile", "multiple_uid_candidates", "badge_date",
                                 "disputed_officer_candidates", uid$later_hires_reason))
  # A row the star resolves takes the appointment date its officer's aliases
  # share (u6 has two), and a row the date resolves that of its officer's
  # aliases as of its date.
  expect_equal(out$appointed, as.Date(c("2022-01-01", NA, NA, "2023-06-01", NA, NA, NA, "2000-01-01")))
  expect_identical(names(out), c("row", "on_date", "record", "star", "uid", "uid_status", "uid_reason",
                                 "appointed"))
  # The checks' rerun of the fallback sees the outcome of all the candidates.
  assessed <- as.data.frame(uid$badge_outcomes(f$other, key, "on_date", history, f$lookup)$collect())
  assessed <- assessed[order(assessed$row), ]
  expect_equal(assessed$row, c(1L, 6L, 8L))
  expect_equal(assessed$uid_status, rep("ambiguous", 3))
  expect_equal(assessed$.badge_outcome, c("resolved", "resolved", "no_holder"))
  expect_equal(assessed$.badge_uid, c(id16(2), id16(6), NA))
})

test_that("the asof join rules out later hires too, also where one is the nearest birth year", {
  f <- fixture()
  hires()$write_parquet(f$lookup)
  cards <- data.frame(
    row = 1:4, first_name = c("KIM", "MAX", "MAX", "KIM"), last_name = c("ADAMS", "GRAY", "GRAY", "ADAMS"),
    yob_lower = c(1970L, 1960L, 1960L, 1970L), date = as.Date(c("2015-01-01", "2012-01-01", "2022-01-01", NA))
  )
  write_officer_parquet(cards, f$other)
  joined <- function(...) {
    out <- as.data.frame(uid$join_asof(f$other, by = c("first_name", "last_name"), officer_path = f$lookup, ...)$collect())
    out[order(out$row), ]
  }
  ruled <- joined(appointed_by = "date")
  # 1: the tie of two birth years of 1970 breaks. 2: the nearest birth year
  # is of an officer appointed later, so the farther one resolves. 3: by
  # 2022 both were appointed. 4: no date.
  expect_equal(ruled$uid, c(id16(1), id16(10), id16(11), NA))
  expect_equal(ruled$uid_reason, c(uid$later_hires_reason, uid$later_hires_reason, "officer_profile",
                                   "multiple_uid_candidates"))
  expect_identical(names(ruled), c("row", "date", "uid", "uid_status", "uid_reason"))
  plain <- joined()
  expect_equal(plain$uid, c(NA, id16(11), id16(11), NA))
})

test_that("a source declares appointed_by only on a UID join with a key without the appointment date", {
  base <- list(name = "joined", key = "regular", event = TRUE, order = c("dt", "joined_id"),
               on = c("first_name", "last_name"))
  expect_identical(spec$check_sources(list(c(base, list(appointed_by = "dt"))))[[1L]]$appointed_by, "dt")
  without <- "declares `appointed_by` without a UID join on a key that lacks the appointment date and year"
  for (on in list(officer$key(), c("first_name", "last_name", "appointed_year"), NULL)) {
    declared <- c(base[names(base) != "on"], list(appointed_by = "dt"))
    declared["on"] <- list(on)
    expect_error(spec$check_sources(list(declared)), without, fixed = TRUE)
  }
  expect_error(spec$check_sources(list(modifyList(base, list(key = "none", appointed_by = "dt")))),
               without, fixed = TRUE)
  # A partition needs one key without the date; an asof join its `by`.
  split <- modifyList(base, list(on = NULL, partition = "system", appointed_by = "dt"))
  split$on <- list(a = officer$key(), b = c("first_name", "last_name"))
  expect_identical(spec$check_sources(list(split))[[1L]]$appointed_by, "dt")
  asof <- list(name = "joined", key = "asof", by = c("last_name", "first_name"), event = TRUE, order = "dt",
               appointed_by = "dt")
  expect_identical(spec$check_sources(list(asof))[[1L]]$appointed_by, "dt")
  malformed <- "declares `appointed_by`, which must name one date column"
  for (bad in list(c("a", "b"), list(source = "x", column = "d"), list(source = "x", column = c("d", "e"), by = "k"))) {
    expect_error(spec$check_sources(list(modifyList(base, list(appointed_by = NULL)) |> c(list(appointed_by = bad)))),
                 malformed, fixed = TRUE)
  }
  # A date of another source is found by its unique key or identifier.
  parent <- list(name = "parent", key = "none", event = FALSE, order = "parent_id", unique = "parent_id")
  child <- c(base, list(appointed_by = list(source = "parent", column = "made", by = "parent_id")))
  checked <- spec$check_sources(list(parent, child))
  expect_identical(spec$appointed_by_of(checked[[2L]], checked, root = "r"),
                   list(path = file.path("r", "db/parent.parquet"), column = "made", by = "parent_id"))
  expect_identical(spec$appointed_by_of(checked[[1L]], checked), NULL)
  expect_error(spec$check_sources(list(parent, modifyList(child, list(appointed_by = list(by = "other"))))),
               "which is not the unique key or the identifier of another source", fixed = TRUE)
  expect_error(spec$check_sources(list(child)), "which is not the unique key or the identifier of another source",
               fixed = TRUE)
})

test_that("the sources declare the date that rules out later hires where their key lacks the appointment date", {
  dates <- vapply(Filter(function(s) !is.null(s$appointed_by), spec$sources()), function(s) {
    if (is.list(s$appointed_by)) paste(s$name, s$appointed_by$source, s$appointed_by$column) else
      paste(s$name, s$appointed_by)
  }, character(1))
  expect_identical(dates, c("complaint_accused incident_start", "complaint_witness complaint complaint_date",
                            "contact date", "rank dt_start", "unit dt_start"))
})
