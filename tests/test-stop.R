box::use(polars[pl], proc/utility[expand_officer_roles])

testthat::test_that("repeated stop card IDs retain each source record's own officers", {
  source <- pl$DataFrame(
    uid_contact = c("shared", "shared", "shared"),
    street = c("MAIN", "OTHER", "OTHER"),
    first.last_name = c("ALPHA", "BETA", "BETA"),
    first.star = c("001", "002", "002"),
    second.last_name = c("GAMMA", NA_character_, NA_character_),
    second.star = c("003", NA_character_, NA_character_)
  )
  rows <- expand_officer_roles(source$lazy(), names(source))$
    sort("street", "role")$
    collect() |>
    as.data.frame()
  testthat::expect_identical(rows$uid_contact, rep("shared", 4L))
  testthat::expect_identical(rows$street, c("MAIN", "MAIN", "OTHER", "OTHER"))
  testthat::expect_identical(rows$role, c("first", "second", "first", "first"))
  testthat::expect_identical(rows$last_name, c("ALPHA", "GAMMA", "BETA", "BETA"))
  testthat::expect_identical(rows$star, c("001", "003", "002", "002"))
})
