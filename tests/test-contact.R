options(box.path = normalizePath(if (file.exists("proc/spec.R")) "." else ".."))
box::use(import/contact, proc/spec)

testthat::test_that("contact IDs track source records across file enumeration changes", {
  packet <- tempfile("contact-packet-")
  dir.create(packet)
  on.exit(unlink(packet, recursive = TRUE), add = TRUE)
  dir.create(file.path(packet, "more"))

  header <- paste(
    "Contact Date,Time of Stop,Street Number,Street Direction,Street Name,",
    "District,Beat,Contact Type,FirstPOLN,FirstPOFN,FirstPOSex,FirstPORace,",
    "FirstPOAge (on date of stop),SecPOLN,SecPOFN,SecPOSex,SecPORace,",
    "SecPOAge (on date of stop),SubSex,SubRace,SubAge,SubHeight,SubWeight,",
    "SubBuild,SubHair Color,SubHair Style,SubComplexion,SubClothing Description",
    sep = ""
  )
  record <- paste(
    "2014-01-01,12:00:00,123,N,EXAMPLE,1,100,TEST,ALPHA,A,M,TEST,35,",
    "BETA,B,F,TEST,31,F,TEST,25,65,130,TEST,TEST,TEST,TEST,TEST",
    sep = ""
  )
  first <- file.path(packet, "packet_2014.csv")
  second <- file.path(packet, "more", "packet_2014.csv")
  modern_2015 <- file.path(packet, "packet_2015.csv")
  writeLines(c(header, record, record), first)
  writeLines(c(header, record), second)
  writeLines(c(sub("FirstPORace", "FirtsPORace", header), record), modern_2015)

  keys <- function(files) {
    contact$melt(contact$query(files, packet))$
      select("uid_contact", "role", "race")$
      sort("uid_contact", "role")$
      collect() |>
      as.data.frame()
  }

  before <- keys(c(first, second))
  after <- keys(c(modern_2015, second, first))
  original_rows <- after[after$uid_contact %in% before$uid_contact, ]
  row.names(original_rows) <- NULL
  testthat::expect_identical(original_rows, before)
  testthat::expect_setequal(before$uid_contact, c(
    "p058306/packet_2014.csv:1", "p058306/packet_2014.csv:2",
    "p058306/more/packet_2014.csv:1"
  ))
  testthat::expect_equal(nrow(before), 6L)
  testthat::expect_equal(anyDuplicated(before[c("uid_contact", "role")]), 0L)
  testthat::expect_true(all(after$race == "TEST"))

  # The raw stage has the columns of its declared sort key.
  columns <- names(contact$melt(contact$query(first, packet))$collect_schema())
  testthat::expect_identical(setdiff(spec$sort_key(spec$get("contact"), "raw"), columns), character())
})
