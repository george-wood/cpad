'.__module__.'

box::use(
  digest[hmac],
  polars[pl]
)

#' Key columns accepted by an exact UID join.
#' @export
key <- function() {
  c("first_name", "middle_initial", "last_name", "appointed", "yob")
}

name_date <- c("first_name", "last_name", "appointed")
profile <- c(name_date, "yob")

# Names that a source prints in place of an officer's name, as `normalize()`
# leaves them, one per line. An alias with one identifies no officer, so it
# gets no UID (`placeholder_name`).
placeholders <- list(
  c(first_name = "POLICE", last_name = "OFFICER"), # roster p058155
  c(first_name = "REDACTED", last_name = "REDACTED") # arrest p701162 and p254353, force p583646
)

# Whether each normalized alias of `rows` has a placeholder name.
has_placeholder_name <- function(rows) {
  declared <- as.data.frame(do.call(rbind, placeholders))
  tuple(rows, names(declared)) %in% tuple(declared, names(declared))
}

#' Whether the normalized first and last names in the columns `first_name`
#' and `last_name` are a placeholder name (`placeholders`), as an expression
#' that is never null. The UID join gives such a row no UID, with reason
#' `placeholder_name`, as the lookup gives its alias.
#' @export
placeholder_name <- function(first_name = "first_name", last_name = "last_name") {
  pl$any_horizontal(!!!lapply(placeholders, function(name) {
    pl$col(first_name)$eq(name[["first_name"]]) & pl$col(last_name)$eq(name[["last_name"]])
  }))$fill_null(FALSE)
}

normalize_text <- function(column, middle = FALSE) {
  value <- column$cast(pl$String)$str$strip_chars()$str$to_uppercase()
  if (middle) value <- value$str$strip_chars_end(".")$str$strip_chars()
  pl$when(value$eq(""))$then(pl$lit(NA_character_))$otherwise(value)
}

normalize_year <- function(column) {
  value <- column$cast(pl$Float64, strict = FALSE)
  pl$when(value$eq(value$floor()))$then(value$cast(pl$Int32, strict = FALSE))$
    otherwise(pl$lit(NA_integer_))
}

#' Use the same comparison fields for the officer lookup and its callers.
#' @export
normalize <- function(frame, columns = key(), output = columns) {
  expressions <- Map(function(name, alias) {
    column <- pl$col(name)
    expression <- switch(
      name,
      first_name = normalize_text(column),
      middle_initial = normalize_text(column, middle = TRUE),
      last_name = normalize_text(column),
      appointed = column$cast(pl$Date, strict = FALSE),
      appointed_year = normalize_year(column),
      yob = normalize_year(column),
      column
    )
    expression$alias(alias)
  }, columns, output)
  frame$with_columns(!!!unname(expressions))
}

empty_key <- function() {
  data.frame(
    first_name = character(), middle_initial = character(),
    last_name = character(), appointed = as.Date(character()), yob = integer()
  )
}

# The distinct normalized aliases of each source, with the source name in
# `source`. Source names are the names of `paths`, or else the file names
# without their extension. A row whose key columns are all null, such as an
# officer named by an anonymized member ID alone, gives no alias. A source
# named in `complete` gives only its aliases with a complete name and
# appointment date. Stops when a source lacks a key column.
collect_key <- function(paths, complete = character()) {
  if (is.null(names(paths))) names(paths) <- sub("[.][^.]*$", "", basename(paths))
  keys <- Map(function(path, name) {
    frame <- pl$scan_parquet(path)
    absent <- setdiff(key(), names(frame))
    if (length(absent)) {
      stop(sprintf(paste("The officer lookup source `%s` has no column %s in its raw stage. Only a",
                         "source with every key column can be declared `lookup` in proc/spec.R."),
                   name, paste(sprintf("`%s`", absent), collapse = ", ")), call. = FALSE)
    }
    named <- !pl$all_horizontal(!!!lapply(key(), function(name) pl$col(name)$is_null()))
    rows <- as.data.frame(normalize(frame$select(key())$filter(named)$unique())$unique()$collect())
    if (name %in% complete) rows <- rows[stats::complete.cases(rows[name_date]), , drop = FALSE]
    rows$source <- rep(name, nrow(rows))
    rows
  }, paths, names(paths))
  unique(do.call(rbind, c(list(transform(empty_key(), source = character())), unname(keys))))
}

#' Labels that `sources` gives an alias in no source's raw stage, in place of
#' source names: `clear` and `registry` when the alias is in the CLEAR
#' witness file or the UID registry, and otherwise `derived`, for the alias
#' without a middle initial that the lookup adds to each profile.
#' @export
labels <- function() c("clear", "derived", "registry")

sorted_names <- function(x) sort(unique(as.character(x)), method = "radix")

# The sources in which each alias occurs, or else the labels of its origin.
alias_sources <- function(rows, occurrences, clear, registry) {
  aliases <- tuple(rows, key())
  in_source <- split(occurrences$source, tuple(occurrences, key()))
  evidence <- rbind(
    data.frame(alias = tuple(clear, key()), label = rep("clear", nrow(clear))),
    data.frame(alias = tuple(registry, key()), label = rep("registry", nrow(registry)))
  )
  in_evidence <- split(evidence$label, evidence$alias)
  found <- unname(in_source[match(aliases, names(in_source))])
  none <- vapply(found, is.null, logical(1))
  found[none] <- unname(in_evidence[match(aliases[none], names(in_evidence))])
  found[vapply(found, is.null, logical(1))] <- list("derived")
  lapply(found, sorted_names)
}

# The sources that support each alias's officer: the union of the source
# names, labels left out, over the aliases that share its UID. An alias
# without a UID keeps its own source names. Without any, the list is empty.
uid_sources <- function(uid, sources) {
  supporting <- lapply(sources, function(x) sorted_names(setdiff(x, labels())))
  resolved <- !is.na(uid)
  union <- lapply(split(supporting[resolved], uid[resolved]), function(x) sorted_names(unlist(x)))
  supporting[resolved] <- unname(union[match(uid[resolved], names(union))])
  supporting
}

# The historical evidence uses several appointment date formats. The same
# century correction is already applied when importing the official roster.
parse_evidence_date <- function(frame) {
  text <- pl$col("appointed")$str$strip_chars()
  formats <- c(
    "%Y-%m-%d", "%Y/%m/%d", "%m/%d/%y", "%m/%d/%Y", "%d-%b-%y", "%d-%b-%Y",
    "%Y-%m-%d %H:%M:%S", "%m/%d/%y %H:%M:%S", "%m/%d/%Y %H:%M:%S",
    "%m/%d/%y %H:%M", "%m/%d/%Y %H:%M"
  )
  dates <- lapply(formats, function(format) {
    text$str$to_date(format = format, strict = FALSE)
  })
  date <- pl$coalesce(!!!dates)
  frame$with_columns(
    pl$when(date$gt(as.Date("2022-12-31")))$then(date$dt$offset_by("-100y"))$
      otherwise(date)$alias("appointed")
  )
}

read_evidence <- function(path, fields, id, historical = TRUE) {
  if (is.null(path)) {
    rows <- empty_key()
    rows[[id]] <- character()
    return(rows)
  }
  frame <- pl$scan_csv(path, infer_schema = FALSE, encoding = "utf8-lossy")
  projected <- lapply(names(fields), function(column) pl$col(fields[[column]])$alias(column))
  frame <- frame$select(!!!projected)
  if (historical) {
    frame <- parse_evidence_date(frame)
  } else {
    frame <- frame$with_columns(pl$col("appointed")$str$to_date("%Y-%m-%d", strict = FALSE))
  }
  normalize(frame)$
    with_columns(normalize_text(pl$col(id))$alias(id))$
    unique()$
    collect() |>
    as.data.frame()
}

clear_evidence <- function(path) {
  read_evidence(
    path,
    c(first_name = "FIRST_NAME", middle_initial = "MIDDLE_NAME", last_name = "LAST_NAME",
      appointed = "APPOINTED_DATE", yob = "BIRTH_YEAR", employee = "EMPLOYEE_NO"),
    "employee"
  )
}

supplemental_evidence <- function(path) {
  read_evidence(
    path,
    c(first_name = "first_name", middle_initial = "middle_initial", last_name = "last_name",
      appointed = "appointed_date", yob = "birth_year", supplemental = "UID"),
    "supplemental"
  )
}

registry_evidence <- function(path) {
  rows <- read_evidence(
    path, stats::setNames(c(key(), "uid"), c(key(), "uid")), "uid", historical = FALSE
  )
  rows$uid <- tolower(rows$uid)
  if (any(!stats::complete.cases(rows[c(name_date, "uid")])) ||
      any(!grepl(paste0("^[0-9a-f]{", uid_chars, "}$"), rows$uid))) {
    stop("The officer UID registry requires names, a full appointment date and a valid UID.")
  }
  # A placeholder identifies no officer, so binding it to a UID is meaningless.
  placeholder <- has_placeholder_name(rows)
  if (any(placeholder)) {
    stop(sprintf(paste("The officer UID registry binds the placeholder name %s, which identifies no",
                       "officer, to a UID. Remove its rows."),
                 paste(unique(paste(rows$first_name[placeholder], rows$last_name[placeholder])),
                       collapse = ", ")),
         call. = FALSE)
  }
  rows
}

# Prefix each UTF-8 field with its byte length to encode a tuple unambiguously.
tuple <- function(rows, columns) {
  if (!nrow(rows)) return(character())
  parts <- lapply(rows[columns], function(values) {
    values <- enc2utf8(as.character(values))
    ifelse(is.na(values), "-:", paste0(nchar(values, type = "bytes"), ":", values))
  })
  do.call(paste0, parts)
}

# A UID is the first 16 lowercase hexadecimal characters (64 bits) of
# HMAC-SHA256. The HMAC key is the ASCII text of the 64-character key line.
uid_chars <- 16L

uid_hasher <- function(path) {
  if (is.null(path) || !file.exists(path)) {
    stop("An officer UID key file is required. Supply uid_key_path.")
  }
  secret <- readLines(path, warn = FALSE)
  if (length(secret) != 1L || !grepl("^[0-9a-f]{64}$", secret)) {
    stop("The officer UID key file must contain one line of 64 lowercase hexadecimal characters.")
  }
  function(domain, anchor) {
    substr(hmac(secret, paste0("CPAD officer UID v1:", domain, ":", anchor),
      algo = "sha256", serialize = FALSE), 1L, uid_chars)
  }
}

known <- function(values) unique(values[!is.na(values)])

status <- function(rows, uid, reason) {
  rows$uid <- rep_len(uid, nrow(rows))
  rows$uid_reason <- rep_len(reason, nrow(rows))
  rows$uid_status <- ifelse(
    !is.na(rows$uid), "resolved",
    ifelse(rows$uid_reason %in% c("missing_birth_year", "incomplete_officer_key", "placeholder_name"),
           "unmatched", "ambiguous")
  )
  rows
}

with_missing_middle <- function(rows) {
  absent <- unique(rows[key()])
  absent$middle_initial <- rep(NA_character_, nrow(absent))
  unique(rbind(rows[key()], absent))
}

# Use employee numbers to verify aliases and to separate confirmed namesakes.
# Supplemental UID disagreements put a profile under review, but those IDs
# alone cannot establish a linkage. A reviewed registry can bind observed
# aliases to the original UID when identifying attributes are corrected.
#
# A profile (name, appointment date and birth year) identifies one officer
# whatever the middle initials of its aliases, unless there is evidence of
# two people: two or more CLEAR employee numbers, a supplemental roster
# collision, two or more registry UIDs or a registry conflict, or verified
# aliases that resolve to different UIDs. Aliases that resolve only through
# the shared profile have the reason `middle_initial_variant`. Treating them
# as unresolved, with reason `conflicting_middle_initial`, reproduces the
# stricter rule that requires evidence for every middle-initial variant.
resolve_profile <- function(aliases, clear, supplemental, registry, anchor, hash) {
  employees <- known(clear$employee)
  disputed <- length(known(supplemental$supplemental)) > 1L
  registered <- known(registry$uid)
  exact_employee <- lapply(aliases$middle_initial, function(middle) {
    if (is.na(middle)) employees else known(clear$employee[clear$middle_initial == middle])
  })
  exact_registry <- lapply(aliases$middle_initial, function(middle) {
    known(registry$uid[registry$middle_initial %in% middle])
  })

  if (any(clear$registry_conflict)) {
    return(status(aliases, NA_character_, "conflicting_registry"))
  }
  employee_uid <- function(employee) {
    anchored <- known(clear$anchor_uid[clear$employee == employee])
    if (length(anchored)) anchored else hash("profile", anchor)
  }
  # The UID that the profile has or would have: its registry UID, else that of
  # its employee number, else the hash of the profile.
  profile_uid <- function() {
    if (length(registered)) registered else if (length(employees)) {
      employee_uid(employees)
    } else {
      hash("profile", anchor)
    }
  }

  middle_tokens <- known(aliases$middle_initial)
  employee_middles <- known(clear$middle_initial)
  registry_middles <- known(registry$middle_initial)
  single_reviewed <- length(registered) == 1L && all(middle_tokens %in% registry_middles)
  single_verified <- length(employees) == 1L && all(middle_tokens %in% employee_middles)
  if (!disputed && length(employees) < 2L && length(registered) < 2L &&
      (length(middle_tokens) < 2L || single_reviewed || single_verified)) {
    uid <- profile_uid()
    reason <- if (length(registered)) "registered_alias" else if (length(employees)) {
      "clear_employee"
    } else {
      "officer_profile"
    }
    reasons <- rep(reason, nrow(aliases))
    if (length(middle_tokens)) reasons[is.na(aliases$middle_initial)] <- "missing_middle_initial"
    return(status(aliases, uid, reasons))
  }

  # Registry aliases and a uniquely identified employee can resolve an exact
  # nonblank middle token. A missing token cannot distinguish namesakes.
  reason <- if (disputed) "supplemental_roster_collision" else "conflicting_middle_initial"
  if (length(employees) > 1L) reason <- "conflicting_clear_employees"
  if (length(registered) > 1L) reason <- "conflicting_registry"
  uid <- rep(NA_character_, nrow(aliases))
  reasons <- rep(reason, nrow(aliases))
  for (i in which(!is.na(aliases$middle_initial))) {
    candidates <- exact_employee[[i]]
    reviewed <- exact_registry[[i]]
    if (length(candidates) > 1L || length(reviewed) > 1L) next
    if (length(reviewed) == 1L) {
      uid[i] <- reviewed
      reasons[i] <- "registered_alias"
    } else if (length(candidates) == 1L && (!disputed || length(employees) > 1L)) {
      uid[i] <- employee_uid(candidates)
      reasons[i] <- "clear_employee"
    }
  }
  # Mixed registry and CLEAR evidence can jointly establish that all
  # nonblank variants describe one UID.
  identified <- uid[!is.na(aliases$middle_initial)]
  if (!disputed && length(employees) < 2L && length(registered) < 2L &&
      length(identified) && all(!is.na(identified)) && length(unique(identified)) == 1L) {
    uid[is.na(aliases$middle_initial)] <- identified[1]
    reasons[is.na(aliases$middle_initial)] <- "missing_middle_initial"
  }
  # Without evidence of two people, the remaining aliases are middle-initial
  # variants and take the UID the profile has or would have.
  if (identical(reason, "conflicting_middle_initial")) {
    own <- profile_uid()
    if (length(own) == 1L && all(known(uid) == own)) {
      variant <- is.na(uid)
      uid[variant] <- own
      reasons[variant] <- "middle_initial_variant"
    }
  }
  status(aliases, uid, reasons)
}

group_rows <- function(rows, columns) {
  split(seq_len(nrow(rows)), tuple(rows, columns))
}

lookup_groups <- function(groups, keys) {
  unname(groups)[match(keys, names(groups))]
}

repeated <- function(values) unique(values[duplicated(values)])

# A CLEAR number can justify a namesake split or connect verified aliases
# across profiles. Keep the ordinary natural-profile anchor when CLEAR only
# corroborates one otherwise uncontested profile.
anchor_clear <- function(clear, registry, hash) {
  keys <- tuple(clear, profile)
  pairs <- unique(data.frame(profile = keys, employee = clear$employee))
  split <- pairs$employee[pairs$profile %in% repeated(pairs$profile)]
  linked <- repeated(pairs$employee)
  anchored <- unique(c(split, linked))
  assigned <- vapply(anchored, function(id) hash("clear", id), character(1))
  clear$anchor_uid <- unname(assigned[match(clear$employee, anchored)])

  clear_key <- data.frame(alias = tuple(clear, key()), employee = clear$employee)
  registry_key <- data.frame(alias = tuple(registry, key()), uid = registry$uid)
  # An exact alias shared by multiple employee numbers cannot bind any of them.
  clear_key <- clear_key[!clear_key$alias %in% repeated(clear_key$alias), ]
  bindings <- unique(merge(clear_key, registry_key, by = "alias")[c("employee", "uid")])
  conflict <- unique(c(
    repeated(bindings$employee),
    bindings$employee[bindings$uid %in% repeated(bindings$uid)]
  ))
  registered <- match(clear$employee, bindings$employee)
  use_registry <- !is.na(registered)
  clear$anchor_uid[use_registry] <- bindings$uid[registered[use_registry]]
  clear$registry_conflict <- clear$employee %in% conflict
  clear
}

complete_profiles <- function(rows) rows[stats::complete.cases(rows[profile]), , drop = FALSE]

# An undated alias takes the UID of the dated alias with the same middle
# token when its name and appointment date have one birth year. With several
# birth years, it does so only when every dated alias has the same UID, as
# after a reviewed merge, with the reason `multiple_birth_years_one_uid`, and
# a dated middle-initial variant then makes every dated alias a variant,
# because the UID that joins the birth years rests on it. The first pass
# treats dated middle-initial variants as unresolved. The second pass
# resolves, as middle-initial variants, undated aliases that match such a
# variant and undated aliases with an unseen token when every dated alias
# shares one UID.
resolve_no_year <- function(rows, candidates, registry) {
  years <- known(candidates$yob)
  shared <- known(candidates$uid)
  shared <- if (length(shared) == 1L && !anyNA(candidates$uid)) shared else NA_character_
  several <- length(years) > 1L
  if (several && is.na(shared)) return(status(rows, NA_character_, "multiple_birth_years"))
  # A reviewed exact alias can support an undated record when the registry
  # itself declares a missing birth year.
  reviewed <- unique(registry[is.na(registry$yob), c("middle_initial", "uid"), drop = FALSE])
  variant <- candidates$uid_reason %in% "middle_initial_variant"
  if (several && any(variant)) variant[] <- TRUE
  verified <- candidates
  verified$uid[variant] <- NA_character_
  verified$uid_reason[variant] <- "conflicting_middle_initial"
  if (!length(years)) {
    output <- status(rows, NA_character_, "missing_birth_year")
  } else {
    undated <- verified
    undated$yob <- NA_integer_
    m <- match(tuple(rows, key()), tuple(undated, key()))
    uid <- verified$uid[m]
    reason <- ifelse(
      is.na(m), "conflicting_middle_initial",
      ifelse(is.na(uid), verified$uid_reason[m],
             if (several) "multiple_birth_years_one_uid" else "unique_birth_year")
    )
    output <- status(rows, uid, reason)
  }
  for (i in seq_len(nrow(rows))) {
    ids <- known(reviewed$uid[reviewed$middle_initial %in% rows$middle_initial[i]])
    if (length(ids) > 1L || (!is.na(output$uid[i]) && length(ids) && output$uid[i] != ids)) {
      output[i, ] <- status(rows[i, ], NA_character_, "conflicting_registry")
    } else if (length(ids) == 1L && output$uid_status[i] != "ambiguous") {
      output[i, ] <- status(rows[i, ], ids, "registered_alias")
    }
  }
  if (length(years)) {
    variant_uid <- ifelse(is.na(m), shared, ifelse(variant[m], candidates$uid[m], NA_character_))
    for (i in which(output$uid_reason == "conflicting_middle_initial" & !is.na(variant_uid))) {
      ids <- known(reviewed$uid[reviewed$middle_initial %in% rows$middle_initial[i]])
      if (!length(ids) || identical(ids, variant_uid[i])) {
        output[i, ] <- status(rows[i, ], variant_uid[i], "middle_initial_variant")
      }
    }
  }
  output
}

# The aliases of the sources at `paths`, those named in `complete` only when
# complete (`collect_key()`), and the evidence. `observed` holds the distinct
# aliases, `incomplete` marks those without a complete name and appointment
# date, `placeholder` those with a placeholder name, and `active` holds the
# others with the registry aliases.
# The CLEAR and supplemental rows keep the complete profiles with an employee
# number or a supplemental UID, and CLEAR only the names and appointment
# dates of active aliases.
gather_evidence <- function(paths, clear_path, supplemental_path, registry_path, complete) {
  occurrences <- collect_key(paths, complete)
  observed <- unique(occurrences[key()])
  incomplete <- !stats::complete.cases(observed[name_date])
  placeholder <- has_placeholder_name(observed)
  clear <- clear_evidence(clear_path)
  clear <- complete_profiles(clear[!is.na(clear$employee), , drop = FALSE])
  supplemental <- supplemental_evidence(supplemental_path)
  supplemental <- complete_profiles(supplemental[!is.na(supplemental$supplemental), , drop = FALSE])
  registry <- registry_evidence(registry_path)
  active <- unique(rbind(observed[!incomplete & !placeholder, ], registry[key()]))
  clear <- clear[tuple(clear, name_date) %in% tuple(active, name_date), , drop = FALSE]
  list(occurrences = occurrences, observed = observed, incomplete = incomplete,
       placeholder = placeholder, clear = clear,
       supplemental = supplemental, registry = registry, active = active)
}

# The dated aliases, from the active aliases with a complete profile and the
# CLEAR aliases, each also without its middle initial. A profile with at most
# one middle initial and without a registry row, a supplemental collision or a
# CLEAR anchor takes the hash of the profile, in one vectorized step for all
# such profiles: the first branch of `resolve_profile()`, which resolves the
# others one profile at a time. Returns the resolved aliases (`matched`) and
# the CLEAR rows with their anchors (`anchor_clear()`).
resolve_dated <- function(evidence, hash) {
  supplemental <- evidence$supplemental
  dated <- with_missing_middle(unique(rbind(complete_profiles(evidence$active), evidence$clear[key()])))
  dated_keys <- tuple(dated, profile)
  dated_registry <- complete_profiles(evidence$registry)
  clear <- anchor_clear(evidence$clear, dated_registry, hash)
  clear_keys <- tuple(clear, profile)
  supplemental_keys <- tuple(unique(supplemental[c(profile, "supplemental")]), profile)
  registry_keys <- tuple(dated_registry, profile)
  nonblank <- dated_keys[!is.na(dated$middle_initial)]
  complex <- dated_keys %in% c(
    repeated(nonblank), repeated(supplemental_keys), registry_keys,
    clear_keys[!is.na(clear$anchor_uid) | clear$registry_conflict]
  )
  ordinary <- dated[!complex, , drop = FALSE]
  ordinary_keys <- dated_keys[!complex]
  anchors <- unique(ordinary_keys)
  uids <- vapply(anchors, function(anchor) hash("profile", anchor), character(1))
  reason <- ifelse(ordinary_keys %in% clear_keys, "clear_employee", "officer_profile")
  reason[is.na(ordinary$middle_initial) & ordinary_keys %in% nonblank] <- "missing_middle_initial"
  matched <- status(ordinary, uids[match(ordinary_keys, anchors)], reason)

  complex_aliases <- dated[complex, , drop = FALSE]
  groups <- group_rows(complex_aliases, profile)
  clear_groups <- lookup_groups(group_rows(clear, profile), names(groups))
  supplemental_groups <- lookup_groups(group_rows(supplemental, profile), names(groups))
  registry_groups <- lookup_groups(group_rows(dated_registry, profile), names(groups))
  parts <- lapply(seq_along(groups), function(i) {
    resolve_profile(
      complex_aliases[groups[[i]], , drop = FALSE],
      clear[clear_groups[[i]], , drop = FALSE],
      supplemental[supplemental_groups[[i]], , drop = FALSE],
      dated_registry[registry_groups[[i]], , drop = FALSE],
      names(groups)[i], hash
    )
  })
  list(matched = do.call(rbind, c(list(matched), parts)), clear = clear)
}

# The observed aliases with a placeholder name or without a complete name and
# appointment date, unresolved, then the undated active aliases of each name
# and appointment date, resolved through the dated aliases `matched`
# (`resolve_no_year()`), as a list of frames. A placeholder name takes
# precedence over an incomplete key.
resolve_undated <- function(evidence, matched) {
  registry <- evidence$registry
  excluded <- evidence$incomplete | evidence$placeholder
  reason <- rep("incomplete_officer_key", sum(excluded))
  reason[evidence$placeholder[excluded]] <- "placeholder_name"
  unresolved <- status(evidence$observed[excluded, ], NA_character_, reason)
  undated <- evidence$active[is.na(evidence$active$yob), ]
  undated_groups <- group_rows(undated, name_date)
  undated_registry <- registry[is.na(registry$yob), , drop = FALSE]
  candidates <- lookup_groups(group_rows(matched, name_date), names(undated_groups))
  reviews <- lookup_groups(group_rows(undated_registry, name_date), names(undated_groups))
  fallback <- lapply(seq_along(undated_groups), function(i) {
    resolve_no_year(
      undated[undated_groups[[i]], , drop = FALSE],
      matched[candidates[[i]], , drop = FALSE],
      undated_registry[reviews[[i]], , drop = FALSE]
    )
  })
  c(list(unresolved), fallback)
}

# The lookup of the resolved aliases `rows`, with `appointed_year`, the
# sources of each alias (`alias_sources()`) and those of its officer
# (`uid_sources()`), sorted by `key()`.
assemble_lookup <- function(rows, occurrences, clear, registry) {
  sources <- alias_sources(rows, occurrences, clear, registry)
  pl$DataFrame(
    !!!as.list(rows), .schema_overrides = list(uid_status = pl$String)
  )$
    lazy()$
    with_columns(
      pl$col("appointed")$dt$year()$cast(pl$Int32)$alias("appointed_year"),
      pl$Series("sources", sources)$cast(pl$List(pl$String)),
      pl$Series("uid_sources", uid_sources(rows$uid, sources))$cast(pl$List(pl$String))
    )$
    sort(key())
}

#' Generate a private officer lookup from staged aliases and explicit evidence.
#' The key file must remain fixed across builds. The registry is a read-only
#' input that can preserve an issued UID for a reviewed corrected alias.
#' An alias with a placeholder name (`placeholders`) has no UID, with reason
#' `placeholder_name`, and a registry row with one stops the lookup.
#'
#' `paths` are the raw stages of the sources, named by source, and each has
#' every column of `key()`. The sources named in `complete` add only their
#' complete aliases, with a first name, last name and appointment date, and
#' their other aliases add nothing. `sources` lists the sources in which each
#' alias occurs, sorted, counting only the complete aliases of a source in
#' `complete`. An alias that occurs in no source has the `labels()` of its
#' origin there instead.
#' `uid_sources` lists the sources that support the alias's officer, sorted:
#' the source names in `sources`, without labels, over the aliases that share
#' its UID, or in the alias's own `sources` without a UID. It is empty for an
#' officer that no source supports.
#' @export
generate_key <- function(paths, clear_path = NULL, supplemental_path = NULL,
                         uid_key_path = "private/officer-uid.key", registry_path = NULL,
                         complete = character()) {
  hash <- uid_hasher(uid_key_path)
  evidence <- gather_evidence(paths, clear_path, supplemental_path, registry_path, complete)
  dated <- resolve_dated(evidence, hash)
  undated <- resolve_undated(evidence, dated$matched)
  assemble_lookup(do.call(rbind, c(list(dated$matched), undated)), evidence$occurrences, dated$clear,
                  evidence$registry)
}
