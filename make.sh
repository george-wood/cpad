#!/usr/bin/env bash
# Run the targets pipeline, filtering a benign polars warning that's
# written to raw stderr by the Rust engine and can't be caught from R.
#
# Usage:
#   ./make.sh                # build everything (tar_make)
#   ./make.sh outdated       # list the targets a build would rerun
#   ./make.sh visnetwork     # open the DAG viewer
#   ./make.sh destroy        # nuke targets metadata
#   ./make.sh identity-review   # write or refresh private/identity-review.csv,
#                               # the probable split identities to review
#   ./make.sh identity-apply    # write its merge decisions to the UID registry
#                               # private/officer-uid-registry.csv; then build
#   ./make.sh 'tar_make(names = raw_arrest)'   # arbitrary targets expr
#
# The two identity commands are not targets. Nothing in the build reads the
# review sheet, and the next build reads the registry that identity-apply writes.
#
# Before anything else, the script compares the R on PATH with the R version
# recorded in renv.lock. A different major.minor version stops the run. A
# different patch level only prints a warning.
set -euo pipefail

cd "$(dirname "$0")"

# Read both versions without the project .Rprofile, so renv does not bootstrap
# under the wrong R, and without any R package.
locked_r=$(sed -n '/"R": {/,/}/s/^ *"Version": *"\([^"]*\)".*/\1/p' renv.lock | head -n 1)
if [ -z "$locked_r" ]; then
  echo "make.sh: cannot read the R version from renv.lock." >&2
  exit 1
fi
path_r=$(Rscript --vanilla -e 'cat(format(getRversion()))')
if [ "${path_r%.*}" != "${locked_r%.*}" ]; then
  echo "make.sh: renv.lock requires R ${locked_r}, but Rscript on PATH is R ${path_r}. Run 'rig default ${locked_r}' or put the bin directory of R ${locked_r} first on PATH." >&2
  exit 1
elif [ "$path_r" != "$locked_r" ]; then
  echo "make.sh: warning: renv.lock records R ${locked_r}, but Rscript on PATH is R ${path_r}. Continuing." >&2
fi

# Input targets discover their files when they run, so `_targets.R` gives
# them an always cue. Only the outdated command below switches it off.
unset CPAD_INPUT_CUE

case "${1:-make}" in
  make)       expr='targets::tar_make()' ;;
  outdated)
    # Rerun only the input targets, which records the files each importer
    # would read now and writes no output. Then judge every target against
    # that record with their always cue switched off.
    Rscript -e 'targets::tar_make(names = c(targets::starts_with("input_"), targets::any_of("officer_registry")), reporter = "silent")'
    export CPAD_INPUT_CUE=thorough
    expr='o <- sort(targets::tar_outdated(reporter = "silent")); if (length(o)) writeLines(c("Outdated targets:", paste0("  ", o))) else writeLines("Nothing is outdated.")'
    ;;
  visnetwork) expr='targets::tar_visnetwork()' ;;
  destroy)    expr='targets::tar_destroy()' ;;
  identity-review) expr='options(box.path = getwd()); box::use(proc/identity_review); identity_review$review()' ;;
  identity-apply)  expr='options(box.path = getwd()); box::use(proc/identity_review); identity_review$apply_merges()' ;;
  *)          expr="targets::$1" ;;
esac

# Drop only the specific benign line from stdout. targets captures each
# target's subprocess stderr and replays it on the parent's stdout, so
# the filter needs to live on stdout (not stderr). Real errors still flow
# through untouched on stderr. --line-buffered keeps output streaming.
Rscript -e "$expr" > >(grep --line-buffered -v "Sortedness of columns cannot be checked")
