#!/usr/bin/env sh
set -eu

. ./scripts/shared/rust-env.sh

WORKDIR="${CI_PROJECT_DIR:-/app}"
cd "${WORKDIR}"

# LLVM's own tools count the coverage of tests that re-run this binary in a child process (#43).
eval "$(cargo llvm-cov show-env --export-prefix)"
cargo llvm-cov clean --workspace
cargo test --all-targets --locked --no-run
# Built first, so the bounds measure the tests alone. The real signal tests need about 64 seconds
# for admission startup. The restart scenarios share process-wide state, so they run apart and one
# at a time; both groups merge into one report before the floors are enforced.
TEST_BOUND="${COVERAGE_TEST_TIMEOUT:-300}"
timeout --kill-after=10 "${TEST_BOUND}" cargo test --all-targets --locked -- --skip cluster_test::restart::
timeout --kill-after=10 "${TEST_BOUND}" cargo test --all-targets --locked -- cluster_test::restart:: --test-threads=1
mkdir -p coverage
cargo llvm-cov report --cobertura --output-path coverage/llvm-cov.xml
# llvm-cov counts test code too, which would let a file's own tests carry it over the floor.
python3 -B ./scripts/ci/test/coverage-filter-test.py
python3 -B ./scripts/ci/test/coverage-filter.py coverage/llvm-cov.xml coverage/cobertura.xml

./scripts/ci/test/coverage-per-file-test.sh
./scripts/ci/test/coverage-per-file.sh coverage/cobertura.xml
# GitLab reads the total from this line.
grep -o '<coverage [^>]*>' coverage/cobertura.xml | head -n 1 | awk '{
  rate = $0
  sub(/.*line-rate="/, "", rate)
  sub(/".*/, "", rate)
  printf "%.2f%% coverage\n", rate * 100
}'
cp coverage/cobertura.xml "${WORKDIR}/cobertura.xml"
