#!/usr/bin/env bash
# Local rehearsal of the GitHub Actions `pipeline` job (.github/workflows/ci.yml) in a CLEAN copy:
# only files Git would ship (tracked + untracked-but-not-ignored) are copied, a fresh venv is
# created from the pinned lock files, and the same commands run. Usage (from the repo root):
#     bash project/scripts/ci_local.sh <empty work dir>
# This is NOT a GitHub Actions run; it only shows that the workflow steps work from a clean tree.
# Requires `actionlint` (https://github.com/rhysd/actionlint; e.g. `pip install actionlint-py`):
# every workflow in .github/workflows is validated first, because GitHub rejects an invalid
# workflow file before any job starts (e.g. a context used where it is not allowed).
set -euo pipefail
WORK="${1:?usage: ci_local.sh <empty work dir>}"
REPO="$(git rev-parse --show-toplevel)"

if ! command -v actionlint >/dev/null 2>&1; then
  echo "ERROR: actionlint is not installed; the workflow files cannot be validated." >&2
  echo "       Install it (e.g. 'pip install actionlint-py') and run this script again." >&2
  exit 1
fi
echo "actionlint: validating $(ls "$REPO"/.github/workflows/*.y*ml | wc -l) workflow file(s)"
(cd "$REPO" && actionlint -no-color .github/workflows/*.y*ml)
echo "actionlint: OK"
mkdir -p "$WORK/checkout"
cd "$REPO"
{ git ls-files; git ls-files --others --exclude-standard; } | grep '^project/' | sort -u | while read -r f; do
  [ -f "$f" ] && mkdir -p "$WORK/checkout/$(dirname "$f")" && cp "$f" "$WORK/checkout/$f"
done
cd "$WORK/checkout/project"
echo "clean tree: $(find . -type f | wc -l) files; any duckdb/raw/parquet?" \
     "$(find . -name '*.duckdb' -o -path '*/data/raw/*' -o -path '*/data/parquet/*' | wc -l)"
PY="${PYTHON:-py -3.12}"
$PY -m venv "$WORK/venv"
if [ -f "$WORK/venv/Scripts/activate" ]; then source "$WORK/venv/Scripts/activate"; else source "$WORK/venv/bin/activate"; fi
python -m pip install -q --upgrade pip
pip install -q -r requirements/ci.txt
pip install -q --no-deps -e .
pip check
export CFPB_RAW_DIR="$PWD/data/samples/cfpb" CFPB_DATA_DIR="$WORK/cfpb-data" CFPB_DB_PATH="$WORK/cfpb-ci.duckdb"
python -m pytest -q
cfpb-pipeline validate-manifest
cfpb-pipeline db-init
cfpb-pipeline load
cfpb-pipeline quality
cfpb-pipeline export
cfpb-pipeline build-models --layer staging
cfpb-pipeline build-models --layer marts
cfpb-pipeline validate-analytics
cfpb-pipeline query 01 --limit 5
cfpb-pipeline query 02 --limit 5
cfpb-pipeline query 03 --limit 5
cfpb-pipeline query 01 --explain > /dev/null
cfpb-pipeline load --reprocess | tee "$WORK/load2.txt"; grep -q "inserted=0 updated=0" "$WORK/load2.txt"
cfpb-pipeline export | tee "$WORK/export2.txt"; grep -q "^skipped" "$WORK/export2.txt"
python - <<'EOF'
import duckdb, os, subprocess, sys
con = duckdb.connect(os.environ["CFPB_DB_PATH"])
con.execute("UPDATE core.complaints SET timely = 'Maybe' WHERE complaint_id = (SELECT min(complaint_id) FROM core.complaints)")
con.close()
code = subprocess.run(["cfpb-pipeline", "quality"]).returncode
print("quality exit code on corrupted data:", code)
sys.exit(0 if code == 1 else 1)
EOF
cfpb-pipeline retention --json
cfpb-pipeline check-raw --max-age-hours 1000000 --min-free-gb 0 --json
echo "LOCAL CI REHEARSAL PASSED"
