#!/bin/sh
cd "$(dirname "$0")" || exit 2
: "${AUDIT_DB_URL:?set AUDIT_DB_URL to a server where databases and roles may be created}"
PYTHON="${PYTHON:-python3}"
pass=0
skipped=""
failed=""
for probe in probe_*.py; do
    out=$("$PYTHON" "$probe" 2>&1)
    code=$?
    if [ "$code" -eq 3 ]; then
        skipped="$skipped $probe"
        echo "== $probe"
        echo "$out"
    elif [ "$code" -eq 0 ]; then
        pass=$((pass + 1))
        [ -n "$VERBOSE" ] && echo "== $probe" && echo "$out"
    else
        failed="$failed $probe"
        echo "== $probe"
        echo "$out"
    fi
done
echo
echo "PASS: $pass"
echo "SKIP: $(echo "$skipped" | wc -w)"
echo "FAIL: $(echo "$failed" | wc -w)"
for probe in $failed; do echo "  $probe"; done
[ -z "$failed" ]
