#!/usr/bin/env bash
set -euo pipefail

TARGET_URL="http://${TARGET_HOST}:${TARGET_PORT}/api/btc/latest"
RESULTS_DIR="/results"
JTL_FILE="${RESULTS_DIR}/result.jtl"
REPORT_DIR="${RESULTS_DIR}/report"

echo "Waiting for BTC price data at ${TARGET_URL} ..."
ready=0
for i in $(seq 1 30); do
  body="$(curl -sf "${TARGET_URL}" || true)"
  if echo "${body}" | grep -q '"price":[0-9]'; then
    echo "BTC latest price is ready: ${body}"
    ready=1
    break
  fi
  sleep 2
done

if [ "${ready}" -ne 1 ]; then
  echo "Warning: BTC price not populated yet after 60s; proceeding anyway."
fi

mkdir -p "${RESULTS_DIR}"
rm -rf "${JTL_FILE}" "${REPORT_DIR}"

echo "Running JMeter benchmark: host=${TARGET_HOST}:${TARGET_PORT}, threads=${JMETER_THREADS}, rampup=${JMETER_RAMPUP}s, duration=${JMETER_DURATION}s"
exec jmeter -n \
  -t /jmeter/btc_benchmark.jmx \
  -Jhost="${TARGET_HOST}" \
  -Jport="${TARGET_PORT}" \
  -Jthreads="${JMETER_THREADS}" \
  -Jrampup="${JMETER_RAMPUP}" \
  -Jduration="${JMETER_DURATION}" \
  -l "${JTL_FILE}" \
  -e -o "${REPORT_DIR}"
