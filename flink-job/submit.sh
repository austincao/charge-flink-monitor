#!/usr/bin/env bash
set -euo pipefail

JOBMANAGER="${FLINK_JOBMANAGER:-flink-jobmanager:8081}"
JAR="/opt/flink/usrlib/charge-flink-job.jar"
MAIN_CLASS="com.example.charge.ChargingPileMonitoringJob"

echo "Waiting for Flink JobManager at ${JOBMANAGER} ..."
until /opt/flink/bin/flink list -m "${JOBMANAGER}" >/tmp/flink-list.log 2>&1; do
  cat /tmp/flink-list.log || true
  sleep 3
done

if /opt/flink/bin/flink list -r -m "${JOBMANAGER}" 2>/dev/null | grep -q "Charge Pile Realtime Monitoring"; then
  echo "Flink job is already running; skip duplicate submission."
  exit 0
fi

echo "Submitting ${JAR} ..."
/opt/flink/bin/flink run -d -m "${JOBMANAGER}" -c "${MAIN_CLASS}" "${JAR}"
echo "Flink job submitted. Open http://localhost:8082 to inspect the job."
