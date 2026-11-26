#!/bin/sh
# Uploads the job jar baked into the image to the JobManager, unless a decision-aggregator jar is already there.
# The generator's fresh_run (laptop, over tunnel.sh flink) then submits it from /jars.
set -eu

URL="${FLINK_URL:-http://jobmanager:8081}"
JAR=/opt/flink/jobs/decision-aggregator.jar

echo "[flink-jar-upload] waiting for $URL"
until curl -fsS "$URL/overview" >/dev/null 2>&1; do
  sleep 2
done

if curl -fsS "$URL/jars" | grep -q '"name":"decision-aggregator'; then
  echo "[flink-jar-upload] decision-aggregator jar already uploaded"
  exit 0
fi

curl -fsS -X POST -H "Expect:" -F "jarfile=@$JAR" "$URL/jars/upload"
echo
echo "[flink-jar-upload] uploaded $JAR"
