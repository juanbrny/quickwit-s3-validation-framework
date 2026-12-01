#!/bin/bash
# Runs on the baseline VM at boot. It reads /etc/baseline.env.
# It builds the engine, runs the synthetic test against the hyperscaler, uploads the log and
# the results to the test bucket, and shuts the VM down.
set -uo pipefail
. /etc/baseline.env
export HOME=/root
LOG=/var/log/baseline.log
exec >>"$LOG" 2>&1
say() { echo "[$(date -u +%FT%TZ)] $*"; }

upload() {  # file, key under artifacts/
  if [ "$CLOUD" = aws ]; then
    AWS_ACCESS_KEY_ID="$QW_S3_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$QW_S3_SECRET_KEY" \
      aws s3 cp "$1" "s3://$BUCKET/artifacts/$2" --region "$REGION" --only-show-errors
  else
    gcloud storage cp "$1" "gs://$BUCKET/artifacts/$2" --quiet
  fi
}
fetch() {  # key under artifacts/, destination file
  if [ "$CLOUD" = aws ]; then
    AWS_ACCESS_KEY_ID="$QW_S3_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$QW_S3_SECRET_KEY" \
      aws s3 cp "s3://$BUCKET/artifacts/$1" "$2" --region "$REGION" --only-show-errors
  else
    gcloud storage cp "gs://$BUCKET/artifacts/$1" "$2" --quiet
  fi
}

list_results() {  # prefix under artifacts/results/
  if [ "$CLOUD" = aws ]; then
    AWS_ACCESS_KEY_ID="$QW_S3_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$QW_S3_SECRET_KEY" \
      aws s3 ls "s3://$BUCKET/artifacts/results/$1" --region "$REGION" 2>/dev/null
  else
    gcloud storage ls "gs://$BUCKET/artifacts/results/$1*" 2>/dev/null
  fi
}

# A timer shuts the VM down even if the run hangs.
shutdown -h "+$MAX_MINUTES"
( while true; do sleep 30; upload "$LOG" "logs/$CLOUD-$RUN_MODE.log"; done ) &
LOGPID=$!

say "installing packages"
if [ "$CLOUD" = aws ]; then
  dnf install -y gcc python3.11 python3.11-pip tar gzip git >/dev/null
  PY=python3.11
else
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -y >/dev/null
  apt-get install -y gcc python3-venv python3-pip curl tar git pkg-config >/dev/null
  PY=python3
fi
say "installing Rust"
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal >/dev/null
export PATH="$HOME/.cargo/bin:$PATH"

mkdir -p /opt/byoc && cd /opt/byoc
say "fetching the code"
fetch code.tgz /opt/byoc/code.tgz && tar xzf code.tgz
cd /opt/byoc/quickwit-s3-validation-framework
say "building the engine"
cargo build --release --manifest-path loadgen/Cargo.toml
say "installing Python packages"
$PY -m venv venv && venv/bin/pip install -q -r requirements.txt
ulimit -n 1048576 2>/dev/null || ulimit -n "$(ulimit -Hn)"
say "open files allowed: $(ulimit -n); cores: $(nproc); memory: $(free -g | awk '/Mem/{print $2}') GB"

# Python buffers its output when it writes to a file. The log must show each stage as it ends.
export PYTHONUNBUFFERED=1
export QW_S3_BUCKET="$BUCKET" QW_S3_ACCESS_KEY QW_S3_SECRET_KEY
ARGS=(synthetic --baseline-provider "$PROVIDER" --region "$REGION" --runner-location "$INSTANCE_TYPE" --run-dir /opt/run)
[ -n "${ENDPOINT:-}" ] && ARGS+=(--endpoint "$ENDPOINT")
if [ "$RUN_MODE" = smoke ]; then
  ARGS+=(--profile /opt/byoc/quickwit-s3-validation-framework/smoke-profile.yaml
         --step-minutes 1 --cold-minutes 1 --soak-minutes 3 --peak-minutes 2)
fi
if [ "$RUN_MODE" = pass100 ]; then
  # A second pass that adds the 100 TB/day soak, whatever stage S3 showed.
  ARGS+=(--only s0,s1,s6 --soak-tier 100TB)
fi
if [ "$RUN_MODE" = s4burst ]; then
  # Only the burst steps of S4. S1 builds the data set again, because the earlier runs deleted theirs.
  ARGS+=(--only s0,s1,s4)
fi
if [ -n "${WAIT_FOR:-}" ]; then
  # Do not start while an earlier run still loads the same store: it would change that run's latencies.
  say "waiting for the results of the earlier run (artifacts/results/${WAIT_FOR}*)"
  while [ -z "$(list_results "$WAIT_FOR")" ]; do sleep 60; done
  say "the earlier run has finished"
fi
say "running: ${ARGS[*]}"
venv/bin/python run_validation.py "${ARGS[@]}"
RC=$?
say "the run ended with code $RC"

tar czf /opt/results.tgz -C /opt run
STAMP=$(date +%s)
upload /opt/results.tgz "results/$CLOUD-$RUN_MODE-$STAMP.tgz"
for f in /opt/run/baseline-*.json; do [ -f "$f" ] && upload "$f" "results/$CLOUD-$RUN_MODE-$STAMP-$(basename "$f")"; done
say "uploaded the results"
kill "$LOGPID" 2>/dev/null
upload "$LOG" "logs/$CLOUD-$RUN_MODE.log"
shutdown -h now
