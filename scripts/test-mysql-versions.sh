#!/usr/bin/env bash
# Run the real-binlog reliability suite against several MySQL server images.
#   scripts/test-mysql-versions.sh [IMAGE...]   (default: mysql:8.0 mysql:8.4 mysql:9)
set -uo pipefail
cd "$(dirname "$0")/.."
images=("$@"); [[ ${#images[@]} -gt 0 ]] || images=(mysql:8.0 mysql:8.4 mysql:9)
declare -A result
for image in "${images[@]}"; do
  echo "=== $image"
  if BINFLUX_MYSQL_IMAGE="$image" ./scripts/test-mysql-reliability.sh >"/tmp/binflux-versions-${image//[:\/]/_}.log" 2>&1; then
    result[$image]=passed
  else
    result[$image]="FAILED (log: /tmp/binflux-versions-${image//[:\/]/_}.log)"
  fi
  echo "$image: ${result[$image]}"
done
failed=0
for image in "${images[@]}"; do [[ ${result[$image]} == passed ]] || failed=1; done
exit $failed
