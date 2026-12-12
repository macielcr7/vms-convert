#!/usr/bin/env bash
set -euo pipefail

root_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root_dir"

for tool in docker git curl jq od tr awk sed mktemp uname; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "Required tool not found: $tool" >&2
    exit 1
  fi
done
docker compose version >/dev/null

# A Windows Git wrapper in WSL may interpret /tmp as a Windows path, leaving
# the clone outside the directory owned by this run. Prefer native Linux Git.
git_bin=git
if [[ "$(uname -s)" == Linux && "$(git --version)" == *windows* ]]; then
  if [[ ! -x /usr/bin/git ]]; then
    echo 'A native Linux git is required when running this script in WSL' >&2
    exit 1
  fi
  git_bin=/usr/bin/git
fi

random_hex() {
  od -An -N16 -tx1 /dev/urandom | tr -d '[:space:]'
}

# All resources are owned by this run, including the checkout and volumes.
project="vms-convert-smoke-$(random_hex)"
tmp_parent="$(cd "${TMPDIR:-/tmp}" && pwd -P)"
tmp_parent="${tmp_parent%/}"
tmp_dir="$(mktemp -d "$tmp_parent/vms-convert-smoke.XXXXXXXX")"
env_file="$tmp_dir/empty.env"
: > "$env_file"
started=0

export MYSQL_DATABASE=vms_smoke
export MYSQL_USER=smoke_user
export MYSQL_PASSWORD="$(random_hex)"
export MYSQL_ROOT_PASSWORD="$(random_hex)"
export MYSQL_DSN="${MYSQL_USER}:${MYSQL_PASSWORD}@tcp(mysql:3306)/${MYSQL_DATABASE}?parseTime=true"
export MIGRATION_DATABASE_URL="mysql://${MYSQL_USER}:${MYSQL_PASSWORD}@tcp(mysql:3306)/${MYSQL_DATABASE}?multiStatements=true"
export RABBITMQ_DEFAULT_USER=smoke_user
export RABBITMQ_DEFAULT_PASS="$(random_hex)"
export RABBITMQ_URL="amqp://${RABBITMQ_DEFAULT_USER}:${RABBITMQ_DEFAULT_PASS}@rabbitmq:5672/"
export VMS_CONVERT_RUNTIME_ENV_FILE="$env_file"
export VMS_DATABASE_GRPC_HOST_PORT=0
export VMS_CONVERT_HTTP_HOST_PORT=0
export RABBITMQ_AMQP_HOST_PORT=0
export RABBITMQ_MANAGEMENT_HOST_PORT=0

compose() {
  docker compose --project-name "$project" --env-file "$env_file" -f "$root_dir/compose.yaml" "$@"
}

cleanup() {
  local status=$?
  trap - EXIT
  if (( started )); then
    if (( status != 0 )); then
      echo "Smoke failed; showing service logs with temporary credentials redacted" >&2
      compose logs --tail=100 vms-convert vms-database migrate mysql rabbitmq 2>&1 |
        sed -e "s/${MYSQL_PASSWORD}/[redacted]/g" \
            -e "s/${MYSQL_ROOT_PASSWORD}/[redacted]/g" \
            -e "s/${RABBITMQ_DEFAULT_PASS}/[redacted]/g" >&2 || true
    fi
    if ! compose down --volumes --remove-orphans --rmi local >/dev/null 2>&1; then
      echo "Could not remove disposable Compose project $project" >&2
      status=1
    fi
  fi
  local resolved_tmp
  if [[ -L "$tmp_dir" || ! -d "$tmp_dir" ]] ||
    ! resolved_tmp="$(cd "$tmp_dir" && pwd -P)" ||
    [[ "$resolved_tmp" != "$tmp_dir" || "$resolved_tmp" != "$tmp_parent"/vms-convert-smoke.* ]]; then
    echo "Refusing to remove an unexpected temporary directory: $tmp_dir" >&2
    status=1
  elif ! rm -rf -- "$resolved_tmp"; then
    echo "Could not remove disposable directory $resolved_tmp" >&2
    status=1
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

wait_until() {
  local description="$1" attempts="$2"
  shift 2
  local i
  for ((i=1; i<=attempts; i++)); do
    if "$@" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "Timed out waiting for $description" >&2
  return 1
}

http_ready() {
  curl -fsS --max-time 3 "$1"
}

mysql_exec() {
  compose exec -T mysql sh -c \
    'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql --protocol=TCP --host=127.0.0.1 --user="$MYSQL_USER" --database="$MYSQL_DATABASE" --batch --skip-column-names --execute "$1"' _ "$1"
}

create_recording() {
  mysql_exec "
    INSERT INTO dvrs (name, ip_address, port, username, password, manufacturer, status, max_channels)
    VALUES ('smoke-dvr', '10.200.10.10', 37777, 'smoke', 'smoke', 'dahua', 'active', 16);
    SET @dvr_id = LAST_INSERT_ID();
    INSERT INTO cameras (dvr_id, channel, name, status, recording_enabled, streaming_enabled, continuous_stream_enabled)
    VALUES (@dvr_id, 1, 'smoke-camera', 'active', TRUE, TRUE, FALSE);
    SET @camera_id = LAST_INSERT_ID();
    INSERT INTO recordings (dvr_id, camera_id, file_name, file_path, duration, start_time, end_time, recording_type, status)
    VALUES (@dvr_id, @camera_id, 'convert-smoke-recording.dav', '$source_path', 5, '2026-03-07 12:00:00', '2026-03-07 12:00:05', 'manual', 'pending');
    SET @recording_id = LAST_INSERT_ID();
    UPDATE recordings SET root_recording_id = @recording_id WHERE id = @recording_id;
    SELECT @recording_id;"
}

publish_job() {
  local payload body
  payload="$(jq -nc --arg id "$recording_id" --arg source "$source_path" --arg target "$target_path" '
    {job_id: ("job-recording-" + $id), media_type: "recording", media_id: ($id | tonumber),
     source_file_path: $source, target_file_path: $target, requested_at: "2026-03-07T12:00:30Z"}')"
  body="$(jq -nc --arg payload "$payload" '
    {properties: {delivery_mode: 2, content_type: "application/json"}, routing_key: "convert.recording",
     payload: $payload, payload_encoding: "string"}')"
  curl -fsS --max-time 5 --user "${RABBITMQ_DEFAULT_USER}:${RABBITMQ_DEFAULT_PASS}" \
    -H 'Content-Type: application/json' -X POST \
    "$rabbit_url/api/exchanges/%2F/vms.convert/publish" --data "$body" | jq -e '.routed == true' >/dev/null
}

queue_empty() {
  curl -fsS --max-time 3 --user "${RABBITMQ_DEFAULT_USER}:${RABBITMQ_DEFAULT_PASS}" \
    "$rabbit_url/api/queues/%2F/vms.convert" |
    jq -e '.messages_ready == 0 and .messages_unacknowledged == 0'
}

outcome_seen() {
  curl -fsS --max-time 3 "$convert_url/metrics" | awk -v outcome="$1" '
    /^vms_convert_jobs_total\{/ && index($0, "media_type=\"recording\"") &&
      index($0, "status=\"" outcome "\"") && $NF >= 1 { found = 1 }
    END { exit !found }'
}

file_exists() {
  compose exec -T vms-convert /bin/sh -c 'test -f "$1"' _ "/data/media/$1"
}

recording_completed() {
  local result
  result="$(mysql_exec "SELECT CONCAT_WS('|', conversion_status, mp4_file_path, conversion_generation, original_deleted, mp4_file_size > 0, mp4_duration_seconds > 0) FROM recordings WHERE id = $recording_id;")"
  [[ "$result" == "completed|$artifact_path|1|1|1|1" ]]
}

if [[ -z ${VMS_DATABASE_BUILD_CONTEXT:-} ]]; then
  database_tag=v0.2.0
  export VMS_DATABASE_BUILD_CONTEXT="$tmp_dir/vms-database"
  echo "Fetching public vms-database $database_tag"
  "$git_bin" init --quiet "$VMS_DATABASE_BUILD_CONTEXT"
  "$git_bin" -C "$VMS_DATABASE_BUILD_CONTEXT" fetch --quiet --depth 1 \
    https://github.com/macielcr7/vms-database.git "refs/tags/$database_tag"
  "$git_bin" -C "$VMS_DATABASE_BUILD_CONTEXT" -c advice.detachedHead=false checkout --quiet --detach FETCH_HEAD
  echo "Database commit $("$git_bin" -C "$VMS_DATABASE_BUILD_CONTEXT" rev-parse HEAD)"
else
  export VMS_DATABASE_BUILD_CONTEXT
  echo "Using the supplied Database build context"
fi

echo "Starting disposable MySQL, migrations, database, RabbitMQ and converter"
started=1
compose up --detach --build
rabbit_url="http://$(compose port rabbitmq 15672)"
convert_url="http://$(compose port vms-convert 8090)"
wait_until 'RabbitMQ management API' 120 curl -fsS --max-time 3 \
  --user "${RABBITMQ_DEFAULT_USER}:${RABBITMQ_DEFAULT_PASS}" "$rabbit_url/api/overview"
wait_until 'converter readiness' 120 http_ready "$convert_url/readyz"

source_path='recordings/2026/03/07/convert-smoke-recording.dav'
target_path='recordings/2026/03/07/convert-smoke-recording.mp4'
artifact_path='recordings/2026/03/07/.conversion/1/convert-smoke-recording.mp4'
recording_id="$(create_recording)"
if [[ ! "$recording_id" =~ ^[0-9]+$ ]]; then
  echo 'Could not create the recording fixture' >&2
  exit 1
fi

compose exec -T vms-convert /bin/sh -c '
  set -eu
  mkdir -p /data/media/recordings/2026/03/07
  ffmpeg -hide_banner -loglevel error -y -f lavfi -i testsrc2=size=160x120:rate=10 \
    -t 1 -c:v mpeg4 -threads 1 -f matroska "/data/media/$1"
' _ "$source_path"
compose exec -T vms-convert ffprobe -v error -show_entries format=format_name \
  -of default=noprint_wrappers=1:nokey=1 "/data/media/$source_path" |
  awk 'index("," $0 ",", ",matroska,") { ok=1 } END { exit !ok }'

echo 'Checking that an early delivery leaves an in-progress capture intact'
publish_job
wait_until 'early-delivery outcome' 40 outcome_seen capture_not_completed
wait_until 'early-delivery queue drain' 40 queue_empty
if ! file_exists "$source_path" || file_exists "$target_path" || file_exists "$artifact_path" || \
  [[ "$(mysql_exec "SELECT CONCAT_WS('|', conversion_status, conversion_generation, original_deleted) FROM recordings WHERE id = $recording_id;")" != 'pending|0|0' ]] || \
  [[ "$(compose exec -T vms-convert find /data/media/recordings -type f)" != "/data/media/$source_path" ]]; then
  echo 'Early delivery changed the in-progress recording' >&2
  exit 1
fi

echo 'Checking real FFmpeg conversion and original-file cleanup'
mysql_exec "UPDATE recordings SET status = 'completed' WHERE id = $recording_id;"
publish_job
wait_until 'successful conversion outcome' 120 outcome_seen converted
wait_until 'completed recording metadata and original deletion' 40 recording_completed
wait_until 'conversion queue drain' 40 queue_empty
if file_exists "$source_path" || ! file_exists "$artifact_path" || file_exists "$target_path"; then
  echo 'Expected only the generation-specific MP4 and no original file' >&2
  exit 1
fi
compose exec -T vms-convert ffprobe -v error -select_streams v:0 \
  -show_entries stream=codec_name -of csv=p=0 "/data/media/$artifact_path" | awk '$0 == "mpeg4" { ok=1 } END { exit !ok }'
compose exec -T vms-convert ffprobe -v error -show_entries format=format_name \
  -of default=noprint_wrappers=1:nokey=1 "/data/media/$artifact_path" |
  awk 'index("," $0 ",", ",mp4,") { ok=1 } END { exit !ok }'
remaining="$(compose exec -T vms-convert find /data/media/recordings -type f)"
if [[ "$remaining" != "/data/media/$artifact_path" ]]; then
  echo 'Unexpected leftover media or temporary files' >&2
  exit 1
fi

first_mtime="$(compose exec -T vms-convert stat -c %y "/data/media/$artifact_path")"
first_sha="$(compose exec -T vms-convert sha256sum "/data/media/$artifact_path")"
echo 'Checking that a duplicate delivery preserves the completed artifact'
publish_job
wait_until 'duplicate-delivery outcome' 40 outcome_seen already_completed
wait_until 'duplicate-delivery queue drain' 40 queue_empty
second_mtime="$(compose exec -T vms-convert stat -c %y "/data/media/$artifact_path")"
second_sha="$(compose exec -T vms-convert sha256sum "/data/media/$artifact_path")"
if [[ "$first_mtime" != "$second_mtime" || "$first_sha" != "$second_sha" ]] || ! recording_completed; then
  echo 'Duplicate delivery changed the completed recording or artifact' >&2
  exit 1
fi

echo 'Converter smoke passed'
