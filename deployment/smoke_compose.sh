#!/usr/bin/env bash
set -euo pipefail

root_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root_dir"

case "${1:-}" in
    '') docker_cli=(docker) ;;
    --sudo)
        sudo -v
        docker_cli=(sudo -n docker)
        ;;
    *)
        printf 'Использование: bash deployment/smoke_compose.sh [--sudo]\n' >&2
        exit 2
        ;;
esac
"${docker_cli[@]}" info --format '{{.ServerVersion}}' </dev/null >/dev/null

project="fd001-smoke-$(date +%s)-$$"
compose=("${docker_cli[@]}" compose --project-name "$project" --profile streaming
         -f compose.yaml -f deployment/compose.smoke.yaml)
session=compose-smoke
"${compose[@]}" config --quiet </dev/null
printf 'Тестовый проект Compose: %s\n' "$project"

bounded_compose() {
    local duration="$1"
    shift
    timeout --foreground --kill-after=10s "$duration" "${compose[@]}" "$@" </dev/null
}

cleanup_smoke_project() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
        printf 'Проверка прервана. Состояние %s и последние записи журналов:\n' "$project" >&2
        bounded_compose 15s ps -a >&2 || true
        bounded_compose 20s logs --tail=35 api etl train kafka kafka-init >&2 || true
    fi
    if ! bounded_compose 90s down --volumes --remove-orphans; then
        printf 'Не удалось очистить тестовый проект %s.\n' "$project" >&2
        if (( status == 0 )); then status=1; fi
    fi
    "${docker_cli[@]}" image rm "$project-app:local" </dev/null >/dev/null 2>&1 || true
    exit "$status"
}
trap cleanup_smoke_project EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

wait_for_api() {
    local attempt
    for attempt in {1..30}; do
        if bounded_compose 5s exec -T api python -c \
            "from urllib.request import urlopen; urlopen('http://127.0.0.1:8000/ready', timeout=2).close()" \
            >/dev/null 2>&1; then
            return
        fi
        sleep 2
    done
    printf 'API не прошёл проверку /ready.\n' >&2
    return 1
}

run_pipeline_batch() {
    bounded_compose 120s run --rm --no-deps -T etl \
        python -m src.streaming.producer --engine 1 --engine 2 --session-id "$session"
    bounded_compose 120s run --rm --no-deps -T etl \
        python -m src.streaming.consumer --group "$session" --max-messages 80
}

check_database() {
    local expected="$1"
    local actual
    actual=$(bounded_compose 15s exec -T db psql -XAt -v ON_ERROR_STOP=1 \
        -U assessment_owner -d final_assessment -c "
        SELECT count(*), count(*) FILTER (WHERE response->>'status' = 'ok')
        FROM serving.predictions WHERE session_id = 'compose-smoke'
        ")
    if [[ "$actual" != "$expected" ]]; then
        printf 'Ожидалось %s записей и прогнозов, получено %s.\n' "$expected" "$actual" >&2
        return 1
    fi
}

bounded_compose 900s build api
bounded_compose 300s up -d --no-build
bounded_compose 240s wait etl train kafka-init
wait_for_api

features=$(bounded_compose 15s exec -T db psql -XAt -v ON_ERROR_STOP=1 \
    -U assessment_owner -d final_assessment -c 'SELECT count(*) FROM features.observations')
if [[ "$features" != 27927 ]]; then
    printf 'Ожидалось 27927 окон FD001, получено %s.\n' "$features" >&2
    exit 1
fi

run_pipeline_batch
check_database '80|22'
bounded_compose 60s restart api
wait_for_api
run_pipeline_batch
check_database '80|22'
printf 'Проверка пройдена. Подготовлено 27927 окон. После повтора в журнале 80 циклов и 22 прогноза.\n'
