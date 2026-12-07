# Чистая установка стенда

Команды ниже выполняются в терминале macOS или Linux. На Windows используйте Linux в WSL 2 и Docker Desktop с включённой интеграцией WSL; команды PowerShell здесь не подходят. ASUS, по подтверждению пользователя, имеет x86-64. Проверка полного сценария на нём ещё не проведена.

Нужны Git, Python **3.12** с модулями `venv` и `pip`, работающие Docker Engine и Docker Compose v2 или новее, интернет для первой установки зависимостей и образов, место под образы и тома. На Mac проверяются Python 3.12, Docker 29.8.2 и Compose 5.5.0; на другом устройстве фактические версии и доступные ресурсы нужно проверить. Для исходного и объединённого стендов вместе разумно выделить Docker не менее 6 ГиБ памяти; при нехватке ресурсов остановитесь и увеличьте лимит. Опыты производительности требуют отдельного протокола, а не только этих команд.

Для Windows сначала проверьте установленные дистрибутивы командой `wsl --list --verbose` в PowerShell. Если подходящего Linux нет, доступный список показывает `wsl --list --online`; вариант для отдельной установки — `wsl --install -d Ubuntu-24.04`. Установка WSL может потребовать прав администратора и перезагрузки. Существующий Debian/WSL можно сохранить и использовать, если в нём доступны требуемые версии. Подробности — в [документации Microsoft](https://learn.microsoft.com/windows/wsl/install).

В Ubuntu 24.04 внутри терминала WSL подготовить Python и обычные утилиты можно так:

```sh
sudo apt update
sudo apt install python3.12 python3.12-venv git curl
```

[Ubuntu публикует пакет Python 3.12 venv](https://packages.ubuntu.com/search?keywords=python3.12-venv). В Docker Desktop используйте движок WSL 2 и включите интеграцию выбранного дистрибутива в Settings → Resources → WSL Integration; вариант Docker VMM без Unix-сокета не соответствует проверке контекста ниже. См. [инструкцию Docker](https://docs.docker.com/desktop/features/wsl/). На macOS установите Python 3.12 и Docker Desktop или OrbStack; проверьте команды и версии ниже. Эти шаги для конкретного ASUS ещё не проверены.

Откройте свежий клон на локальной файловой системе Linux в WSL или в каталоге macOS, затем:

```sh
python3.12 --version
docker version
docker compose version
python3.12 docs/verify_checksums.py
```

Стенд использует порты 56432, 61432, 61433, 8080, 8018, 3008 только на `127.0.0.1`. Он создаёт фиксированные имена проектов `coursework-citus`, `coursework-citus-integrated`, `coursework-observation-integrated` и собственные тома. Не запускайте его поверх существующих одноимённых стендов или занятых портов. Не останавливайте чужие сервисы. Перед первым запуском выполните проверки ниже: при совпадении остановитесь и сначала выясните владельца ресурсов.

Эта функция очищает переменные, способные перенаправить запуск, и требует локального Unix-сокета Docker. Определите её в текущем терминале; повторите при открытии нового терминала.

```sh
citus_safe_env() {
  unset CITUS_DATABASE_URL CITUS_OBSERVATION_LOG POSTGRES_PASSWORD POSTGRES_PORT
  unset COMPOSE_PROJECT_NAME COMPOSE_PROJECT_DIRECTORY COMPOSE_FILE COMPOSE_ENV_FILES COMPOSE_PROFILES COMPOSE_REMOVE_ORPHANS COMPOSE_DISABLE_ENV_FILE DOCKER_DEFAULT_PLATFORM
  unset OBS_DSN OBS_PILOT_ENV OBS_CITUS_PORT OBS_CITUS_PROJECT OBS_SHOP_PORT OBS_SHOP_URL OBS_COLLECTOR OBS_DB_PASSWORD OBS_GRAFANA_PASSWORD GRAFANA_ADMIN_PASSWORD ORDER_REQUEST_TTL_SECONDS
  unset PGHOST PGHOSTADDR PGPORT PGUSER PGDATABASE PGPASSWORD PGSERVICE PGSERVICEFILE PGOPTIONS PGSSLMODE
  if [ -n "${DOCKER_HOST-}" ] || [ -n "${DOCKER_CONTEXT-}" ]; then
    printf 'Уберите переопределение Docker-контекста и проверьте локальный Docker.\n' >&2; return 1
  fi
  context=$(docker context show) || return 1
  endpoint=$(docker context inspect "$context" --format '{{ .Endpoints.docker.Host }}') || return 1
  case "$endpoint" in unix://*) return 0 ;; *) printf 'Нужен локальный Unix-сокет Docker.\n' >&2; return 1 ;; esac
}
```

```sh
(
  set -eu
  citus_safe_env
  docker info >/dev/null
  volumes=$(docker volume ls --format '{{.Name}}')
  for volume in coursework-citus-coordinator-data coursework-citus-worker-1-data coursework-citus-worker-2-data coursework-citus-integrated-coordinator-data coursework-citus-integrated-worker-1-data coursework-citus-integrated-worker-2-data coursework-citus-integrated-worker-3-data coursework-observation-integrated-history-data coursework-observation-integrated-grafana-data; do
    if printf '%s\n' "$volumes" | grep -Fxq -- "$volume"; then printf 'Уже существует том %s; остановка.\n' "$volume" >&2; exit 1; fi
  done
  for project in coursework-citus coursework-citus-integrated coursework-observation-integrated; do
    containers=$(docker ps -aq --filter "label=com.docker.compose.project=$project")
    [ -z "$containers" ] || { printf 'Проект %s уже существует; остановка.\n' "$project" >&2; exit 1; }
  done
  networks=$(docker network ls --format '{{.Name}}')
  for network in coursework-citus-network coursework-citus-integrated-network coursework-observation-integrated_default; do
    if printf '%s\n' "$networks" | grep -Fxq -- "$network"; then printf 'Сеть %s уже существует; остановка.\n' "$network" >&2; exit 1; fi
  done
  python3.12 - <<'PY'
import socket
for port in (56432, 61432, 61433, 8080, 8018, 3008):
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', port))
print('Порты свободны.')
PY
)
```

## Своя исходная база

Запускайте последовательно из корня клона. Каждый блок прекращается при первой ошибке. Пилот создаёт собственный `.env`, три тома и данные схемы `pilot`. Команда `verify` проверяет сохранность после перезапуска и создаёт маркер, нужный последующей проверке магазина; она перезапускает только контейнеры собственного пилота. Его `.env` копируется только в локальный исходный магазин. Не переносите пароль между компьютерами и не добавляйте `.env` в Git.

```sh
(
  set -eu
  citus_safe_env
  cd source/bootstrap/citus-pilot
  [ ! -e .env ] || { printf 'Локальный .env уже существует; остановка.\n' >&2; exit 1; }
  python3.12 pilot.py up
  python3.12 pilot.py verify
  python3.12 pilot.py status
  cd ../citus-shop
  [ ! -e .env ] || { printf 'Локальный .env уже существует; остановка.\n' >&2; exit 1; }
  umask 077
  set -C
  cat ../citus-pilot/.env > .env
  python3.12 manage.py setup
  .venv/bin/python manage.py prepare
  .venv/bin/python manage.py verify
)
```

## Объединённый стенд и наблюдение

`init` читает созданную выше исходную базу и переносит её в отдельный кластер. Пароли для него создаются локально. Он отказывается заменять готовые схемы, но проверка отсутствия предыдущих томов выше обязательна.

```sh
(
  set -eu
  citus_safe_env
  cd source/integrated/citus-shop
  [ ! -e .env ] && [ ! -e ../citus-integrated/.env ] && [ ! -e ../citus-observability/.env ] || { printf 'Локальные настройки уже существуют; остановка.\n' >&2; exit 1; }
  python3.12 manage.py setup
  .venv/bin/python ../citus-integrated/lab.py setup
  .venv/bin/python ../citus-integrated/lab.py init --source-env ../../bootstrap/citus-shop/.env --source-port 56432
  python3.12 ../citus-observability/manage.py setup
  ../citus-observability/.venv/bin/python ../citus-observability/manage.py up
)
```

При успешной миграции исходный пилот можно остановить, сохранив его тома и `.env`:

```sh
( set -eu; citus_safe_env; python3.12 source/bootstrap/citus-pilot/pilot.py stop )
```

## Проверка, повторный запуск и остановка

```sh
(
  set -eu
  citus_safe_env
  cd source/integrated/citus-shop
  .venv/bin/python ../citus-integrated/lab.py status
  ../citus-observability/.venv/bin/python ../citus-observability/manage.py status
  curl -fsS http://127.0.0.1:8080/api/health
  curl -fsS http://127.0.0.1:8018/api/status
  curl -fsS http://127.0.0.1:3008/api/health
)
```

Откройте [магазин](http://127.0.0.1:8080), [наблюдение](http://127.0.0.1:8018) и [Grafana](http://127.0.0.1:3008/d/citus-observation). Выберите магазин, добавьте тестовый товар и проверьте результат заявки. Health-запрос сам по себе не подтверждает корректность заказа.

Штатная остановка без удаления томов и паролей:

```sh
(
  set -eu
  citus_safe_env
  cd source/integrated/citus-shop
  ../citus-observability/.venv/bin/python ../citus-observability/manage.py stop
  docker compose --project-directory ../citus-integrated -f ../citus-integrated/compose.yaml stop
)
```

Повторный запуск подготовленной базы:

```sh
(
  set -eu
  citus_safe_env
  cd source/integrated/citus-shop
  .venv/bin/python ../citus-integrated/lab.py up
  ../citus-observability/.venv/bin/python ../citus-observability/manage.py up
)
```

Тома, локальные `.env` и `state/` остаются на устройстве. Для полной очистки сначала сохраните нужные данные и проверьте принадлежность каждого тома; массовые команды очистки Docker не используйте. При ошибке не продолжайте следующие шаги: сохраните сообщение без значений паролей и используйте материалы защиты и ранее записанные результаты.
