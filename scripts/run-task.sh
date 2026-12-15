#!/usr/bin/env bash
# Запуск ТЕСТА ОДНОГО ЗАДАНИЯ учебной ветки learn:
#
#   scripts/run-task.sh N        (N = номер задания, 1..38)
#
# эквивалентно:
#
#   mvn test -Dgroups=taskNN -pl tasks
#
# Примеры:
#   scripts/run-task.sh 1   -> mvn test -Dgroups=task01 -pl tasks
#   scripts/run-task.sh 17  -> mvn test -Dgroups=task17 -pl tasks
set -euo pipefail

if [[ $# -lt 1 || ! "$1" =~ ^[0-9]+$ ]]; then
  echo "Использование: scripts/run-task.sh N   (N = номер задания 1..38)" >&2
  exit 1
fi

N="$1"
TAG=$(printf 'task%02d' "$N")
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

cd "$ROOT"
mvn test -Dgroups="$TAG" -pl tasks
