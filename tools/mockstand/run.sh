#!/bin/sh
# Запуск мок-стенда: единственная команда, флаги пробрасываются в main.py.
set -e
cd "$(dirname "$0")"
PY=./.venv/bin/python
if [ ! -x "$PY" ]; then
  python3 -m venv .venv >/dev/null 2>&1 && ./.venv/bin/pip install -q -r requirements.txt || true
  PY=./.venv/bin/python
fi
[ -x "$PY" ] || PY=$(command -v python3)
exec "$PY" main.py "$@"
