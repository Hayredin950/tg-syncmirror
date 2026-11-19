#!/usr/bin/env bash
# start the interactive mirror bot in the background
cd "$(dirname "$0")" || exit 1
if pgrep -f "[.]venv/bin/python -u bot_ui.py" >/dev/null; then
  echo "bot_ui.py is already running"
  exit 0
fi
setsid nohup ./.venv/bin/python -u bot_ui.py >> bot_ui.log 2>&1 < /dev/null &
echo "started; log: $(pwd)/bot_ui.log"
