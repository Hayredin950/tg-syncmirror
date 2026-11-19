#!/usr/bin/env bash
# stop the bot and its supervisor
cd "$(dirname "$0")" || exit 1
pkill -f "[s]upervise.sh" 2>/dev/null
pkill -f "[.]venv/bin/python -u bot_ui.py" 2>/dev/null
sleep 1
pgrep -af "[s]upervise.sh|[.]venv/bin/python -u bot_ui.py" || echo "stopped"
