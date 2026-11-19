#!/usr/bin/env bash
# stop the bot (systemd if available, else supervisor + process)
cd "$(dirname "$0")" || exit 1
if [ -f "$HOME/.config/systemd/user/syncmirror-bot.service" ]; then
  systemctl --user stop syncmirror-bot.service
  echo "stopped"
  exit 0
fi
pkill -f "[s]upervise.sh" 2>/dev/null
pkill -f "[.]venv/bin/python -u bot_ui[.]py" 2>/dev/null
sleep 1
pgrep -af "[s]upervise.sh|[.]venv/bin/python -u bot_ui[.]py" || echo "stopped"
