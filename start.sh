#!/usr/bin/env bash
# start the interactive mirror bot (systemd if available, else supervisor)
cd "$(dirname "$0")" || exit 1
if [ -f "$HOME/.config/systemd/user/syncmirror-bot.service" ]; then
  systemctl --user start syncmirror-bot.service
  echo "started (systemd); log: $(pwd)/bot_ui.log"
  exit 0
fi
if pgrep -f "[s]upervise.sh" >/dev/null; then
  echo "bot_ui.py is already running"
  exit 0
fi
setsid nohup ./supervise.sh >> bot_ui.log 2>&1 < /dev/null &
echo "started; log: $(pwd)/bot_ui.log"
