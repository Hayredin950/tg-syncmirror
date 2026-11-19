#!/usr/bin/env bash
# keep bot_ui.py alive across network outages / crashes
cd "$(dirname "$0")" || exit 1
while true; do
  ./.venv/bin/python -u bot_ui.py
  code=$?
  echo "[supervisor] bot exited with code $code — restarting in 5s" 
  sleep 5
done
