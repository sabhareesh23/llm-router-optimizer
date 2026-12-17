#!/bin/bash
# Usage:  ./demo.sh reset   → back to normal
#         ./demo.sh spike   → inject the German spike

if [ "$1" == "reset" ]; then
  echo "🔄 Resetting to normal..."
  docker compose stop orchestrator
  docker compose --profile setup run --rm setup python scripts/generate_telemetry.py --reset
  docker compose up -d
  echo "✅ Done. Wait ~1 minute for the orchestrator to reprocess the data."

elif [ "$1" == "spike" ]; then
  echo "💥 Injecting German spike..."
  docker compose exec orchestrator python scripts/demo_inject_spike.py
  echo "✅ Done. Watch the dashboard update within ~1 minute."

else
  echo "Use: ./demo.sh reset   or   ./demo.sh spike"
fi