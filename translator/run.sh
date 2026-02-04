#!/bin/bash

# Kill background processes on exit
trap "exit" INT TERM
trap "kill 0" EXIT

echo "🚀 Starting Translator Server..."
python3 translator_server.py &
SERVER_PID=$!

echo "⏳ Waiting for server to initialize..."
sleep 2

echo "🎨 Starting Translator UI..."
python3 translator_ui.py &
UI_PID=$!

echo "✅ System running!"
echo "   - Server: ws://localhost:8765"
echo "   - UI: http://localhost:8080"
echo "Press Ctrl+C to stop."

wait
