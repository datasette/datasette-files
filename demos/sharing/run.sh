#!/bin/bash
# Start the datasette-files sharing demo on http://localhost:8642/
#
# Runs straight from the sibling checkouts with `uv run --with-editable`,
# so a change to any of these plugins shows up on the next restart:
#
#   ../..                           datasette-files (this repository)
#   ../../../datasette-agent-file-attachments   (a worktree of datasette-agent
#                                               on its file-attachments branch)
#   ../../../datasette-acl
#   ../../../datasette-debug-gotham
set -e
cd "$(dirname "$0")"
PORT="${PORT:-8642}"

RUN=(
    uv run --no-project --prerelease allow
    --with-editable ../..
    --with-editable ../../../datasette-agent-file-attachments
    --with-editable ../../../datasette-acl
    --with-editable ../../../datasette-debug-gotham
    --with llm-echo
)

if [ ! -f workspace/newsdesk.db ]; then
    "${RUN[@]}" python seed.py
fi

exec "${RUN[@]}" datasette workspace/newsdesk.db \
    --internal workspace/internal.db \
    -c datasette.yaml \
    --port "$PORT"
