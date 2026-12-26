#!/bin/sh
# xiaozhi-mcp-music 启动入口（macOS）。第一次先改 .env 里的 MCP_ENDPOINT。
cd "$(dirname "$0")" || exit 1
if grep -q "REPLACE_WITH_YOUR_TOKEN" .env 2>/dev/null; then
    echo "[xiaozhi-music-mcp] 还没填 token：请编辑 .env 的 MCP_ENDPOINT（来自 xiaozhi.me 控制台 -> 智能体 -> 配置角色 -> 扩展能力 -> MCP 接入点）" >&2
    exit 1
fi
exec .venv/bin/python bridge.py "$@"
