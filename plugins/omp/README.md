# ContextLoom Extension for oh-my-pi

ContextLoom tracks saved conclusions (`claim`) against SHA-256 fingerprints of Postgres queries and local files. When a tracked source changes, dependent claims become `stale` or `suspect`, and guarded `tool_call` invocations are blocked before acting on outdated assumptions.

## Requirements

- `contextloom` binary available on `PATH` (`curl -fsSL https://github.com/danielckv/ContextLoom/releases/latest/download/install.sh | sh`).
- A `contextloom.toml` configuration file in the project workspace.

## Components

- **Extension (`src/index.ts`):** Handles `before_agent_start`, `tool_call`, and `tool_result`, forwarding full JSON event payloads over stdin to `contextloom hook omp <event>` so `bash` commands, inner `mcp__*` calls, and multi-file `edit` results (`details.path` and `details.perFileResults[]`) are captured.
- **MCP config (`.mcp.json`):** Exposes `read_source`, `claim`, `recall`, `why`, `check`, `retract`, `index_workspace`, and `map_components` via `contextloom mcp`.
- **Skill (`skills/contextloom/SKILL.md`):** Documents tracked reading, citing `because` evidence, and refreshing stale claims safely.
