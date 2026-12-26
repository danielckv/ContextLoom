# Dropstitch Extension for oh-my-pi

Dropstitch tracks saved conclusions (`claim`) against SHA-256 fingerprints of Postgres queries and local files. When a tracked source changes, dependent claims become `stale` or `suspect`, and guarded `tool_call` invocations are blocked before acting on outdated assumptions.

## Requirements

- `dropstitch` binary available on `PATH`.
- A `dropstitch.toml` configuration file in the project workspace.

## Components

- **Extension (`src/index.ts`):** Handles `before_agent_start`, `tool_call`, and `tool_result`, forwarding full JSON event payloads over stdin to `dropstitch hook omp <event>` so `bash` commands, inner `mcp__*` calls, and multi-file `edit` results (`details.path` and `details.perFileResults[]`) are captured.
- **MCP config (`.mcp.json`):** Exposes `read_source`, `claim`, `recall`, `why`, `check`, `retract`, `index_workspace`, and `map_components` via `dropstitch mcp`.
- **Skill (`skills/dropstitch/SKILL.md`):** Documents tracked reading, citing `because` evidence, and refreshing stale claims safely.
