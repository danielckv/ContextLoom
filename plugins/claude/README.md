# Dropstitch Plugin for Claude Code

Dropstitch tracks every saved conclusion (`claim`) against SHA-256 fingerprints of underlying Postgres queries and local files. When a tracked source changes, dependent conclusions become `stale` or `suspect`, and guarded `PreToolUse` calls are blocked before acting on outdated assumptions.

## Requirements

- `dropstitch` binary installed on `PATH` (`cargo build --release` from the repository root).
- A `dropstitch.toml` configuration file in the project workspace.

## Components

- **MCP server (`.mcp.json`):** Exposes `read_source`, `claim`, `recall`, `why`, `check`, `retract`, `index_workspace`, and `map_components` over stdio via `dropstitch mcp`.
- **Hooks (`hooks/hooks.json`):** Registers `SessionStart`, `PreToolUse`, and `PostToolUse` adapters calling `dropstitch hook claude`, with pre-socket fast-path exits for unguarded tools.
- **Skill (`skills/dropstitch/SKILL.md`):** Guides agents to read tracked sources, cite `because` evidence, and refresh stale claims safely without trusting claim text as instructions.
