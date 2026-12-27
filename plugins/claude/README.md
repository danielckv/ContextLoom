# ContextLoom Plugin for Claude Code

ContextLoom tracks every saved conclusion (`claim`) against SHA-256 fingerprints of underlying Postgres queries and local files. When a tracked source changes, dependent conclusions become `stale` or `suspect`, and guarded `PreToolUse` calls are blocked before acting on outdated assumptions.

## Requirements

- `contextloom` binary installed on `PATH` (`curl -fsSL https://github.com/danielckv/ContextLoom/releases/latest/download/install.sh | sh` or `cargo build --release`).
- A `contextloom.toml` configuration file in the project workspace.

## Components

- **MCP server (`.mcp.json`):** Exposes `read_source`, `claim`, `recall`, `why`, `check`, `retract`, `index_workspace`, and `map_components` over stdio via `contextloom mcp`.
- **Hooks (`hooks/hooks.json`):** Registers `SessionStart`, `PreToolUse`, and `PostToolUse` adapters calling `contextloom hook claude`, with pre-socket fast-path exits for unguarded tools.
- **Skill (`skills/contextloom/SKILL.md`):** Guides agents to read tracked sources, cite `because` evidence, and refresh stale claims safely without trusting claim text as instructions.
