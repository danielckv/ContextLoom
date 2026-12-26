# Dropstitch Plugin for Antigravity CLI

Dropstitch tracks saved conclusions (`claim`) against SHA-256 fingerprints of Postgres query results and repository files. When an underlying source changes, dependent claims become `stale` or `suspect`, and guarded `PreToolUse` tool calls are blocked before acting on outdated data.

## Requirements

- `dropstitch` binary available on `PATH`.
- A `dropstitch.toml` configuration file in the project workspace.

## Components

- **MCP server (`mcp_config.json`):** Launches `dropstitch mcp` over stdio for `read_source`, `claim`, `recall`, `why`, `check`, `retract`, `index_workspace`, and `map_components`.
- **Hooks (`hooks.json`):** Registers CLI `SessionStart`, `PreToolUse`, and `PostToolUse` adapters calling `dropstitch hook agy`, including unwrapping `call_mcp_tool` names and filtering errored reads.
- **Skill (`skills/dropstitch/SKILL.md`):** Documents tracked reading, citing `because` evidence, and refreshing stale claims safely.
