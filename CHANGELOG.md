# Changelog

## 1.10.1 - 2027-01-01

### Fixes

- Use a small fixture for the install transaction test (#60)
- Report Antigravity and Pi turn errors (#61)
- Clean up test fixtures automatically (#62)
- Keep Claude subagent permission prompts visible through root activity (#63)
- Report Pi idle after a busy status ledger (#65)
- Keep missed hooks out of session poll problems (#66)
- Emit Pi session transcript path in adapter hooks (#67)

## 1.10.0 - 2026-12-29

### Features

- Report lastPromptAt and Codex root awaitingUser on status events (#58)
- Report Claude background work and scheduled wakeups on status events (#59)

### Fixes

- Honor CLAUDE_CONFIG_DIR for Claude hooks (#52)
- Preserve symlinked agent configuration and adapter files (#55)
- Bound the OpenCode burst test recorder wait (#56)
- Budget ingest environment probes and narrow process lookups (#57)
- Remember the declared executable owner (#51)

## 1.9.1 - 2026-12-28

### Fixes

- Harden release scripts, Justfile recipes, Lefthook, and CI
- Harden ingest normalization, Codex index scan, and activity details
- Harden hook config directory locking, atomic writes, and JSON reconciliation
- Harden binary activation, declaration trust, and scoped uninstall
- Harden Pi and OpenCode adapters and example sink server
- Harden session state ordering, child isolation, convergence, and locks
- Redact sink and TOML errors and harden doctor and CLI error handling
- Identify harness and known event in ingest stdin read-failure diagnostics (#50)

## 1.9.0 - 2026-12-27

### Features

- Retain an idle Codex or Antigravity session past 24 hours
- Add sessions refresh-tmux to push current tmux terminals to sinks (#37)

### Fixes

- Keep sink fan-out failures out of session health (#35)
- Report consumer store open failures as sink diagnostics (#38)
- Preserve concurrent sink delivery outcomes (#39)
- Settle Claude question and approval dialogs (#40)
- Recognize previously declared executables as drifted hooks (#41)
- Enforce protocol compatibility for declared executables (#42)

## 1.8.0 - 2026-12-19

### Features

- Add status revisions

### Fixes

- Retry temporarily busy executable probes (#31)

## 1.7.1 - 2026-12-19

### Fixes

- Refresh terminal identity on tmux reattach (#30)
- Accept Antigravity root hooks

## 1.7.0 - 2026-12-15

### Features

- Report OpenCode 2.x sessions

## 1.6.0 - 2026-12-12

### Features

- Declare a deployed active executable and back off failing sinks
