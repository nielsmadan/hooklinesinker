# Changelog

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
