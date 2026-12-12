# Loop contract: wire the official ReMe plugin into DSH

## Final goal

`formem` becomes the user's own memory engine: DSH carries memory from the second
sentence on, memory stays as readable and editable Markdown the user owns, and
what is worth remembering is decided by our own code rather than a vendor's
extraction schedule.

## Starting point

- `~/Projects/formem` is a Python 3.13 / uv project; `reme-ai` 0.4.1.1 is
  installed and `reme start` serves `127.0.0.1:2333`. ReMe's default workspace is
  `~/.reme`.
- The official DSH adapter `@agentscope-ai/reme-dsh-plugin` 0.1.3 ships a
  `reme_search` tool, injects one memory-usage guidance message at
  `agent/created`, captures session events into `auto_memory`, runs `auto_dream`
  on a daily cron, and manages the ReMe environment. It has no per-turn recall:
  `agent/pre-step` and `systemPrompt` appear zero times in its bundle.
- Its config defaults matter for cost: `autoMemoryEnabled` and
  `autoDreamEnabled` are both **true**, `language` is `en`,
  `remeWorkspaceDir` empty means `~/.reme`, `autoStart` is false.
- The running DSH is declared from Nix through `programs.dsh.plugins`, and
  `~/.dsh/profiles` is not its source of truth, so `dsh plugin add` cannot
  install this.

## Minimum closed loop

- Endpoint: in DSH, a question that depends only on a past fact makes the model
  call `reme_search` and use a memory written into `~/.reme`, with the exact
  marker appearing in the final answer.
- Boundary: no service persistence (systemd unit or `autoStart`), no per-turn
  injection, no custom ReMe plugin, no panel, no history import, and no
  `auto_memory` / `auto_dream` model configuration.

## Principle and decisions

- The plugin is declared in Nix as a package with explicit config, because the
  running DSH is composed from `programs.dsh.plugins` and a profile-level install
  would be ignored.
- Config keeps every default that costs money switched off at declaration time:
  `autoMemoryEnabled = false`, `autoDreamEnabled = false`, `language = "zh"`.
  `remeWorkspaceDir`, `endpoint` and `autoStart` stay at their defaults, so the
  workspace is `~/.reme` and the service is expected to be running already.
- The memory workspace is `~/.reme` and deliberately **not** inside `formem`:
  that repository is the plugin this user intends to publish, and private memory
  must not be part of it.
- Verification runs against a real DSH instance: read the live Config projection
  to prove the row loaded, then drive one headless session and assert on the tool
  call and the answer text.

## Acceptance

- Automated:
  - Command: `nix eval .#nixosConfigurations.Minisforum.config.system.build.toplevel.drvPath`
    for assembly, then the live checks below.
  - Cases:
    - The live Config projection lists a `reme-memory` row and the agent's tool
      list contains `reme_search`.
    - After `reme write` seeds a memory with a unique marker, a headless session
      asked a question that only that memory answers calls `reme_search` and the
      tool result carries the marker.
    - The same session's final answer contains the marker, proving the retrieved
      memory was used rather than merely fetched.
    - With ReMe stopped, `reme_search` answers a clear failure and the session
      still finishes normally.
    - A session run end to end creates no new `daily/` entry under `~/.reme` and
      no unexpected directory under `~/.dsh`, proving the default configuration
      spends no model calls in the background.
- Default behaviour: after the switch `reme_search` is usable with no further
  configuration; `auto_memory` and `auto_dream` stay off, so nothing runs in the
  background; memory lands in `~/.reme`; a stopped ReMe is not started
  automatically and the tool reports the failure instead of hanging.

## Key path

1. Declare the plugin in the NixOS module, run the eval check, then drive the live
   checks above to green.
2. Independent review: once the implementation and the automated acceptance pass,
   start an independent sub-agent that took no part in writing it to review the
   change against this contract; on blocking issues, fix them and review again,
   at most 3 rounds. Record the exact change id under review and freeze that layer
   until the verdict lands.
3. Hand off to the loop review: once the independent review passes, prompt moving
   into `loop-iterate`.
