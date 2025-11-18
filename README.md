[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/0ek2UV58)

# Distributed Text File System — Quickstart

This tree builds three binaries:

* `name_server/ns_main`
* `storage_server/ss_main`
* `client/client_main`

Each process persists state in **its own working directory** (files, metadata, logs, sockets). Launch every Name Server, Storage Server, and Client from separate directories—never share one directory or port pair between processes.

```
repo/
  name_server/
  storage_server/
  client/
ns_1/      # run ns_main here
ss_1/      # run storage server #1 here
ss_2/
client_1/
```

## Build

From the repo root:

```
make          # builds everything (proto regeneration happens automatically)
```

## Storage Server Environment Variables

`ss_main` calls `apply_env_overrides` during initialization, so the following variables are read **before** CLI parsing. All are optional; any CLI flag overrides the environment value.

| Variable          | Default               | Purpose |
|-------------------|-----------------------|---------|
| `SS_NS_HOST`      | `127.0.0.1`           | Hostname / IP of the Name Server’s SS-control listener |
| `SS_NS_PORT`      | `7001`                | TCP port of the Name Server’s SS-control listener |
| `SS_CLIENT_ADDR`  | `0.0.0.0`             | Bind address for the SS client listener |
| `SS_CLIENT_PORT`  | `7200`                | Bind port for the SS client listener |
| `SS_CONTROL_ADDR` | `0.0.0.0`             | Local address used when dialing the NS control socket |
| `SS_CONTROL_PORT` | auto-assigned         | Local source port when dialing the NS control socket (set to pin) |
| `SS_DATA_ROOT`    | `.` (cwd)             | Root directory for per-file data and metadata |
| `SS_LOG_DIR`      | `$SS_DATA_ROOT/logs`  | Directory where `ss.log` is written |
| `HEARTBEAT`       | `5` (seconds)         | Interval between NS heartbeats (read directly in `runtime.c`) |

Logging persistence is controlled at compile time via `SS_LOG_PERSISTENT` (`storage_server/src/log.c`): set it to `0` to truncate `ss.log` on startup, `1` to append (default).

## Storage Server CLI Flags

Long-form flags mirror the same settings and take precedence over env vars:

| Flag                | Argument        | Meaning |
|---------------------|-----------------|---------|
| `--ns-host`         | `<host>`        | Override Name Server host |
| `--ns-port`         | `<port>`        | Override Name Server port |
| `--client-addr`     | `<addr>`        | Bind address for SS client listener |
| `--client-port`     | `<port>`        | Bind port for SS client listener |
| `--control-addr`    | `<addr>`        | Local address used when dialing NS control |
| `--control-port`    | `<port>`        | Local source port when dialing NS control |
| `--data-root`       | `<path>`        | Filesystem root for the server’s data |
| `--log-dir`         | `<path>`        | Directory for `ss.log` |
| `--help`            | *(none)*        | Print usage and exit |

> Evaluation order: defaults → environment variables → CLI flags.

## Run Order

1. **Build:** `make` (repo root).
2. **Name Server:** in its own directory (e.g., `ns_1/`):
   ```
   sudo ../name_server/ns_main
   ```
3. **Storage Servers:** each runs in an isolated directory (`ss_1/`, `ss_2/`, …) with **unique** client/control port pairs:
   ```
   sudo ../storage_server/ss_main --client-port 7300 --control-port 7301
   sudo ../storage_server/ss_main --client-port 7400 --control-port 7401
   ```
4. **Client:** in another directory (e.g., `client_1/`):
   ```
   ../client/client_main
   ```

> **Important:** Never reuse a working directory or a client/control port pair between two storage servers. Each process owns its directory and ports for the lifetime of the run.
