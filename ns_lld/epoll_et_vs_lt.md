# Epoll Modes — ET vs LT: Choice, Trade‑offs, and Migration

## What LT and ET mean

- Level‑Triggered (LT):
  - epoll reports readiness as long as the condition remains true (e.g., there is unread data). You may get repeated EPOLLIN events until you consume all bytes.
  - Safe default; forgetting to fully drain the socket does not “lose” notifications—another EPOLLIN will arrive.
- Edge‑Triggered (ET):
  - epoll reports readiness only on state transitions (e.g., from empty → data available). If you do not drain until EAGAIN, you may never get another EPOLLIN for the same data.
  - Requires non‑blocking sockets and strict “drain loops” (read/write until EAGAIN) and careful rearming when using EPOLLONESHOT.

## Why we chose ET for the NS

- Fewer syscalls under load:
  - With ET, a busy connection generates fewer repeated epoll events; workers process bursts of I/O in one wakeup (good cache locality, fewer context switches).
- Predictable wakeups with EPOLLONESHOT:
  - Single owner per fd and explicit rearm reduce accidental re‑entrancy and simplify ownership.
- High fan‑in suitability:
  - NS has many persistent control sockets (clients + SS). ET scales well where many fds often remain readable; LT would keep waking us for “still readable” sockets.

## Does ET make it harder to implement?

- Yes, ET is stricter:
  - You must drain read/write fully until EAGAIN on every event; partial reads/writes require loops.
  - Every code path must rearm the fd (with EPOLLONESHOT) only after the state is coherent (e.g., outbox empty, or still interested in EPOLLIN).
  - Bugs manifest as stuck sockets (no further events) rather than “noisy” extra events (as in LT).
- Mitigations in this design:
  - Uniform helpers (ns_rx_feed, ns_queue_tx) ensure we drain to EAGAIN and rearm consistently.
  - Outgoing writes use an explicit outbox; we enable EPOLLOUT only when needed and disable it when drained.

## What do others do (industry norms)?

- Both modes are used in production:
  - ET is common in high‑performance servers and proxies that batch I/O (many event loops use ET with EPOLLONESHOT), e.g., nginx on kqueue/epoll, various custom HFT/event frameworks.
  - LT is common in portability libraries and general app frameworks prioritizing simplicity (e.g., libevent/libuv default to LT semantics on Linux epoll and emulate cross‑platform behavior).
- Either choice is acceptable if you code to the mode’s discipline. Our design leans toward ET for throughput and reduced epoll churn.

## How hard is it to switch to LT later?

- Easy if you follow ET discipline from day one:
  - Because we already drain until EAGAIN and gate EPOLLOUT explicitly, switching to LT is mainly a matter of epoll flags.
- Mechanical steps:
  - Replace `EPOLLET | EPOLLONESHOT` with just `EPOLLIN|EPOLLRDHUP|EPOLLERR` (and add `EPOLLOUT` as needed) when registering/modifying fds.
  - Remove per‑event rearm requirements (no need for EPOLLONESHOT); still safe to keep drain‑loops.
  - Keep non‑blocking sockets; LT also works with them.
- Gotchas when moving from LT → ET (if we ever go the other way):
  - Ensure all handlers already drain to EAGAIN; otherwise, you will miss wakeups under ET.

## TL;DR

- LT = simpler, more wakeups; ET = fewer wakeups, stricter discipline.
- We chose ET (+ EPOLLONESHOT) for scalability and cache‑friendly bursts.
- The implementation style (drain loops, explicit rearm) keeps migration to LT low‑risk if required.
