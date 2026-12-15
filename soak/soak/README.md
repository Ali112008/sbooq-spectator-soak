# Spectator chat soak (single CI job)

This runs the standalone spectator chat fixture and its load generator on one machine over loopback for 30 minutes. It is not the Sbooq application, does not use its database, credentials or routes, and needs no secrets, no Docker and no inbound network.

## Run it

1. Put `.github/workflows/spectator-chat-soak.yml` and the `soak/` folder at the root of a repository.
2. Actions tab, choose `spectator-chat-soak`, Run workflow, leave minutes at 30.
3. Read the job summary, then download the `spectator-chat-soak-results` artifact.

Expected wall time is about 31 minutes plus setup. The job fails if any check fails, if a sample is missing, or if no artifact is produced.

## What it exercises

- 96 normal spectators, 2 stalled transports (test-only header that models a client which stops consuming) and 2 paused readers, 100 streams total, held for the full run.
- Posts every 250 ms from rotating writers, so writes and fan-out are continuous rather than one opening burst.
- A renewal wave every quarter of the run: every spectator is disconnected and re-admitted with a fresh short-lived token, which exercises expiry and history replay under load.
- Two deliberate write bursts to confirm rate limits refuse excess.
- 25 extra admission attempts to confirm the room cap refuses them.
- A sample every 15 seconds of chat-process RSS, event-loop lag and store size, written to `timeline.ndjson` as it goes.
- A chat-only shutdown at the end, after which new connections and writes must be refused.

## Output

- `soak-results/results.json`: summary plus every check.
- `soak-results/timeline.ndjson`: one line per sample.
- `soak-results/summary.md`: the same checks as the job summary.
- `soak-results/aborted.json`: only when the run crashed early.

## What this cannot prove

- Nothing about Sbooq's nominations path, its database, its connection pool, nginx or CloudFront. The application is not on the runner.
- Nothing about real mobile clients: the load generator shares the runner, so the network path is loopback. The stalled probes model a stalled transport; they are not a mobile network.
- Nothing about production capacity. Two or four vCPU on a shared CI VM is not the production host.
