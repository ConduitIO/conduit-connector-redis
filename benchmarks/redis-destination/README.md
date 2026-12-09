# Benchmark: Redis stream destination, batch size and appendfsync

What this measures: the throughput of `generator -> standalone:redis (stream mode) -> redis:7`
in Conduit v0.22.2, as a function of the destination's `sdk.batch.size` / `sdk.batch.delay` and
Redis's `appendfsync` (`everysec`, `always`), because the destination issues one `WAITAOF 1 0`
per batch before it acknowledges it.

Method (from `benchi/METHODOLOGY.md` in ConduitIO/conduit): ground truth is read from Redis
(`XLEN` of the stream at 10 s and 50 s of a 60 s window), not from Conduit's metrics; one
discarded warm-up run; the conditions alternate and rotate each round; an A/A control (one
condition measured as two arms) gives the noise floor; medians with standard deviation.

Run: `./run.sh` (needs docker, benchi, `script`). Raw per-run results, the environment and the
summary are in `results/<timestamp>/`. See the connector README, "Durability and throughput".

## Result (run `20261208_213750`)

See `results/20261208_213750/summary.md` (medians, sd, cv, range, the A/A delta), `runs.csv` (every run, with the
load average before and after it) and `environment.txt`. Machine: Apple M-series laptop (16 CPUs, Docker Desktop with
8 GB) that other work shared; the recorded load averages ranged from about 3.3 to 11, so a run can be disturbed.
The `everysec` conditions are tight (cv 0.0% to 4.4%) and far apart; the `always` conditions are noisy (cv 11% to 17%,
A/A delta +13.5%) and their differences are not resolved. `sdk.batch.delay` was held at 100ms and not varied.
The rate is `(XLEN at 50 s - XLEN at 10 s) / 40 s`; the first 10 s absorb start-up.
