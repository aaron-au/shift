# Perf sprint baseline profiles, 2026-08-24

The pprof profiles behind "Perf sprint baseline" in `docs/bench-M1.md`. They
are the before picture for the ndjson and aggregate work (issues #1 and #3),
so a later run has something to diff against rather than a table of numbers
somebody has to trust.

Go writes symbolised profiles, so none of these need the binary:

```
go tool pprof -top -cum docs/bench-profiles/2026-08-24-perf-baseline/transform.cpu.pprof
go tool pprof -http=: docs/bench-profiles/2026-08-24-perf-baseline/aggregate.alloc.pprof
```

| File | Command that produced it |
|---|---|
| `transform.cpu.pprof` | `shift-bench -scenario transform -bytes 1GiB -warmup -runs 3 -cpuprofile …` |
| `transform.alloc.pprof` | `shift-bench -scenario transform -bytes 1GiB -runs 1 -memprofile …` |
| `csv.cpu.pprof` | `shift-bench -scenario csv -bytes 1GiB -warmup -runs 3 -cpuprofile …` |
| `aggregate.cpu.pprof` | `shift-bench -scenario aggregate -bytes 1GiB -watermark 2MiB -groups 1000000 -runs 1 -cpuprofile …` |
| `aggregate.alloc.pprof` | `shift-bench -scenario aggregate -bytes 1GiB -watermark 2MiB -groups 1000000 -runs 1 -memprofile …` |

Machine: Apple M4 Max, darwin/arm64, 14 cores, 36 GiB, Go 1.26.6. Single
pipeline, so one core is doing the work whatever the core count says.

Two things to know before reading them.

CPU sampling starts after the warmup run, so a `-warmup -runs 3` profile
covers three steady-state runs and nothing else. Divide by three for
per-run seconds.

The heap profile is `alloc_space` and is cumulative for the process, which
is why the two alloc profiles here were taken with `-runs 1` and no warmup.
Read one of those and the totals line up with the report's `heap` line.

Everything in these profiles was measured after the generator stopped using
`fmt.Appendf`. Do not compare them against numbers from before 2026-08-24:
the harness used to spend 22% of its CPU synthesising input inside the timed
read stage. `docs/bench-M1.md` has the arithmetic.
