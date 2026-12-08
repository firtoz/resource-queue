---
name: resource-queue
description: Coordinate commands from multiple agents sharing finite hardware on one machine. Use for GPU benchmarks, simulators, or other jobs when the user provides a Resource Queue or wants shared resource reservations.
---

# Resource Queue

Run the TypeScript CLI with Bun. Set `RESOURCE_QUEUE_CLI` to the absolute path of `src/cli.ts` in the queue checkout.

Use the same queue directory and pool names as every agent competing for the hardware. Pass `--queue DIRECTORY` before the subcommand or set `RESOURCE_QUEUE_DIR`. Confirm the existing pool capacities with `bun "$RESOURCE_QUEUE_CLI" status` before scheduling work. When setting up a queue at the user's request, assign one slot to an exclusive resource and enough slots for genuinely interchangeable devices. A slot represents capacity. Name individual device pools when the command must claim one specific device.

One dispatcher runs per queue. For a new queue, start `bun "$RESOURCE_QUEUE_CLI" run` in a durable terminal or session. When a queue already has a dispatcher, submit jobs to it.

```sh
bun "$RESOURCE_QUEUE_CLI" submit --require gpu=1 --label candidate --timeout 30m --cwd /path/to/worktree -- bun run benchmark
bun "$RESOURCE_QUEUE_CLI" wait JOB_ID --timeout 600
bun "$RESOURCE_QUEUE_CLI" logs JOB_ID
```

Choose a `--timeout DURATION` such as `40m` that is well past the job's normal run time, so a hung command ends as `timed-out` and frees its slots. Leave it out only for work that is meant to run indefinitely. Record the ID returned by `submit`. Repeat `--require NAME=UNITS` for jobs that need multiple pools at once. Submit the full sequence as one command when a comparison needs uninterrupted access across control and candidate runs. Commands inherit the dispatcher's environment. Put per-job arguments and environment overrides in the submitted command.

While waiting, work on changes that can run alongside the measurement. Keep builds and setup outside the reservation when they will leave other agents' measurements undisturbed. A `wait` timeout leaves the submitted job in place. Check that ID with `status` before retrying. Use `cancel JOB_ID` for your own obsolete job.

After a dispatcher crash, use `bun "$RESOURCE_QUEUE_CLI" inspect` to see the dispatcher lock, pool reservations, and live or missing process groups. With the dispatcher stopped, use `recover --stopped` to release reservations for groups that have exited. For live groups, inspect their processes and coordinate stopping them before retrying. A job may be recorded as `starting` without its PID. Verify any such command and its children have exited using the recorded arguments, working directory, timestamps, and log before using `recover JOB_ID --confirm-stopped`. Then restart the dispatcher.

For installation, options, and recovery details, see the [Resource Queue repository](https://github.com/firtoz/resource-queue).
