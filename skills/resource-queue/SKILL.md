---
name: resource-queue
description: Coordinate commands from multiple agents sharing finite hardware on one machine. Use for GPU benchmarks, simulators, heavy builds, or test suites that compete for shared machine capacity.
---

# Resource Queue

Use the same queue directory and pool names as every agent competing for the hardware. Pass `--queue DIRECTORY` before the subcommand or set `RESOURCE_QUEUE_DIR`. Confirm the existing pool capacities with `resource-queue status` before scheduling work. When setting up a queue at the user's request, assign one slot to an exclusive resource and enough slots for genuinely interchangeable devices. A slot represents capacity. Name individual device pools when the command must claim one specific device.

Reserve the same pool for workloads that compete for the same bottleneck.
A CPU-heavy build or test suite can skew a GPU benchmark through CPU, memory,
or disk contention. Both can request `workstation=1` on a new queue or the
pool name participants already use, such as `gpu=1`.

One dispatcher runs per queue. For a new queue, start `resource-queue run` in a durable terminal or session. When a queue already has a dispatcher, submit jobs to it.

```sh
resource-queue submit --require gpu=1 --label candidate --cwd /path/to/worktree -- npm run benchmark
resource-queue wait JOB_ID --timeout 600
resource-queue logs JOB_ID
```

Record the ID returned by `submit`. Repeat `--require NAME=UNITS` for jobs that need multiple pools at once. Submit the full sequence as one command when a comparison needs uninterrupted access across control and candidate runs. Commands inherit the dispatcher's environment. Put per-job arguments and environment overrides in the submitted command.

While waiting, work on changes that can run alongside the measurement. Keep builds and setup outside the reservation when they will leave other agents' measurements undisturbed. A `wait` timeout leaves the submitted job in place. Check that ID with `status` before retrying. Use `cancel JOB_ID` for your own obsolete job.

After a dispatcher crash, an active job can still own its reservation. Inspect its job record and verify that the old process group is gone before using `recover JOB_ID --confirm-stopped`. A job may be recorded as `starting` without its PID. In that case verify the old command from its stored arguments, working directory, timestamps, and log before releasing the slots.

For installation, options, and recovery details, see the [Resource Queue repository](https://github.com/firtoz/resource-queue).
