# Resource Queue

Resource Queue lets agents share a machine without their GPU, simulator, or benchmark runs interfering with each other. Agents submit commands from their own working directories. One dispatcher starts them when the requested slots are available and records timing, exit status, and logs.

For example, give a GPU one slot and a pair of interchangeable simulators two slots. Two simulator jobs can run together while a GPU job runs independently. A job that needs both waits until there is room in both pools.

## Install

Resource Queue runs directly from TypeScript on Linux or macOS. It uses Bun 1.4.4 and has no runtime package dependencies. [Install Bun](https://bun.com/docs/installation)

```sh
git clone https://github.com/firtoz/resource-queue.git
cd resource-queue
bun install --frozen-lockfile
export RESOURCE_QUEUE_CLI="$PWD/src/cli.ts"
bun "$RESOURCE_QUEUE_CLI" --help
```

Keep the checkout at a stable path. In each participating terminal, point `RESOURCE_QUEUE_CLI` at that same absolute path to `src/cli.ts`.

## Share a machine

Choose one absolute queue directory and give the path to every participating agent. Use the same queue for work that competes for the same hardware.

```sh
export RESOURCE_QUEUE_DIR="$HOME/.local/state/resource-queue/workstation"
bun "$RESOURCE_QUEUE_CLI" init --pool gpu=1 --pool simulator=2
bun "$RESOURCE_QUEUE_CLI" run
```

Keep `run` active in a terminal. Only one dispatcher can run per queue. Each pool counts slots. Queue state lives in the chosen directory. Create a new queue when you need different capacities, after draining the old queue if both use the same hardware.

In each agent's terminal, export the same queue path or pass `--queue DIRECTORY` before the subcommand. Submit a command from its working directory or specify one with `--cwd`.

```sh
bun "$RESOURCE_QUEUE_CLI" submit --require gpu=1 --label render-baseline -- bun run benchmark
bun "$RESOURCE_QUEUE_CLI" submit --require simulator=1 --label app-smoke -- bun run test:mobile
bun "$RESOURCE_QUEUE_CLI" submit --require gpu=1 --require simulator=1 --label integration -- bun run test:integration
```

If tests must select an individual simulator, configure `--pool sim-a=1 --pool sim-b=1` and pass the corresponding device ID as part of the job. For example, `bun "$RESOURCE_QUEUE_CLI" submit --require sim-a=1 -- env DEVICE_ID=simulator-a-id bun run test:mobile` reserves `sim-a`. Your test command uses `DEVICE_ID` to select the device. A shared capacity of `simulator=2` tracks how many jobs may run at once. Device selection is up to the job or its allocator.

The command and each argument after `--` go directly to the child process. It inherits the dispatcher's environment and receives no interactive input. Use an absolute executable path or the dispatcher's `PATH`. For per-job environment variables, use an explicit command such as `env MODE=baseline bun run benchmark`. Use commands that keep their work in the launched process group. The queue coordinates participating commands on one machine and relies on the trust of everyone who can submit to it. The queue directory can contain job arguments, working paths and logs.

Add `--timeout DURATION` (`90`, `90s`, `30m` or `2h`) to stop a job that runs abnormally long. The submitter chooses it because some work is meant to run for hours. Jobs without one have no limit. The clock starts at launch. At the deadline the dispatcher stops the job's process group as `cancel` does, including descendants left behind after the command exits. The job then ends as `timed-out` and frees its slots.

Each submission returns JSON with an integer job ID. Keep the ID or provide a label when coordinating with other agents.

```sh
bun "$RESOURCE_QUEUE_CLI" status
bun "$RESOURCE_QUEUE_CLI" inspect
bun "$RESOURCE_QUEUE_CLI" status 1
bun "$RESOURCE_QUEUE_CLI" wait 1 --timeout 600
bun "$RESOURCE_QUEUE_CLI" logs 1
```

`wait` returns the job record and exits with 0 for success, 1 for a different terminal state, or 124 for a client-side timeout. A timeout leaves the job queued or running. Run fixed batches with `bun "$RESOURCE_QUEUE_CLI" run --until-idle` after submitting their jobs. The dispatcher writes one JSON line for each start and end. The start marks reservation time immediately before launch. `status` preserves those timestamps with exit status, and `logs` prints combined stdout and stderr. Use instrumentation inside the benchmark for precise application timings.

Jobs acquire all their requested slots together. Submission order is preserved for overlapping pools. An older blocked multi-pool job can hold up later jobs that need any of its pools. Jobs requiring entirely independent pools can still start.

## Stop or recover jobs

`bun "$RESOURCE_QUEUE_CLI" cancel JOB_ID` cancels a queued job immediately or asks the dispatcher to terminate the job's process group. It sends SIGTERM, then SIGKILL if the group remains after two seconds. It holds the reservation until the group exits. A command that deliberately escapes its group requires separate management.

Ctrl+C or SIGTERM asks the dispatcher to drain its active jobs and stop taking new ones. Queued jobs remain available for its next run. To interrupt an active job while draining, use `cancel` in a second terminal.

If the dispatcher is killed, its OS lock is released. Jobs that it reserved keep their slots and may still be running. Run `bun "$RESOURCE_QUEUE_CLI" inspect` for a snapshot of the dispatcher lock, queued count, pool usage, and active jobs. Each active job shows its PID, process group state, and any pending cancellation. Use `status JOB_ID` for its full command and working directory.

With the dispatcher stopped, run `bun "$RESOURCE_QUEUE_CLI" recover --stopped`. It releases reservations whose recorded process groups are gone, marks those jobs interrupted, and reports the IDs it skipped. You can run it again after more groups exit. Queued jobs remain available for the next `run`.

- For a `live` group, inspect its members before stopping the old command. For example, `ps -eo pid,ppid,pgid,stat,args` shows process group IDs. A pending cancellation alone leaves a stranded job running while the dispatcher is down. Once the group exits, rerun `recover --stopped`.
- For an `unknown` group, the dispatcher may have stopped before saving the PID. Identify the old command using its arguments, working directory, timestamps, and log. Once you confirm the command and its children are gone, use `bun "$RESOURCE_QUEUE_CLI" recover JOB_ID --confirm-stopped`.

Start the dispatcher again once the reservations are cleared. Submit a new job to retry after accounting for any partial output from the interrupted attempt.

## Install the agent skill

Once Bun is installed and the CLI path is set, copy the `skills/resource-queue` folder into your agent's user-level skills directory. The skill uses the portable `SKILL.md` format. [Agent Skills specification](https://agentskills.io/specification)

| Agent | User-level skills directory |
| --- | --- |
| Codex | `~/.agents/skills/` ([Codex docs](https://learn.chatgpt.com/docs/build-skills#where-codex-loads-local-skills)) |
| Claude Code | `~/.claude/skills/` ([Claude Code docs](https://code.claude.com/docs/en/skills#where-skills-live)) |
| Cursor | `~/.cursor/skills/` or `~/.agents/skills/` ([Cursor docs](https://cursor.com/docs/skills#skill-directories)) |

For any agent that can read files and run shell commands, you can also tell it to read `skills/resource-queue/SKILL.md` directly. Provide the shared queue path and pool names when assigning work. [Skill source](skills/resource-queue/SKILL.md)

## Develop

```sh
bun run check
bun test
```

Licensed under the [GNU General Public License v3.0 only](LICENSE).
