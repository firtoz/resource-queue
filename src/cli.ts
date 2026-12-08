#!/usr/bin/env bun
// SPDX-License-Identifier: GPL-3.0-only
import { createReadStream, realpathSync, statSync } from "node:fs";
import { resolve } from "node:path";
import { pipeline } from "node:stream/promises";
import { setTimeout as delay } from "node:timers/promises";
import { parseArgs } from "node:util";
import { cancel, getJob, init, listJobs, logPath, openStore, submit } from "./store.ts";
import type { Amounts, Store } from "./store.ts";
import { inspect, pollMs, recover, recoverStopped, runDispatcher } from "./runner.ts";

const help = `Usage: bun src/cli.ts [--queue DIRECTORY] COMMAND

Use --queue or RESOURCE_QUEUE_DIR to identify the shared local queue.

  init --pool NAME=CAPACITY [--pool NAME=CAPACITY ...]
  run [--until-idle]
  submit --require NAME=UNITS [--require NAME=UNITS ...] [--cwd PATH] [--label LABEL] [--timeout DURATION] -- PROGRAM [ARG ...]
  status [JOB_ID]
  inspect
  wait JOB_ID [--timeout SECONDS]
  logs JOB_ID
  cancel JOB_ID
  recover JOB_ID --confirm-stopped
  recover --stopped

Actions emit JSON, and logs prints the combined stdout and stderr of the job.
`;

/** Seconds from `90`, `90s`, `30m` or `2h`. */
function duration(value: string): number {
  const match = /^(\d+)([smh]?)$/.exec(value);
  const seconds = match ? Number(match[1]) * { "": 1, s: 1, m: 60, h: 3_600 }[match[2] as "" | "s" | "m" | "h"] : 0;
  if (!Number.isSafeInteger(seconds) || seconds < 1) throw new Error("--timeout takes a positive duration such as 90, 90s, 30m or 2h.");
  return seconds;
}

function positiveInteger(raw: string, description: string): number {
  const value = Number(raw);
  if (!/^[1-9]\d*$/.test(raw) || !Number.isSafeInteger(value)) {
    throw new Error(`${description} must be a positive safe integer.`);
  }
  return value;
}

function amounts(specs: string[], description: string): Amounts {
  if (!specs.length) throw new Error(`Specify at least one ${description}.`);
  const values = new Map<string, number>();
  for (const spec of specs) {
    const match = /^([a-z][a-z0-9-]*)=(.+)$/.exec(spec);
    if (!match) throw new Error(`Expected NAME=UNITS for ${description}, got ${spec}.`);
    const [, name, size] = match;
    if (values.has(name)) throw new Error(`Duplicate pool ${name}.`);
    values.set(name, positiveInteger(size, `Units for ${name}`));
  }
  return Object.fromEntries(values);
}

function requireJobId(positionals: string[]): number {
  if (positionals.length !== 1) throw new Error("Specify one job ID.");
  return positiveInteger(positionals[0], "Job ID");
}

function print(data: unknown): void {
  console.log(JSON.stringify(data));
}

async function waitForJob(store: Store, id: number, timeout?: string): Promise<void> {
  const deadline = timeout === undefined ? Infinity : performance.now() + 1000 * positiveInteger(timeout, "Timeout");
  for (;;) {
    const job = getJob(store, id);
    if (job.endedAt) {
      print(job);
      process.exitCode = job.state === "succeeded" ? 0 : 1;
      return;
    }
    const remaining = deadline - performance.now();
    if (remaining <= 0) {
      print(job);
      process.exitCode = 124;
      return;
    }
    await delay(Math.min(pollMs, remaining));
  }
}

async function main(argv: string[]): Promise<void> {
  let queue = process.env.RESOURCE_QUEUE_DIR;
  if (argv[0] === "--queue") {
    if (!argv[1] || argv[1].startsWith("--")) throw new Error("Specify a queue directory.");
    queue = argv[1];
    argv = argv.slice(2);
  }
  const [command, ...args] = argv;
  if (!command || command === "--help" || command === "help") {
    process.stdout.write(help);
    return;
  }
  if (!queue) throw new Error("Set RESOURCE_QUEUE_DIR or pass --queue DIRECTORY.");
  const directory = resolve(queue);

  if (command === "init") {
    const { values } = parseArgs({ args, options: { pool: { type: "string", multiple: true } } });
    const pools = amounts(values.pool ?? [], "--pool");
    init(directory, pools);
    print({ directory, pools });
    return;
  }

  const store = openStore(directory);
  try {
    switch (command) {
      case "run": {
        const { values } = parseArgs({ args, options: { "until-idle": { type: "boolean" } } });
        await runDispatcher(directory, store, Boolean(values["until-idle"]));
        break;
      }
      case "submit": {
        const separator = args.indexOf("--");
        if (separator === -1 || !args[separator + 1]) throw new Error("Supply a command after --.");
        const { values } = parseArgs({
          args: args.slice(0, separator),
          options: {
            require: { type: "string", multiple: true },
            cwd: { type: "string" },
            label: { type: "string" },
            timeout: { type: "string" },
          },
        });
        const cwd = realpathSync(values.cwd ?? process.cwd());
        if (!statSync(cwd).isDirectory()) throw new Error("Job working directory must be a directory.");
        print(submit(store, {
          argv: args.slice(separator + 1),
          cwd,
          requires: amounts(values.require ?? [], "--require"),
          label: values.label,
          ...(values.timeout === undefined ? {} : { timeoutSeconds: duration(values.timeout) }),
        }));
        break;
      }
      case "status": {
        if (!args.length) {
          print({ directory, pools: store.pools, jobs: listJobs(store) });
        } else {
          print(getJob(store, requireJobId(args)));
        }
        break;
      }
      case "inspect": {
        parseArgs({ args });
        print(inspect(directory, store));
        break;
      }
      case "wait": {
        const { values, positionals } = parseArgs({
          args,
          allowPositionals: true,
          options: { timeout: { type: "string" } },
        });
        await waitForJob(store, requireJobId(positionals), values.timeout);
        break;
      }
      case "logs": {
        const id = requireJobId(args);
        getJob(store, id);
        try {
          await pipeline(createReadStream(logPath(directory, id)), process.stdout);
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code === "ENOENT") throw new Error(`Job ${id} has no log yet.`);
          throw error;
        }
        break;
      }
      case "cancel":
        print(cancel(store, requireJobId(args)));
        break;
      case "recover": {
        const { values, positionals } = parseArgs({
          args,
          allowPositionals: true,
          options: { "confirm-stopped": { type: "boolean" }, stopped: { type: "boolean" } },
        });
        if (values.stopped) {
          if (positionals.length || values["confirm-stopped"]) {
            throw new Error("Use recover --stopped without a job ID or --confirm-stopped.");
          }
          print(recoverStopped(directory, store));
          break;
        }
        const id = requireJobId(positionals);
        if (!values["confirm-stopped"]) throw new Error("Verify the old process is gone before passing --confirm-stopped.");
        print(recover(directory, store, id));
        break;
      }
      default:
        throw new Error(`Unknown command ${command}. Try bun src/cli.ts --help.`);
    }
  } finally {
    store.db.close();
  }
}

main(process.argv.slice(2)).catch((error) => {
  console.error(`resource-queue: ${error.message}`);
  process.exitCode = 1;
});
