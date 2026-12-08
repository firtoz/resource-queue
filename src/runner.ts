// SPDX-License-Identifier: GPL-3.0-only
import { spawn } from "node:child_process";
import { closeSync, openSync } from "node:fs";
import { setTimeout as delay } from "node:timers/promises";
import { acquireDispatcher, activeJobs, dispatcherLockHeld, finish, getJob, logPath, markRunning, queuedJobCount, reserveNext } from "./store.ts";
import type { Job, Store } from "./store.ts";

type ProcessResult = { exitCode: number | null; signal: string | null; error: string | null };
type Running = {
  id: number;
  pid?: number;
  result?: ProcessResult;
  stopSentAt?: number;
  killSent?: boolean;
  /** performance.now() at launch, for the job's own timeout. */
  launchedAt: number;
  timedOut?: boolean;
};

export const pollMs = 100;
const terminateGraceMs = 2_000;

export function ensureSupportedPlatform(): void {
  if (process.platform !== "linux" && process.platform !== "darwin") {
    throw new Error("The dispatcher supports Linux and macOS process groups.");
  }
}

function signalGroup(pid: number, signal: NodeJS.Signals | 0): boolean {
  try {
    process.kill(-pid, signal);
    return true;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ESRCH") return false;
    if (signal === 0 && (error as NodeJS.ErrnoException).code === "EPERM") return true;
    throw error;
  }
}

function processGroupState(pid: Job["pid"]): "unknown" | "live" | "gone" {
  if (pid === null || !Number.isSafeInteger(pid) || pid <= 1) return "unknown";
  return signalGroup(pid, 0) ? "live" : "gone";
}

export function inspect(directory: string, store: Store) {
  ensureSupportedPlatform();
  const lockHeld = dispatcherLockHeld(directory);
  const jobs = activeJobs(store);
  return {
    directory,
    dispatcherLockHeld: lockHeld,
    queued: queuedJobCount(store),
    pools: Object.fromEntries(Object.entries(store.pools).map(([name, capacity]) => {
      const reserved = jobs.reduce((total, job) => total + (Object.hasOwn(job.requires, name) ? job.requires[name] : 0), 0);
      return [name, { capacity, reserved, available: capacity - reserved }];
    })),
    active: jobs.map(({ id, label, state, pid, startedAt, cancelRequestedAt, requires }) => ({
      id, label, state, pid, startedAt, cancelRequestedAt, requires, processGroup: processGroupState(pid),
    })),
  };
}

function launch(directory: string, store: Store, job: Job): Running {
  const run: Running = { id: job.id, launchedAt: performance.now() };
  let log: number | undefined;
  try {
    log = openSync(logPath(directory, job.id), "a", 0o600);
    const child = spawn(job.argv[0], job.argv.slice(1), {
      cwd: job.cwd,
      detached: true,
      stdio: ["ignore", log, log],
    });
    run.pid = child.pid;
    let spawnError: string | null = null;
    child.on("error", (error) => { spawnError = error.message; });
    child.on("close", (exitCode, signal) => { run.result = { exitCode, signal, error: spawnError }; });
  } catch (error) {
    run.result = { exitCode: null, signal: null, error: (error as Error).message };
  } finally {
    if (log !== undefined) closeSync(log);
  }
  if (run.pid) markRunning(store, job.id, run.pid);
  return run;
}

function emitJobEvent(event: "start" | "end", job: Job): void {
  console.log(JSON.stringify({
    event,
    jobId: job.id,
    at: event === "start" ? job.startedAt : job.endedAt,
    state: job.state,
    requires: job.requires,
    label: job.label,
  }));
}

export async function runDispatcher(directory: string, store: Store, untilIdle: boolean): Promise<void> {
  ensureSupportedPlatform();
  const lock = acquireDispatcher(directory);
  const running = new Map<number, Running>();
  let draining = false;
  const stop = () => { draining = true; };
  process.on("SIGINT", stop);
  process.on("SIGTERM", stop);
  try {
    const stranded = activeJobs(store);
    if (stranded.length) {
      console.error(`Jobs ${stranded.map((job) => job.id).join(", ")} retain reservations from an earlier dispatcher. Run inspect for details and stop this dispatcher before recovery.`);
    }
    while (true) {
      for (const run of running.values()) {
        const job = getJob(store, run.id);
        const groupAlive = run.pid !== undefined && signalGroup(run.pid, 0);
        if (run.result && !groupAlive) {
          const result = run.timedOut
            ? { ...run.result, timedOut: true, error: `Stopped after its ${job.timeoutSeconds}-second timeout.` }
            : run.result;
          emitJobEvent("end", finish(store, run.id, result));
          running.delete(run.id);
          continue;
        }
        // A descendant that outlives the command still holds the group until the deadline.
        if (job.timeoutSeconds !== undefined && !run.timedOut && groupAlive
          && performance.now() - run.launchedAt >= job.timeoutSeconds * 1_000) {
          run.timedOut = true;
        }
        if ((job.cancelRequestedAt || run.timedOut) && run.pid !== undefined && groupAlive) {
          if (run.stopSentAt === undefined) {
            signalGroup(run.pid, "SIGTERM");
            run.stopSentAt = performance.now();
          } else if (!run.killSent && performance.now() - run.stopSentAt >= terminateGraceMs) {
            signalGroup(run.pid, "SIGKILL");
            run.killSent = true;
          }
        }
      }

      if (!draining) {
        const job = reserveNext(store);
        if (job) {
          emitJobEvent("start", job);
          running.set(job.id, launch(directory, store, job));
          // Let signals and child callbacks run even if many reservations are immediately eligible.
          await delay(0);
          continue;
        }
      }

      if (!running.size && (draining || untilIdle)) {
        if (!draining && activeJobs(store).length) {
          throw new Error("Some jobs retain reservations. Inspect them before recovering.");
        }
        return;
      }
      await delay(pollMs);
    }
  } finally {
    process.off("SIGINT", stop);
    process.off("SIGTERM", stop);
    lock.close();
  }
}

function interrupt(store: Store, id: number): Job {
  return finish(store, id, {
    exitCode: null,
    signal: null,
    error: "Reservation recovered after the dispatcher stopped.",
    interrupted: true,
  });
}

export function recover(directory: string, store: Store, id: number): Job {
  ensureSupportedPlatform();
  const lock = acquireDispatcher(directory);
  try {
    const job = getJob(store, id);
    if (job.state !== "starting" && job.state !== "running") throw new Error(`Job ${id} has no active reservation.`);
    if (processGroupState(job.pid) === "live") throw new Error(`Process group ${job.pid} still exists. Inspect it and stop the job before recovering.`);
    return interrupt(store, id);
  } finally {
    lock.close();
  }
}

export function recoverStopped(directory: string, store: Store) {
  ensureSupportedPlatform();
  const lock = acquireDispatcher(directory);
  try {
    const recovered: number[] = [];
    const skipped: { id: number; pid: number | null; processGroup: "unknown" | "live" }[] = [];
    for (const { id, pid } of activeJobs(store)) {
      const processGroup = processGroupState(pid);
      if (processGroup === "gone") {
        interrupt(store, id);
        recovered.push(id);
      } else {
        skipped.push({ id, pid, processGroup });
      }
    }
    return { recovered, skipped };
  } finally {
    lock.close();
  }
}
