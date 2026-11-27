// SPDX-License-Identifier: GPL-3.0-only
import { spawn } from "node:child_process";
import { closeSync, openSync } from "node:fs";
import { setTimeout as delay } from "node:timers/promises";
import { acquireDispatcher, activeJobs, finish, getJob, logPath, markRunning, reserveNext } from "./store.mjs";
import type { Job, Store } from "./store.mjs";

type ProcessResult = { exitCode: number | null; signal: string | null; error: string | null };
type Running = {
  id: number;
  pid?: number;
  result?: ProcessResult;
  stopSentAt?: number;
  killSent?: boolean;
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

function launch(directory: string, store: Store, job: Job): Running {
  const run: Running = { id: job.id };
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
      console.error(`Jobs ${stranded.map((job) => job.id).join(", ")} retain reservations from an earlier dispatcher. Inspect and recover them with the dispatcher stopped.`);
    }
    while (true) {
      for (const run of running.values()) {
        const job = getJob(store, run.id);
        const groupAlive = run.pid !== undefined && signalGroup(run.pid, 0);
        if (run.result && !groupAlive) {
          emitJobEvent("end", finish(store, run.id, run.result));
          running.delete(run.id);
          continue;
        }
        if (job.cancelRequestedAt && run.pid !== undefined && groupAlive) {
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

export function recover(directory: string, store: Store, id: number): Job {
  ensureSupportedPlatform();
  const lock = acquireDispatcher(directory);
  try {
    const job = getJob(store, id);
    if (job.state !== "starting" && job.state !== "running") throw new Error(`Job ${id} has no active reservation.`);
    if (job.pid !== null && signalGroup(job.pid, 0)) throw new Error(`Process group ${job.pid} still exists. Inspect it and stop the job before recovering.`);
    return finish(store, id, {
      exitCode: null,
      signal: null,
      error: "Reservation recovered after the dispatcher stopped.",
      interrupted: true,
    });
  } finally {
    lock.close();
  }
}
