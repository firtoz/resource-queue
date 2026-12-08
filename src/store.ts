// SPDX-License-Identifier: GPL-3.0-only
import { existsSync, mkdirSync } from "node:fs";
import { join } from "node:path";
import { Database } from "bun:sqlite";

export type Amounts = Record<string, number>;
export type State = "queued" | "starting" | "running" | "succeeded" | "failed" | "canceled" | "interrupted" | "timed-out";
/** `timeoutSeconds` is chosen by the submitter. Without it a job may run indefinitely. */
export type Spec = { argv: string[]; cwd: string; requires: Amounts; label?: string; timeoutSeconds?: number };
type JobRow = {
  id: number;
  spec: string;
  state: State;
  submittedAt: string;
  startedAt: string | null;
  endedAt: string | null;
  cancelRequestedAt: string | null;
  pid: number | null;
  exitCode: number | null;
  signal: string | null;
  error: string | null;
};
export type Job = Omit<JobRow, "spec"> & Spec;
export type Store = { db: Database; pools: Amounts };

const busyTimeoutMs = 5_000;

function decode(row: unknown): Job {
  const { spec, ...job } = row as JobRow;
  return { ...job, ...(JSON.parse(spec) as Spec) };
}

export function init(directory: string, pools: Amounts): void {
  mkdirSync(join(directory, "logs"), { recursive: true, mode: 0o700 });
  const db = new Database(join(directory, "queue.sqlite"), { strict: true });
  try {
    db.run(`PRAGMA busy_timeout = ${busyTimeoutMs}`);
    db.exec(`
      CREATE TABLE IF NOT EXISTS configuration (
        version INTEGER PRIMARY KEY CHECK (version = 1),
        pools TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS jobs (
        id INTEGER PRIMARY KEY,
        spec TEXT NOT NULL,
        state TEXT NOT NULL DEFAULT 'queued',
        submittedAt TEXT NOT NULL,
        startedAt TEXT,
        endedAt TEXT,
        cancelRequestedAt TEXT,
        pid INTEGER,
        exitCode INTEGER,
        signal TEXT,
        error TEXT
      );
    `);
    const inserted = db.query("INSERT OR IGNORE INTO configuration VALUES (1, ?)").run(JSON.stringify(pools));
    if (!inserted.changes) throw new Error("The queue is already initialized. Use a new directory for different capacities.");
  } finally {
    db.close();
  }
}

export function openStore(directory: string): Store {
  const path = join(directory, "queue.sqlite");
  let db: Database;
  try {
    db = new Database(path, { create: false, strict: true });
  } catch (error) {
    if (error instanceof Error && "code" in error && error.code === "SQLITE_CANTOPEN") {
      throw new Error("Could not open the queue database. Check the queue path and initialize it if needed.");
    }
    throw error;
  }
  try {
    db.run(`PRAGMA busy_timeout = ${busyTimeoutMs}`);
    const row = db.query<{ pools: string }, []>("SELECT pools FROM configuration WHERE version = 1").get();
    if (!row) throw new Error("Queue configuration is missing.");
    return { db, pools: JSON.parse(String(row.pools)) as Amounts };
  } catch (error) {
    db.close();
    throw error;
  }
}

export function now(): string {
  return new Date().toISOString();
}

export function submit(store: Store, spec: Spec): Job {
  for (const [name, units] of Object.entries(spec.requires)) {
    const capacity = Object.hasOwn(store.pools, name) ? store.pools[name] : 0;
    if (units > capacity) {
      throw new Error(capacity ? `${name} has capacity ${capacity}. Requested ${units}.` : `Unknown pool: ${name}.`);
    }
  }
  const row = store.db.query("INSERT INTO jobs (spec, submittedAt) VALUES (?, ?) RETURNING *").get(JSON.stringify(spec), now());
  return decode(row);
}

export function getJob(store: Store, id: number): Job {
  const row = store.db.query("SELECT * FROM jobs WHERE id = ?").get(id);
  if (!row) throw new Error(`Unknown job ${id}.`);
  return decode(row);
}

export function listJobs(store: Store): Job[] {
  return store.db.query("SELECT * FROM jobs ORDER BY id").all().map(decode);
}

export function queuedJobCount(store: Store): number {
  const row = store.db.query<{ count: number }, []>("SELECT COUNT(*) AS count FROM jobs WHERE state = 'queued'").get();
  return row?.count ?? 0;
}

export function activeJobs(store: Store): Job[] {
  return store.db.query("SELECT * FROM jobs WHERE state IN ('starting', 'running') ORDER BY id").all().map(decode);
}

export function reserveNext(store: Store): Job | undefined {
  // The dispatcher alone can reserve jobs. Each write still checks for a raced queued cancellation.
  const used = new Map<string, number>();
  for (const job of activeJobs(store)) {
    for (const [name, units] of Object.entries(job.requires)) {
      used.set(name, (used.get(name) ?? 0) + units);
    }
  }
  const reservedForOlderJobs = new Set<string>();
  const queued = store.db.query("SELECT * FROM jobs WHERE state = 'queued' ORDER BY id").all().map(decode);
  for (const job of queued) {
    const demands = Object.entries(job.requires);
    if (demands.some(([name, units]) => reservedForOlderJobs.has(name) || (used.get(name) ?? 0) + units > store.pools[name])) {
      for (const [name] of demands) reservedForOlderJobs.add(name);
      continue;
    }
    const row = store.db.query("UPDATE jobs SET state = 'starting', startedAt = ? WHERE id = ? AND state = 'queued' RETURNING *")
      .get(now(), job.id);
    if (row) return decode(row);
  }
  return undefined;
}

export function markRunning(store: Store, id: number, pid: number): void {
  store.db.query("UPDATE jobs SET state = 'running', pid = ? WHERE id = ? AND state = 'starting'").run(pid, id);
}

export function cancel(store: Store, id: number): Job {
  const stamp = now();
  store.db.query(`
    UPDATE jobs SET
      state = CASE WHEN state = 'queued' THEN 'canceled' ELSE state END,
      endedAt = CASE WHEN state = 'queued' THEN ? ELSE endedAt END,
      cancelRequestedAt = ?
    WHERE id = ? AND state IN ('queued', 'starting', 'running') AND cancelRequestedAt IS NULL
  `).run(stamp, stamp, id);
  return getJob(store, id);
}

export function finish(store: Store, id: number, result: {
  exitCode: number | null;
  signal: string | null;
  error: string | null;
  interrupted?: boolean;
  timedOut?: boolean;
}): Job {
  store.db.query(`
    UPDATE jobs SET state = CASE
      WHEN ? THEN 'interrupted'
      WHEN ? THEN 'timed-out'
      WHEN cancelRequestedAt IS NOT NULL THEN 'canceled'
      WHEN ? = 0 AND ? IS NULL THEN 'succeeded'
      ELSE 'failed' END,
      endedAt = ?, exitCode = ?, signal = ?, error = ?
    WHERE id = ? AND state IN ('starting', 'running')
  `).run(Number(Boolean(result.interrupted)), Number(Boolean(result.timedOut)), result.exitCode, result.error, now(),
    result.exitCode, result.signal, result.error, id);
  return getJob(store, id);
}

export function logPath(directory: string, id: number): string {
  return join(directory, "logs", `${id}.log`);
}

function databaseBusy(error: unknown): boolean {
  return error instanceof Error && "code" in error && error.code === "SQLITE_BUSY";
}

export function dispatcherLockHeld(directory: string): boolean {
  let db: Database | undefined;
  try {
    db = new Database(join(directory, "dispatcher.sqlite"), { readonly: true });
    // Read an actual database page so an exclusive SQLite lock blocks the probe.
    db.query("SELECT name FROM sqlite_schema LIMIT 1").get();
    return false;
  } catch (error) {
    if (databaseBusy(error)) return true;
    if (!db && !existsSync(join(directory, "dispatcher.sqlite"))) return false;
    throw error;
  } finally {
    db?.close();
  }
}

export function acquireDispatcher(directory: string): Database {
  // SQLite owns the OS lock and releases it if the dispatcher exits or is killed.
  // This file is separate from queue.sqlite so submitters and readers can continue.
  const lock = new Database(join(directory, "dispatcher.sqlite"));
  try {
    lock.exec("BEGIN EXCLUSIVE");
    return lock;
  } catch (error) {
    lock.close();
    if (databaseBusy(error)) {
      throw new Error("A dispatcher or recovery command already holds this queue.");
    }
    throw error;
  }
}
