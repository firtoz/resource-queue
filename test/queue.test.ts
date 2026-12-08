// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Database } from "bun:sqlite";
import { onTestFinished, test } from "bun:test";
import type { ChildProcess } from "node:child_process";
import type { Job } from "../src/store.ts";
import type { inspect } from "../src/runner.ts";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";

const exec = promisify(execFile);
const entry = fileURLToPath(new URL("../src/cli.ts", import.meta.url));
const bun = process.execPath;
const worker = fileURLToPath(new URL("./fixture-worker.ts", import.meta.url));

type Dispatcher = { child: ChildProcess; closed: Promise<{
  code: number | null;
  signal: NodeJS.Signals | null;
  stdout: string;
  stderr: string;
}> };
type FixtureJob = Job & { start: string; end: string };

async function fixture() {
  const directory = mkdtempSync(join(tmpdir(), "resource-queue-test-"));
  const releases: string[] = [];
  const dispatchers: Dispatcher[] = [];
  const args = (...rest: string[]) => [entry, "--queue", directory, ...rest];
  const cli = (...rest: string[]) => exec(bun, args(...rest), { timeout: 10_000 });
  const json = async (...rest: string[]) => JSON.parse((await cli(...rest)).stdout);

  const dispatcher = (...flags: string[]) => {
    const child = spawn(bun, args("run", ...flags), { stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8").on("data", (chunk) => { stdout += chunk; });
    child.stderr.setEncoding("utf8").on("data", (chunk) => { stderr += chunk; });
    const closed = once(child, "close").then(([code, signal]) => ({ code, signal, stdout, stderr }));
    const handle = { child, closed };
    dispatchers.push(handle);
    return handle;
  };

  onTestFinished(async () => {
    for (const path of releases) writeFileSync(path, "");
    for (const { child, closed } of dispatchers) {
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGTERM");
      await closed;
    }
    rmSync(directory, { recursive: true, force: true });
  });

  await json("init", "--pool", "gpu=1", "--pool", "sim=2", "--pool", "printer=1");
  return {
    directory, cli, json, dispatcher,
    submit: async (name: string, ...requirements: string[]): Promise<FixtureJob> => {
      const start = join(directory, `${name}-started`);
      const end = join(directory, `${name}-release`);
      releases.push(end);
      const record = await json("submit", ...requirements.flatMap((resource) => ["--require", resource]),
        "--label", name, "--", bun, worker, start, end, "$(echo literal); *");
      return { ...record, start, end };
    },
  };
}

async function started(...jobs: FixtureJob[]) {
  const deadline = performance.now() + 5_000;
  while (!jobs.every((job) => existsSync(job.start))) {
    if (performance.now() > deadline) throw new Error(`Timed out waiting for ${jobs.map((job) => job.label)}.`);
    await delay(20);
  }
}

test("capacity, FIFO across overlapping pools, independent work, and durable markers", async () => {
  const queue = await fixture();
  const first = await queue.submit("first", "gpu=1");
  const simulations = await Promise.all([queue.submit("sim-a", "sim=1"), queue.submit("sim-b", "sim=1")]);
  const older = await queue.submit("both", "gpu=1", "sim=2");
  const later = await queue.submit("later-sim", "sim=1");
  const independent = await queue.submit("independent", "printer=1");
  const { closed } = queue.dispatcher("--until-idle");

  await started(first, ...simulations, independent);
  const live = await queue.json("inspect") as ReturnType<typeof inspect>;
  assert.equal(live.dispatcherLockHeld, true);
  assert.equal(live.queued, 2);
  assert.deepEqual(live.pools.gpu, { capacity: 1, reserved: 1, available: 0 });
  assert.equal(live.active.find((job) => job.id === first.id)?.processGroup, "live");
  await assert.rejects(queue.cli("recover", "--stopped"), { stderr: /already holds/ });
  assert.equal((await queue.json("status", String(older.id))).state, "queued");
  const duplicate = await queue.dispatcher("--until-idle").closed;
  assert.equal(duplicate.code, 1);
  assert.match(duplicate.stderr, /already holds/);

  for (const job of simulations) writeFileSync(job.end, "");
  await Promise.all(simulations.map((job) => queue.json("wait", String(job.id))));
  assert.equal((await queue.json("status", String(later.id))).state, "queued");
  assert.equal(existsSync(older.start), false);
  writeFileSync(first.end, "");
  await started(older);
  assert.equal(existsSync(later.start), false);
  writeFileSync(older.end, "");
  await started(later);
  writeFileSync(later.end, "");
  writeFileSync(independent.end, "");

  const result = await closed;
  assert.equal(result.code, 0, result.stderr);
  const markers = result.stdout.trim().split("\n").map((line) => JSON.parse(line));
  assert.equal(markers.length, 12);
  for (const job of [first, ...simulations, older, later, independent]) {
    const value = await queue.json("wait", String(job.id));
    assert.equal(value.state, "succeeded");
    assert.deepEqual(markers.filter((event) => event.jobId === job.id).map((event) => [event.event, event.at]), [
      ["start", value.startedAt], ["end", value.endedAt],
    ]);
    assert.equal((await queue.cli("logs", String(job.id))).stdout, "$(echo literal); *\n");
  }
});

test("invalid requests, wait timeout, cancellation, and spawn failure", async () => {
  const queue = await fixture();
  await assert.rejects(queue.cli("submit", "--require", "sim=3", "--", bun), { stderr: /capacity 2/ });
  await assert.rejects(queue.cli("submit", "--require", "typo=1", "--", bun), { stderr: /Unknown pool/ });
  const queued = await queue.submit("queued", "gpu=1");
  await assert.rejects(queue.cli("wait", String(queued.id), "--timeout", "1"), { code: 124, stdout: /"state":"queued"/ });
  assert.equal((await queue.json("cancel", String(queued.id))).state, "canceled");

  const active = await queue.submit("active", "gpu=1");
  const next = await queue.submit("next", "gpu=1");
  const failure = await queue.json("submit", "--require", "gpu=1", "--", join(queue.directory, "missing"));
  const { closed } = queue.dispatcher("--until-idle");
  await started(active);
  assert.equal((await queue.json("cancel", String(active.id))).state, "running");
  await started(next);
  await assert.rejects(queue.cli("wait", String(active.id)), { code: 1, stdout: /"state":"canceled"/ });
  assert.equal(existsSync(queued.start), false);
  writeFileSync(next.end, "");
  const result = await closed;
  assert.equal(result.code, 0, result.stderr);
  await assert.rejects(queue.cli("wait", String(failure.id)), { code: 1, stdout: /ENOENT/ });
});

test("stranded reservations require acknowledgment and a stopped process group", async () => {
  const queue = await fixture();
  const empty = await queue.json("inspect") as ReturnType<typeof inspect>;
  assert.equal(empty.dispatcherLockHeld, false);
  assert.equal(empty.queued, 0);
  assert.equal(existsSync(join(queue.directory, "dispatcher.sqlite")), false);
  const unknown = await queue.submit("unknown", "gpu=1");
  const known = await queue.submit("known", "sim=1");
  const child = spawn(bun, [worker], { detached: true, stdio: "ignore" });
  const pid = child.pid;
  assert.ok(pid);
  const stopped = once(child, "close");
  onTestFinished(async () => { child.kill(); await stopped; });

  const db = new Database(join(queue.directory, "queue.sqlite"));
  db.query("UPDATE jobs SET state = 'starting', startedAt = ? WHERE id = ?").run(new Date().toISOString(), unknown.id);
  db.query("UPDATE jobs SET state = 'running', startedAt = ?, pid = ? WHERE id = ?").run(new Date().toISOString(), pid, known.id);
  db.close();

  const waiting = await queue.submit("waiting", "gpu=1");
  const attempt = await queue.dispatcher("--until-idle").closed;
  assert.equal(attempt.code, 1);
  assert.match(attempt.stderr, /retain reservations/);
  assert.equal(existsSync(waiting.start), false);
  await queue.json("cancel", String(known.id));
  const stranded = await queue.json("inspect") as ReturnType<typeof inspect>;
  assert.equal(stranded.dispatcherLockHeld, false);
  assert.equal(stranded.queued, 1);
  assert.deepEqual(stranded.active.map(({ id, processGroup }) => [id, processGroup]), [
    [unknown.id, "unknown"], [known.id, "live"],
  ]);
  assert.ok(stranded.active.find((job) => job.id === known.id)?.cancelRequestedAt);
  assert.deepEqual(await queue.json("recover", "--stopped"), {
    recovered: [],
    skipped: [{ id: unknown.id, pid: null, processGroup: "unknown" }, { id: known.id, pid, processGroup: "live" }],
  });
  assert.doesNotThrow(() => process.kill(pid, 0));
  await assert.rejects(queue.cli("recover", String(unknown.id)), { stderr: /confirm-stopped/ });
  await assert.rejects(queue.cli("recover", String(known.id), "--confirm-stopped"), { stderr: /still exists/ });
  await assert.rejects(queue.cli("recover", String(known.id), "--stopped"), { stderr: /without a job ID/ });
  child.kill();
  await stopped;

  assert.deepEqual(await queue.json("recover", "--stopped"), {
    recovered: [known.id],
    skipped: [{ id: unknown.id, pid: null, processGroup: "unknown" }],
  });
  assert.equal((await queue.json("status", String(known.id))).state, "interrupted");
  assert.equal((await queue.json("status", String(waiting.id))).state, "queued");
  assert.equal((await queue.json("recover", String(unknown.id), "--confirm-stopped")).state, "interrupted");
  writeFileSync(waiting.end, "");
  const resumed = await queue.dispatcher("--until-idle").closed;
  assert.equal(resumed.code, 0, resumed.stderr);
  assert.equal((await queue.json("status", String(waiting.id))).state, "succeeded");
});

test("a graceful shutdown drains active jobs and preserves the queue", async () => {
  const queue = await fixture();
  const active = await queue.submit("active", "gpu=1");
  const waiting = await queue.submit("waiting", "gpu=1");
  const { child, closed } = queue.dispatcher();
  await started(active);

  child.kill("SIGTERM");
  writeFileSync(active.end, "");
  const drained = await closed;
  assert.equal(drained.code, 0, drained.stderr);
  assert.equal((await queue.json("status", String(active.id))).state, "succeeded");
  assert.equal((await queue.json("status", String(waiting.id))).state, "queued");

  writeFileSync(waiting.end, "");
  const resumed = await queue.dispatcher("--until-idle").closed;
  assert.equal(resumed.code, 0, resumed.stderr);
  assert.equal((await queue.json("status", String(waiting.id))).state, "succeeded");
});

test("a job's own timeout stops its whole process group and frees the reservation", async () => {
  const queue = await fixture();
  await assert.rejects(queue.cli("submit", "--require", "gpu=1", "--timeout", "0", "--", bun), { stderr: /positive duration/ });
  // The command exits at once, leaving a descendant that keeps the group alive.
  const stuck = await queue.json("submit", "--require", "gpu=1", "--label", "stuck", "--timeout", "1s",
    "--", "sh", "-c", "sleep 30 & echo started");
  assert.equal(stuck.timeoutSeconds, 1);
  const next = await queue.submit("after-timeout", "gpu=1");
  const { closed } = queue.dispatcher("--until-idle");
  await assert.rejects(queue.cli("wait", String(stuck.id)), { code: 1, stdout: /"state":"timed-out".*1-second timeout/ });
  await started(next);
  writeFileSync(next.end, "");
  const result = await closed;
  assert.equal(result.code, 0, result.stderr);
  assert.equal((await queue.json("status", String(next.id))).state, "succeeded");
});
