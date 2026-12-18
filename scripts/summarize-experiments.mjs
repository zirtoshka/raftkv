#!/usr/bin/env node
import { readdir, readFile, writeFile } from "node:fs/promises";
import { basename, join } from "node:path";
import { gunzipSync } from "node:zlib";

const dirs = process.argv.slice(2);
if (!dirs.length) throw new Error("Usage: node scripts/summarize-experiments.mjs experiments/raw/<campaign> [...]");

const runs = [];
for (const dir of dirs) {
  for (const file of await readdir(dir)) {
    if ((!file.endsWith(".json") && !file.endsWith(".json.gz")) || file === "campaign.json") continue;
    const raw = await readFile(join(dir, file));
    const compressed = file.endsWith(".gz");
    const data = JSON.parse(compressed ? gunzipSync(raw) : raw);
    if (!data.plan || data.runId !== basename(compressed ? file.slice(0, -3) : file, ".json")) throw new Error("Invalid trial: " + file);
    runs.push(data);
  }
}
if (!runs.length) throw new Error("No measured trials found");
if (new Set(runs.map((r) => r.runId)).size !== runs.length) throw new Error("Duplicate trial IDs");

function percentile(values, p) {
  if (!values.length) return "";
  const sorted = [...values].sort((a, b) => a - b);
  return Math.round(sorted[Math.ceil(sorted.length * p) - 1] * 100) / 100;
}

function logDifference(run) {
  let max = 0;
  for (const checkpoint of run.checkpoints ?? []) {
    const nodes = checkpoint.nodes.filter((node) => !node.error);
    for (let i = 0; i < nodes.length; i++) {
      for (let j = 0; j < i; j++) {
        const a = nodes[i].log ?? [], b = nodes[j].log ?? [];
        let diff = Math.abs(a.length - b.length);
        for (let k = 0; k < Math.min(a.length, b.length); k++) {
          if (JSON.stringify(a[k]) !== JSON.stringify(b[k])) diff++;
        }
        max = Math.max(max, diff);
      }
    }
  }
  return max;
}

function metrics(run, primary) {
  const phases = run.phases ?? [];
  const scope = ["E07", "E13"].includes(run.plan.scenario) ? phases[0] : primary;
  if (!scope || !primary || primary.windowEndMs - primary.actionEndMs < 500) {
    return { ops: [], difference: logDifference(run) };
  }
  const ops = (run.operations ?? []).filter((op) =>
    op.target === "gateway" && op.phase !== "setup" && op.startMs >= scope.actionStartMs && op.startMs <= primary.windowEndMs);
  const samples = (run.samples ?? []).filter((sample) =>
    sample.ms >= scope.actionStartMs && sample.ms <= primary.windowEndMs);
  const maximumTerm = (s) => Math.max(s?.leaderTerm ?? 0, ...(s?.nodes ?? []).map((node) => node.status?.currentTerm ?? 0));
  const firstLeader = samples.find((sample) => sample.ms >= primary.actionStartMs &&
    sample.leaderId && sample.leaderTerm > scope.before.leaderTerm);
  const after = ops.filter((op) => op.outcome === "ok" && op.startMs >= primary.actionEndMs && op.endMs <= primary.windowEndMs)
    .sort((a, b) => a.endMs - b.endMs)[0];
  const firstFailure = ops.find((op) => op.outcome !== "ok");
  const afterFailure = firstFailure && ops.filter((op) =>
    op.outcome === "ok" && op.startMs > firstFailure.startMs &&
    op.startMs >= primary.actionEndMs && op.endMs <= primary.windowEndMs)
    .sort((a, b) => a.endMs - b.endMs)[0];
  let lastLeader = scope.before.leaderId;
  let changes = 0;
  for (const sample of samples) {
    if (sample.leaderId && sample.leaderId !== lastLeader) {
      if (lastLeader) changes++;
      lastLeader = sample.leaderId;
    }
  }
  const heal = phases.find((p) => p.name === "heal");
  const convergence = run.audit?.convergedMs;
  return {
    ops, steady: ops.filter((op) => op.startMs >= primary.actionEndMs), changes, difference: logDifference(run),
    termDelta: Math.max(maximumTerm(scope.before), ...samples.map(maximumTerm)) - maximumTerm(scope.before),
    election: firstLeader ? firstLeader.ms - primary.actionStartMs : undefined,
    firstSuccess: after ? after.endMs - primary.actionStartMs : undefined,
    elapsed: primary.windowEndMs - primary.actionEndMs,
    downtime: firstFailure ? afterFailure ? afterFailure.endMs - firstFailure.startMs : undefined : 0,
    censoredDowntime: firstFailure && !afterFailure ? Math.max(0, primary.windowEndMs - firstFailure.startMs) : undefined,
    catchup: primary.catchUpObservedMs === undefined ? undefined : primary.catchUpObservedMs - primary.actionStartMs,
    convergence: convergence === undefined ? undefined : convergence - (heal ?? primary).actionStartMs,
  };
}

const groups = new Map();
const phaseNames = {
  E01: "healthy", E02: "follower-stop", E03: "leader-stop", E04: "leader-kill",
  E05: "two-down", E06: "three-down", E07: "quorum-return", E08: "paused", E09: "unpause",
  E10: "partition", E11: "partition", E12: "partition", E13: "restart",
  E14: "network", E15: "network", E16: "network",
};
for (const run of runs) {
  const { scenario, size, variant, delayMs, lossProbability, electionMinMs, electionMaxMs } = run.plan;
  const phases = (run.phases ?? []).filter((p) => p.name !== "heal");
  const primary = phases.find((p) => p.name === phaseNames[scenario]);
  const observations = scenario === "E17" ?
    [["healthy", phases.find((p) => p.name === "healthy")], ["leader-stop", phases.find((p) => p.name === "leader-stop")]] :
    [[variant, primary]];
  for (const [label, phase] of observations) {
    const key = [scenario, size, label].join("/");
    if (!groups.has(key)) groups.set(key, { scenario, size, variant: label, delayMs, lossProbability, electionMinMs, electionMaxMs, items: [] });
    groups.get(key).items.push({ run, m: metrics(run, phase) });
  }
}

const rows = [];
for (const group of [...groups.values()].sort((a, b) =>
  a.scenario.localeCompare(b.scenario) || a.size - b.size ||
  a.variant.localeCompare(b.variant, "en", { numeric: true }))) {
  const { items, ...row } = group;
  const values = (key) => items.map(({ m }) => m[key]).filter(Number.isFinite);
  const sum = (ns) => ns.reduce((a, b) => a + b, 0);
  const addStats = (key, ns) => {
    row[key + "_n"] = ns.length;
    row[key + "_p50_ms"] = percentile(ns, .5);
    row[key + "_p95_ms"] = percentile(ns, .95);
    row[key + "_max_ms"] = percentile(ns, 1);
  };
  const ops = items.flatMap(({ m }) => m.ops);
  const steady = items.flatMap(({ m }) => m.steady ?? []);
  const isolated = items.flatMap(({ run }) => (run.operations ?? []).filter((op) => op.phase === "isolated-node"));
  const outcome = (name) => ops.filter((op) => op.outcome === name).length;
  const ok = ops.filter((op) => op.outcome === "ok");
  const audits = items.filter(({ run }) => Number.isInteger(run.audit?.lostAcknowledgedPuts));
  Object.assign(row, {
    runs: items.length,
    run_errors: items.filter(({ run }) => run.error).length,
    measured_windows: values("elapsed").length,
    duration_p50_ms: percentile(values("elapsed"), .5),
    duration_max_ms: percentile(values("elapsed"), 1),
    successful_ops: ok.length,
    client_errors: outcome("error") + outcome("invalid_success"),
    timeout_unknown: outcome("timeout_unknown"),
    transport_unknown: outcome("transport_unknown"),
    post_action_successful_ops: steady.filter((op) => op.outcome === "ok").length,
    post_action_attempts: steady.length,
    isolated_attempts: isolated.length,
    isolated_successes: isolated.filter((op) => op.outcome === "ok").length,
    isolated_timeouts: isolated.filter((op) => op.outcome === "timeout_unknown").length,
    observed_leader_changes: sum(values("changes")),
    term_delta_p50: percentile(values("termDelta"), .5),
    term_delta_max: percentile(values("termDelta"), 1),
    acknowledged_puts: sum(items.map(({ run }) => run.audit?.acknowledgedPuts ?? 0)),
    audited_puts: sum(audits.map(({ run }) => run.audit.acknowledgedPuts)),
    lost_acknowledged: audits.length ? sum(audits.map(({ run }) => run.audit.lostAcknowledgedPuts)) : "",
    sampled_safety_violations: sum(items.map(({ run }) => run.audit?.sampledSafetyViolations?.length ?? 0)),
    divergent_entries_max: Math.max(...values("difference"), 0),
    conflict_runs: items.filter(({ run }) => run.observedConflictingSuffix).length,
    losing_write_found_in_final_state: items.filter(({ run }) => run.checkpoints?.find((p) => p.name === "final")?.nodes
      .some((node) => Object.hasOwn(node.kv ?? {}, "isolated-write"))).length,
  });
  addStats("election", values("election"));
  addStats("first_success", values("firstSuccess"));
  addStats("downtime", values("downtime"));
  row.downtime_censored = values("censoredDowntime").length;
  row.downtime_censored_lower_p50_ms = percentile(values("censoredDowntime"), .5);
  addStats("catchup", values("catchup"));
  addStats("convergence", values("convergence"));
  addStats("latency", ok.map((op) => op.endMs - op.startMs));
  rows.push(row);
}

const fields = Object.keys(rows[0]);
const csv = [fields.join(","), ...rows.map((row) => fields.map((field) => row[field]).join(","))].join("\n") + "\n";
await writeFile("experiments/summary.csv", csv);
console.log("Read " + runs.length + " real trials and wrote " + rows.length + " summary rows.");
