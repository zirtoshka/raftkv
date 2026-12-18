#!/usr/bin/env node
import { execFileSync } from "node:child_process";
import { mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

const lines = (await readFile("experiments/summary.csv", "utf8")).trimEnd().split("\n");
const columns = lines.shift().split(",");
const rows = lines.map((line) => Object.fromEntries(line.split(",").map((value, i) => [columns[i], value])));
const tmp = await mkdtemp(join(tmpdir(), "raftkv-plots-"));
await mkdir("experiments/plots", { recursive: true });

const heading = [
  'set terminal svg size 1120,480 dynamic font "Arial,13"',
  'set datafile separator comma',
  'set datafile missing "NaN"',
  'set encoding utf8',
  'set border lc rgb "#5b697b"',
  'set grid ytics lc rgb "#dce4ef"',
  'set style fill solid 0.85 noborder',
  'set key opaque',
].join("\n");
const colors = { blue: "#326bcf", teal: "#178570", orange: "#c7612d" };
const q = (path) => JSON.stringify(path);
const valid = (value) => value === "" || value == null ? "NaN" : value;

async function data(name, values) {
  const file = join(tmp, name + ".csv");
  await writeFile(file, values.map((line) => line.map(valid).join(",")).join("\n") + "\n");
  return q(file);
}
function plot(name, commands) {
  execFileSync("gnuplot", { input: heading + "\nset output " + q("experiments/plots/" + name + ".svg") +
    "\n" + commands.join("\n") + "\n", stdio: ["pipe", "inherit", "inherit"] });
}
function confirmed(row) {
  const total = Number(row.successful_ops) + Number(row.client_errors) + Number(row.timeout_unknown) + Number(row.transport_unknown);
  return total ? Math.round(Number(row.successful_ops) * 10000 / total) / 100 : "";
}

const recovery = rows.filter((row) => row.election_n > 0 && row.first_success_n > 0 &&
  (["E03", "E04", "E05", "E07", "E10", "E11", "E12", "E13"].includes(row.scenario) ||
   (row.scenario === "E17" && row.variant === "leader-stop")));
if (recovery.length) {
  const file = await data("recovery", recovery.map((r) =>
    [r.scenario === "E17" ? "E17/" + r.size : r.scenario, r.election_p50_ms, r.election_p95_ms, r.first_success_p50_ms, r.first_success_p95_ms]));
  plot("recovery", [
    'set title "New leader and first successful operation"',
    'set ylabel "Elapsed from action start (ms)"',
    'set yrange [0:*]',
    'set boxwidth 0.28',
    'set key top left',
    'plot ' + file + ' using ($0-0.16):2:xtic(1) with boxes lc rgb "' + colors.blue + '" title "Leader p50", ' +
      "'' using ($0-0.16):2:2:3 with yerrorbars lc rgb '#254679' notitle, " +
      "'' using ($0+0.16):4 with boxes lc rgb '" + colors.teal + "' title 'Operation p50', " +
      "'' using ($0+0.16):4:4:5 with yerrorbars lc rgb '#164c45' title 'Whiskers: p95'",
  ]);
}

const delays = rows.filter((r) => r.scenario === "E14");
const losses = rows.filter((r) => r.scenario === "E15");
if (delays.length && losses.length) {
  const format = (r, x) => [x, confirmed(r), r.latency_p95_ms];
  const delayFile = await data("delay", delays.map((r) => format(r, r.delayMs)));
  const lossFile = await data("loss", losses.map((r) => format(r, 100 * Number(r.lossProbability))));
  const series = (file) => 'plot ' + file + ' using 1:2 with linespoints lw 2 pt 7 lc rgb "' + colors.teal +
    '" title "Confirmed probes", ' + "'' using 1:3 axes x1y2 with linespoints lw 2 pt 5 lc rgb '" + colors.orange +
    "' title 'Successful latency p95'";
  plot("network", [
    'set multiplot layout 1,2 title "Service under Raft RPC faults"',
    'set yrange [0:105]',
    'set y2range [0:1000]',
    'set y2tics',
    'set key bottom left',
    'set ylabel "Confirmed probes (%)"',
    'set y2label "Successful latency p95 (ms)"',
    'set xlabel "Added one-way wait (ms)"',
    'set title "E14 — delay"',
    series(delayFile),
    'set xlabel "Outgoing RPC drop probability (%)"',
    'set title "E15 — packet loss"',
    series(lossFile),
    'unset multiplot',
  ]);
}

const timers = rows.filter((r) => r.scenario === "E16");
if (timers.length) {
  const file = await data("timers", timers.map((r) =>
    [r.electionMinMs + "–" + r.electionMaxMs, confirmed(r), r.term_delta_p50, r.term_delta_max]));
  plot("election-timeout", [
    'set title "E16 — election timeout: 100 ms delay and 10% loss"',
    'set xlabel "Election timeout range (ms)"',
    'set ylabel "Confirmed probes (%)"',
    'set y2label "Term increase"',
    'set yrange [0:105]',
    'set y2range [0:*]',
    'set y2tics',
    'set boxwidth 0.4',
    'set key bottom right',
    'plot ' + file + ' using 0:2:xtic(1) with boxes lc rgb "' + colors.teal + '" title "Confirmed probes", ' +
      "'' using 0:3:3:4 axes x1y2 with yerrorbars pt 7 lw 2 lc rgb '" + colors.orange + "' title 'Term p50 and maximum'",
  ]);
}

const comparisons = rows.filter((r) => r.scenario === "E17" && r.variant === "healthy");
if (comparisons.length > 1) {
  const file = await data("comparison", comparisons.map((r) => [r.size + " nodes", r.latency_p50_ms, r.latency_p95_ms, r.latency_max_ms]));
  plot("cluster-comparison", [
    'set title "E17 — latency with all nodes available"',
    'set ylabel "Successful operation latency (ms)"',
    'set yrange [0:*]',
    'set boxwidth 0.23',
    'set key top left',
    'plot ' + file + ' using ($0-0.24):2:xtic(1) with boxes lc rgb "' + colors.blue + '" title "p50", ' +
      "'' using 0:3 with boxes lc rgb '" + colors.teal + "' title 'p95', " +
      "'' using ($0+0.24):4 with boxes lc rgb '" + colors.orange + "' title 'Maximum'",
  ]);
}
