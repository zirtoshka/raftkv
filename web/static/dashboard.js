import { evidenceSignature, logWindow, nodeRole, partitionRules, roleLabel, ruleBlocks, ruleFor, rulesExcludeMajority } from "./model.js";

const $ = (id) => document.getElementById(id);
const svgNS = "http://www.w3.org/2000/svg";
const refreshMS = 400;
const roles = ["leader", "follower", "candidate", "unreachable"];
const termColors = ["#3069a8", "#16765d", "#7453a8", "#98610d", "#b44b40", "#24778a"];
const timeFormat = new Intl.DateTimeFormat("ru-RU", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
const eventFormat = new Intl.DateTimeFormat("ru-RU", { hour: "2-digit", minute: "2-digit", second: "2-digit", fractionalSecondDigits: 3 });
const state = {
  snapshot: null, fresh: false, paused: false, timer: null, poll: null,
  events: [], seen: new Set(), availability: new Map(), previousRules: new Map(),
  gatewayOnline: null, lastOperation: null, evidence: null, operationBusy: false, faultsBusy: false,
};

function el(tag, className, value) {
  const element = document.createElement(tag);
  if (className) element.className = className;
  if (value !== undefined) element.textContent = value;
  return element;
}

function text(id, value) {
  const target = $(id);
  if (target.textContent !== String(value)) target.textContent = value;
}

function displayTime(formatter, value) {
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? "—" : formatter.format(date);
}

function enqueuePoll(delay = refreshMS) {
  clearTimeout(state.timer);
  if (!state.paused) state.timer = setTimeout(poll, delay);
}

async function poll() {
  if (state.poll || state.paused) return;
  const start = performance.now();
  const controller = new AbortController();
  state.poll = controller;
  const deadline = setTimeout(() => controller.abort(), 2600);
  try {
    const response = await fetch("/dashboard/snapshot", { cache: "no-store", signal: controller.signal });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    const snapshot = await response.json();
    if (state.paused || controller.signal.reason === "paused") return;
    if (state.gatewayOnline === false) localEvent("gateway_online");
    state.gatewayOnline = true;
    state.fresh = true;
    ingest(snapshot);
    state.snapshot = snapshot;
    render();
  } catch {
    if (state.paused || controller.signal.reason === "paused") return;
    if (state.gatewayOnline !== false) localEvent("gateway_offline");
    state.gatewayOnline = false;
    state.fresh = false;
    render();
  } finally {
    clearTimeout(deadline);
    state.poll = null;
    enqueuePoll(Math.max(0, refreshMS - (performance.now() - start)));
  }
}

function addEvent(event) {
  const id = JSON.stringify([event.time, event.nodeId, event.event, event.details]);
  if (state.seen.has(id)) return;
  state.seen.add(id);
  // Keep the newest observations while remembering enough IDs to avoid replaying a node's ring.
  if (state.seen.size > 4096) state.seen.delete(state.seen.keys().next().value);
  state.events.push(event);
  state.events.sort((a, b) => Date.parse(b.time) - Date.parse(a.time));
  if (state.events.length > 800) state.events.length = 800;
}

function localEvent(event, details = {}, nodeId = "Gateway", time = new Date().toISOString()) {
  addEvent({ time, event, nodeId, details, source: "dashboard" });
}

function ingest(snapshot) {
  for (const node of snapshot.nodes) {
    for (const event of node.events ?? []) addEvent({ ...event, source: "raft" });
    const observed = state.availability.get(node.nodeId);
    const online = Boolean(node.status);
    if (observed !== online && (observed !== undefined || !online)) {
      localEvent(online ? "node_online" : "node_offline", {}, node.nodeId, snapshot.observedAt);
    }
    state.availability.set(node.nodeId, online);
    if (!online || !node.demoEnabled) continue;
    const previous = state.previousRules.get(node.nodeId);
    const now = node.faults ?? {};
    if (previous) {
      for (const peer of new Set([...Object.keys(previous), ...Object.keys(now)])) {
        if (JSON.stringify(previous[peer] ?? {}) !== JSON.stringify(now[peer] ?? {})) {
          localEvent(now[peer] ? "fault_changed" : "fault_cleared", { peer }, node.nodeId, snapshot.observedAt);
        }
      }
    }
    state.previousRules.set(node.nodeId, now);
  }
}

function render() {
  const snapshot = state.snapshot;
  const live = $("live-status");
  live.dataset.state = state.paused ? "paused" : state.gatewayOnline === false ? "error" : state.fresh ? "live" : "";
  text("live-label", state.paused ? "Опрос на паузе" : state.gatewayOnline === false ? "Gateway недоступен" : state.fresh ? "Опрос 400 мс" : "Подключение");
  text("observed-time", snapshot ? displayTime(timeFormat, snapshot.observedAt) : "—");
  if (snapshot) $("observed-time").dateTime = snapshot.observedAt;
  $("export").disabled = !snapshot && state.events.length === 0;
  $("check-quorum").disabled = !snapshot || !state.fresh || state.operationBusy;
  if (snapshot) {
    document.querySelector("main").classList.toggle("stale", !state.fresh);
    text("cluster-caption", !state.fresh ? "Последний снимок. Gateway не отвечает." :
      snapshot.demoEnabled ? "Demo mode включён · сетевые правила доступны" : "Диагностика кластера · demo mode выключен");
    renderOverview(snapshot);
    renderTopology(snapshot);
    renderLog(snapshot);
    renderSelections(snapshot);
    renderFaultControls(snapshot);
  } else if (state.gatewayOnline === false) {
    text("cluster-caption", "Gateway недоступен. Снимок ещё не получен.");
  }
  renderEvents();
}

function renderOverview(snapshot) {
  const online = snapshot.nodes.filter((node) => node.status);
  const leaders = online.filter((node) => node.status.role === "leader");
  const terms = [...new Set(online.map((node) => node.status.currentTerm))].sort((a, b) => a - b);
  text("metric-size", snapshot.nodes.length);
  text("metric-online", state.fresh ? `${online.length} / ${snapshot.nodes.length}` : "—");
  text("metric-quorum", snapshot.quorum);
  text("metric-leader", state.fresh ? snapshot.leaderId || "—" : "—");
  text("metric-leader-note", !state.fresh ? "Снимок устарел" : leaders.length > 1 ?
    `${leaders.length} узла сообщают Leader` : snapshot.leaderId ? `Терм ${snapshot.leaderTerm}` : "Gateway не видит лидера");
  text("metric-terms", state.fresh && terms.length ? (terms.length > 2 ? `${terms[0]}–${terms.at(-1)}` : terms.join(" / ")) : "—");
  text("metric-elections", `Попытки выборов ${state.fresh && online.length ? online.reduce((sum, node) => sum + node.status.electionCount, 0) : "—"}${state.fresh && online.length < snapshot.nodes.length && online.length ? " (по видимым)" : ""}`);

  const metric = $("metric-consensus").parentElement;
  const evidence = state.evidence;
  let title = "Не проверены";
  let note = "HTTP-статусы не доказывают кворум";
  let tone = "";
  if (!state.fresh) {
    note = "Свежего снимка нет";
  } else if (rulesExcludeMajority(snapshot)) {
    [title, note, tone] = ["Нет большинства", "По настроенным правилам сети", "error"];
  } else if (evidence && evidence.signature === evidenceSignature(snapshot)) {
    if (evidence.ok) [title, note, tone] = ["Подтверждены", `Ответ Raft в ${displayTime(timeFormat, evidence.time)}`, "ok"];
    else [title, note, tone] = ["Не подтверждены", evidence.message, "error"];
  } else if (!snapshot.leaderId) {
    [title, note] = ["Не проверены", "Gateway не видит лидера"];
  }
  metric.dataset.state = tone;
  text("metric-consensus", title);
  text("metric-consensus-note", note);
}

const layout = {
  3: [[19, 62], [50, 25], [81, 62]],
  5: [[50, 20], [83, 39], [72, 76], [28, 76], [17, 39]],
};
let topologySignature;

function renderTopology(snapshot) {
  const nodes = snapshot.nodes;
  const leaders = nodes.filter((node) => node.status?.role === "leader");
  text("topology-note", !state.fresh ? "Схема показывает последний полученный снимок." :
    leaders.length > 1 ? `Несколько лидеров по локальным статусам: ${leaders.map((node) => `${node.nodeId} (t${node.status.currentTerm})`).join(", ")}.` :
      nodes.some((node) => node.demoEnabled) ? "Цвет линий отражает правила Raft RPC, состояние связи не измеряется." :
        "Правила связи недоступны. Линии показывают настроенный состав.");
  const signature = JSON.stringify([nodes.map((node) => [node.nodeId, node.status, node.demoEnabled, node.faults]), snapshot.leaderId]);
  if (signature === topologySignature) return;
  topologySignature = signature;
  const positions = layout[nodes.length] ?? layout[3];
  const lines = document.createDocumentFragment();
  const cards = document.createDocumentFragment();
  nodes.forEach((node, i) => {
    const [x, y] = positions[i];
    for (let j = i + 1; j < nodes.length; j++) {
      const peer = nodes[j];
      const [x2, y2] = positions[j];
      const outbound = ruleFor(node, peer.nodeId);
      const inbound = ruleFor(peer, node.nodeId);
      const fromBlocked = ruleBlocks(outbound);
      const toBlocked = ruleBlocks(inbound);
      const impaired = [outbound, inbound].some((rule) => rule?.delayMs || rule?.dropProbability);
      const oneWay = fromBlocked !== toBlocked;
      const line = document.createElementNS(svgNS, oneWay ? "polyline" : "line");
      if (oneWay) {
        const ends = [`${x * 10},${y * 3}`, `${x2 * 10},${y2 * 3}`];
        if (toBlocked) ends.reverse();
        line.setAttribute("points", `${ends[0]} ${(x + x2) * 5},${(y + y2) * 1.5} ${ends[1]}`);
        line.setAttribute("fill", "none");
        line.setAttribute("marker-mid", "url(#blocked-arrow)");
      } else {
        for (const [key, value] of Object.entries({ x1: x * 10, y1: y * 3, x2: x2 * 10, y2: y2 * 3 })) {
          line.setAttribute(key, value);
        }
      }
      const type = fromBlocked || toBlocked ? "blocked" : impaired ? "impaired" :
        !outbound || !inbound ? "unknown" : [node.nodeId, peer.nodeId].includes(snapshot.leaderId) ? "leader-edge" : "";
      line.setAttribute("class", `edge ${type}`);
      const title = document.createElementNS(svgNS, "title");
      const describe = (rule) => ruleBlocks(rule) ? "заблокировано" : !rule ? "правило неизвестно" :
        rule.delayMs || rule.dropProbability ? `${rule.delayMs ?? 0} мс, потери ${Math.round((rule.dropProbability ?? 0) * 100)}%` : "без ограничений";
      title.textContent = `${node.nodeId} → ${peer.nodeId}: ${describe(outbound)} · ${peer.nodeId} → ${node.nodeId}: ${describe(inbound)}`;
      line.append(title);
      lines.append(line);
    }
    const role = nodeRole(node);
    const card = el("button", `node-card ${role}`);
    card.type = "button";
    card.title = `Выбрать адресат ${node.nodeId} (demo mode)`;
    card.dataset.nodeId = node.nodeId;
    card.style.left = `${x}%`;
    card.style.top = `${y}%`;
    const heading = el("span", "node-title");
    heading.append(el("i", "dot"), el("span", "", node.nodeId), el("span", "node-role", roleLabel(role)));
    const stats = el("span", "node-stats");
    for (const [label, key] of [["Term", "currentTerm"], ["Commit", "commitIndex"], ["Applied", "lastApplied"], ["Log", "lastLogIndex"]]) {
      const field = el("span", "", label);
      field.append(el("b", "", node.status?.[key] ?? "—"));
      stats.append(field);
    }
    card.append(heading, stats);
    cards.append(card);
  });
  $("link-lines").replaceChildren(lines);
  $("topology-nodes").replaceChildren(cards);
}

let logSignature;
function renderLog(snapshot) {
  const view = $("log-grid");
  const count = Number($("log-window").value);
  const signature = JSON.stringify([count, snapshot.nodes.map((node) => [node.status, node.log])]);
  if (logSignature === signature) return;
  logSignature = signature;
  const followTail = view.scrollWidth - view.scrollLeft - view.clientWidth < 16;
  const scrollLeft = view.scrollLeft;
  const { indices, end, conflicts } = logWindow(snapshot.nodes, count);
  const table = document.createDocumentFragment();
  const header = el("div", "log-track");
  header.append(el("span", "log-node log-index", "Узел / индекс"));
  for (const index of indices) header.append(el("span", "log-index", `#${index}`));
  table.append(header);
  for (const node of snapshot.nodes) {
    const track = el("div", "log-track");
    const label = el("div", `log-node ${nodeRole(node)}`);
    const lag = end - (node.status?.lastLogIndex ?? end);
    const note = !node.status ? "Нет ответа" : !node.log ? "Журнал недоступен" :
      lag ? `Отставание: ${lag}` : `commit ${node.status.commitIndex}`;
    label.append(el("strong", "", node.nodeId), el("small", "", note));
    track.append(label);
    const entries = new Map((node.log ?? []).map((entry) => [entry.index, entry]));
    for (const index of indices) {
      const entry = entries.get(index);
      if (!entry || !node.status) {
        track.append(el("span", "log-gap"));
        continue;
      }
      const applied = index <= node.status.lastApplied;
      const committed = index <= node.status.commitIndex;
      const status = applied ? "applied" : committed ? "committed" : "pending";
      const item = el("div", `log-entry ${status}${conflicts.has(index) ? " conflict" : ""}`);
      item.style.setProperty("--entry-color", termColors[entry.term % termColors.length]);
      item.title = `#${index} · term ${entry.term} · ${entry.operation} ${entry.key ?? ""} · ${committed ? "committed" : "uncommitted"} · ${applied ? "applied" : "not applied"}${conflicts.has(index) ? " · конфликт" : ""}`;
      item.append(el("span", "term", `t${entry.term}`), el("strong", "", entry.operation),
        el("span", "key", entry.key ?? "—"), el("span", "entry-state", applied ? "✓ Применена" : committed ? "Подтверждена" : "Не подтверждена"));
      track.append(item);
    }
    table.append(track);
  }
  view.style.setProperty("--columns", Math.max(1, indices.length));
  view.replaceChildren(table);
  view.scrollLeft = followTail ? view.scrollWidth : scrollLeft;
}

function fillSelect(id, ids, preferred = "", optional = false) {
  const target = $(id);
  const options = optional ? ["", ...ids] : ids;
  if (JSON.stringify(options) === JSON.stringify([...target.options].map((option) => option.value))) return;
  const old = target.value;
  target.replaceChildren(...options.map((value) => new Option(value || "Не сравнивать", value)));
  if (options.includes(old)) target.value = old;
  else if (options.includes(preferred)) target.value = preferred;
}

function renderSelections(snapshot) {
  const ids = snapshot.nodes.map((node) => node.nodeId);
  const target = $("kv-target");
  const old = target.value;
  const options = [new Option("Gateway (автоматический выбор лидера)", "")];
  if (snapshot.demoEnabled) {
    for (const node of snapshot.nodes) {
      options.push(new Option(node.nodeId + " · " + (node.status ? roleLabel(nodeRole(node)) : "Unreachable"), node.nodeId));
    }
  }
  if (JSON.stringify(options.map(o => [o.value, o.text])) !== JSON.stringify([...target.options].map(o => [o.value, o.text]))) {
    target.replaceChildren(...options);
    target.value = options.some(o => o.value === old) ? old : "";
  }
  refreshTarget();
  fillSelect("fault-from", ids);
  fillSelect("fault-to", ids, ids[1]);
}

function refreshTarget() {
  const target = $("kv-target").value;
  $("local-read").disabled = state.operationBusy || !target;
  text("target-info", target ? "Запрос только в " + target + ". Без поиска лидера и повторов. Локальные данные могут отставать." :
    "Gateway ищет лидера и повторяет запрос при его смене.");
}

const eventNames = {
  election_started: "Начало выборов", term_changed: "Изменение терма", role_changed: "Смена роли", leader_elected: "Лидер избран",
  log_replicated: "Записи реплицированы", commit_advanced: "Журнал подтверждён", log_truncated: "Усечение журнала",
  storage_failed: "Ошибка хранения", node_offline: "Узел недоступен", node_online: "Узел снова отвечает",
  gateway_offline: "Gateway недоступен", gateway_online: "Gateway снова отвечает",
  fault_changed: "Правило связи изменено", fault_cleared: "Ограничение снято", client_operation: "Ответ на KV-операцию",
};
const eventColors = {
  election_started: "var(--yellow)", term_changed: "var(--yellow)", leader_elected: "var(--mint)", commit_advanced: "var(--mint)",
  node_offline: "var(--pink)", storage_failed: "var(--pink)", gateway_offline: "var(--pink)", node_online: "var(--mint)",
  fault_changed: "var(--pink)", fault_cleared: "var(--mint)", log_truncated: "var(--pink)",
};

function eventDetail(event) {
  const item = event.details ?? {};
  const details = [];
  if (event.currentTerm !== undefined) details.push(`t${event.currentTerm}`);
  if (item.previousTerm !== undefined) details.push(`из t${item.previousTerm}`);
  if (item.previousRole && item.role) details.push(`${roleLabel(item.previousRole)} → ${roleLabel(item.role)}`);
  if (item.leaderId) details.push(`от ${item.leaderId}`);
  if (item.fromIndex !== undefined) details.push(`#${item.fromIndex}${item.lastIndex !== undefined && item.lastIndex !== item.fromIndex ? `–#${item.lastIndex}` : ""}`);
  if (item.commitIndex !== undefined) details.push(`до #${item.commitIndex}`);
  if (item.votes !== undefined) details.push(`голоса ${item.votes}/${item.quorum}`);
  if (item.peer) details.push(`→ ${item.peer}`);
  if (item.method) details.push(`${item.method} ${item.key} · ${item.outcome}`);
  if (item.error) details.push(item.error);
  return [event.nodeId, ...details].filter(Boolean).join(" · ");
}

let eventSignature;
function renderEvents() {
  const recent = state.events.slice(0, 120);
  const signature = JSON.stringify(recent);
  if (signature === eventSignature) return;
  eventSignature = signature;
  text("event-count", state.events.length);
  if (!recent.length) {
    $("event-list").replaceChildren(el("li", "empty", "Пока нет событий"));
    return;
  }
  const fragment = document.createDocumentFragment();
  for (const event of recent) {
    const item = el("li", "event");
    item.style.setProperty("--event-color", eventColors[event.event] ?? "var(--blue)");
    const time = el("time", "", displayTime(eventFormat, event.time));
    time.dateTime = event.time;
    item.append(el("i", "dot"), el("strong", "", eventNames[event.event] ?? event.event), time,
      el("small", "", eventDetail(event)));
    fragment.append(item);
  }
  const list = $("event-list");
  const scrollTop = list.scrollTop;
  list.replaceChildren(fragment);
  list.scrollTop = scrollTop;
}

function requestID() {
  if (crypto.randomUUID) return crypto.randomUUID();
  return "ui-" + Array.from(crypto.getRandomValues(new Uint8Array(16)), (byte) => byte.toString(16).padStart(2, "0")).join("");
}

function setOperationBusy(busy) {
  state.operationBusy = busy;
  $("execute").disabled = busy;
  $("retry-operation").disabled = busy || !state.lastOperation;
  $("retry-operation").title = state.lastOperation ? "Повторить " + state.lastOperation.method + " " + state.lastOperation.key + " → " + (state.lastOperation.target || "Gateway") : "";
  $("kv-target").disabled = busy;
  refreshTarget();
  $("check-quorum").disabled = busy || !state.fresh || !state.snapshot;
}

async function operation(command) {
  if (state.operationBusy) return;
  text("result-target", command.target || "Gateway");
  text("result-request", command.method + " /kv/" + command.key);
  if ([".", ".."].includes(command.key)) {
    showResult("error", "Недопустимый сегмент URL", "Ключ не может состоять только из одной или двух точек.", command.id, "—", null);
    return;
  }
  state.lastOperation = command;
  const target = command.target || "";
  $("kv-target").value = target;
  setOperationBusy(true);
  showResult("", "Запрос отправлен", `${command.method} /kv/${command.key}`, command.id, "—", null);
  const start = performance.now();
  const signature = evidenceSignature(state.snapshot);
  const headers = { "X-Request-ID": command.id };
  const options = { method: command.method, headers, signal: AbortSignal.timeout(8000) };
  if (command.method === "PUT") {
    headers["Content-Type"] = "application/json";
    options.body = JSON.stringify({ value: command.value });
  }
  try {
    const path = `/kv/${encodeURIComponent(command.key)}`;
    const response = await fetch(target ? `/dashboard/nodes/${encodeURIComponent(target)}${path}` : path, options);
    const body = await response.text();
    let payload;
    try { payload = JSON.parse(body); } catch { payload = {}; }
    const answered = response.headers.get("X-Raft-Node");
    const attempted = response.headers.get("X-Raft-Attempted-Node");
    const quorumConfirmed = Boolean(answered) && (response.ok || ["not_found", "request_id_conflict"].includes(payload.error));
    const uncertain = response.status === 504 || payload.error === "request_timeout";
    const unavailable = payload.error === "leader_unavailable";
    const status = command.probe && quorumConfirmed ? "Кворум подтверждён" :
      response.ok ? "Операция подтверждена" : uncertain ? "Результат неизвестен" :
        unavailable ? "Лидер недоступен" : payload.error === "not_found" ? "Ключ не найден" :
          payload.error === "not_leader" ? "Узел не лидер" :
          payload.error === "request_id_conflict" ? "Конфликт Request ID" : "Запрос отклонён";
    let explanation = Object.keys(payload).length ? JSON.stringify(payload, null, 2) : body.trim();
    if (response.ok && command.method !== "GET") explanation = command.method === "PUT" ?
      `${command.key} = ${JSON.stringify(command.value)}` : `Удалён ключ «${command.key}»`;
    if (response.ok && command.method === "GET") explanation = `${command.key} = ${JSON.stringify(payload.value)}`;
    if (command.probe && quorumConfirmed) explanation = "Пробное чтение прошло через журнал Raft.";
    if (uncertain) explanation += "\nРезультат неизвестен. Повторите с тем же Request ID.";
    if (unavailable) explanation = "Gateway не нашёл лидера до дедлайна. Запрос не был направлен узлу.";
    if ((uncertain || unavailable) && state.snapshot && rulesExcludeMajority(state.snapshot)) {
      explanation += " По настроенным правилам ни у одного узла нет большинства.";
    }
    if (quorumConfirmed || (!target && (uncertain || unavailable))) {
      state.evidence = { signature, time: Date.now(), ok: quorumConfirmed,
        message: uncertain ? "Последний запрос истёк" : "Gateway не нашёл лидера" };
    }
    const tone = response.ok || (command.probe && quorumConfirmed) ? "ok" : uncertain ? "uncertain" : "error";
    showResult(tone, `${status} · HTTP ${response.status}`, explanation, payload.requestId ?? command.id,
      answered ?? attempted ?? (target || "—"), performance.now() - start, !answered && Boolean(attempted || target));
    localEvent("client_operation", { method: command.method, key: command.key, outcome: status }, answered ?? (target || "Gateway"));
  } catch {
    const message = "Ответ не получен. Операция могла дойти до кластера. Повторите с тем же requestId.";
    if (!target) state.evidence = { signature, time: Date.now(), ok: false, message: "Последний ответ не получен" };
    showResult("uncertain", "Результат неизвестен", message, command.id, target || "—", performance.now() - start, Boolean(target));
    localEvent("client_operation", { method: command.method, key: command.key, outcome: "ответ не получен" });
  } finally {
    setOperationBusy(false);
    render();
  }
}

async function readLocal() {
  const target = $("kv-target").value;
  if (!target || state.operationBusy) return;
  setOperationBusy(true);
  text("result-target", target);
  text("result-request", "GET /debug/kv");
  showResult("", "Локальное чтение", "GET /debug/kv", "—", target, null);
  const start = performance.now();
  try {
    const response = await fetch(`/dashboard/nodes/${encodeURIComponent(target)}/debug/kv`, { cache: "no-store", signal: AbortSignal.timeout(8000) });
    const body = await response.text();
    let result = body;
    try { result = JSON.stringify(JSON.parse(body), null, 2); } catch {}
    showResult(response.ok ? "ok" : "error",
      (response.ok ? "Локальное состояние · без консенсуса" : "Диагностика недоступна") + " · HTTP " + response.status,
      result, "—", target, performance.now() - start, !response.headers.get("X-Raft-Node"));
  } catch {
    showResult("error", "Диагностика недоступна", "Узел не ответил.", "—", target, performance.now() - start, true);
  } finally { setOperationBusy(false); }
}

function showResult(tone, status, body, id, node, latency, attempted = false) {
  $("kv-result").dataset.state = tone;
  text("result-status", status);
  text("result-body", body);
  text("result-id", id);
  text("result-node-label", attempted ? "Последняя попытка" : "Узел");
  text("result-node", node);
  text("result-latency", latency === null ? "" : `${Math.round(latency)} мс`);
}

function renderFaultControls(snapshot) {
  const controls = $("fault-controls");
  controls.disabled = !state.fresh || state.paused || !snapshot.demoEnabled || state.faultsBusy;
  $("preset-split").disabled = snapshot.nodes.length !== 5;
  document.querySelector('[data-preset="isolate"]').disabled = !snapshot.leaderId;
  const count = snapshot.nodes.filter((node) => node.status && node.demoEnabled).length;
  text("demo-mode", snapshot.demoEnabled ? `Demo mode · доступно узлов для управления ${count}/${snapshot.nodes.length}` :
    "Управление выключено. Запустите Gateway и узлы в demo mode.");
}

function faultFeedback(message, failed = false) {
  text("fault-feedback", message);
  $("fault-feedback").dataset.state = failed ? "error" : "";
}

async function applyFaults(updates) {
  if (!state.snapshot?.demoEnabled || state.faultsBusy || !state.fresh || state.paused) return;
  state.faultsBusy = true;
  renderFaultControls(state.snapshot);
  faultFeedback("Применение правил…");
  try {
    const response = await fetch("/dashboard/faults", {
      method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify(updates),
      signal: AbortSignal.timeout(3000),
    });
    const body = await response.text();
    let result;
    try { result = JSON.parse(body); } catch { throw new Error(body.trim() || `HTTP ${response.status}`); }
    const failed = Object.entries(result).filter(([, value]) => !value.applied);
    if (failed.length) {
      faultFeedback(`Применено ${Object.keys(result).length - failed.length}/${Object.keys(result).length}. ${failed.map(([id, value]) => `${id}: ${value.error}`).join(" · ")}.`, true);
    } else {
      faultFeedback(`Правила подтверждены ${Object.keys(result).length} узлами. Схема обновится при опросе.`);
    }
  } catch (error) {
    faultFeedback(`Изменения не подтверждены. Проверьте снимок перед повтором. ${error.message}`, true);
  } finally {
    state.faultsBusy = false;
    render();
    enqueuePoll(0);
  }
}

function ids() { return state.snapshot?.nodes.map((node) => node.nodeId) ?? []; }

function runPartition(groups) {
  try { applyFaults(partitionRules(groups, ids())); }
  catch (error) { faultFeedback(error.message, true); }
}

function preset(kind) {
  const members = ids();
  if (kind === "split" && members.length === 5) runPartition([members.slice(0, 2), members.slice(2)]);
  if (kind === "isolate" && state.snapshot?.leaderId) {
    const leader = state.snapshot.leaderId;
    runPartition([[leader], members.filter((id) => id !== leader)]);
  }
  if (kind === "no-majority") {
    const groups = [];
    const groupSize = state.snapshot.quorum - 1;
    for (let i = 0; i < members.length; i += groupSize) groups.push(members.slice(i, i + groupSize));
    runPartition(groups);
  }
}

function linkUpdate() {
  const from = $("fault-from").value;
  const to = $("fault-to").value;
  if (!from || !to || from === to) {
    faultFeedback("Выберите два разных узла.", true);
    return;
  }
  const pair = [[from, to]];
  if ($("fault-both").checked) pair.push([to, from]);
  const updates = Object.create(null);
  const rule = {
    blocked: $("fault-blocked").checked, delayMs: Number($("fault-delay").value),
    dropProbability: Number($("fault-drop").value) / 100,
  };
  for (const [source, target] of pair) {
    const row = state.snapshot.nodes.find((node) => node.nodeId === source);
    if (!row?.status || !row.demoEnabled) {
      faultFeedback(`Правила ${source} недоступны. Изменение не отправлено.`, true);
      return;
    }
    const next = { ...row.faults };
    if (rule.blocked || rule.delayMs || rule.dropProbability) next[target] = rule;
    else delete next[target];
    updates[source] = next;
  }
  applyFaults(updates);
}

function syncLinkForm() {
  const source = state.snapshot?.nodes.find((entry) => entry.nodeId === $("fault-from").value);
  const rule = source && ruleFor(source, $("fault-to").value);
  $("fault-blocked").checked = Boolean(rule?.blocked);
  $("fault-delay").value = rule?.delayMs ?? 0;
  $("fault-drop").value = (rule?.dropProbability ?? 0) * 100;
}

function exportData() {
  const blob = new Blob([JSON.stringify({
    exportedAt: new Date().toISOString(), stale: !state.fresh || state.paused, snapshot: state.snapshot, events: state.events,
  }, null, 2)], { type: "application/json" });
  const link = el("a");
  link.href = URL.createObjectURL(blob);
  link.download = `raftkv-${new Date().toISOString().replaceAll(":", "-")}.json`;
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 1000);
}

$("toggle-live").addEventListener("click", () => {
  state.paused = !state.paused;
  $("toggle-live").setAttribute("aria-pressed", state.paused);
  text("toggle-live", state.paused ? "Возобновить опрос" : "Пауза опроса");
  if (state.paused) {
    clearTimeout(state.timer);
    state.poll?.abort("paused");
  } else {
    enqueuePoll(0);
  }
  render();
});
$("export").addEventListener("click", exportData);
$("kv-form").addEventListener("change", (event) => {
  if (event.target.name === "method") $("value-field").hidden = event.target.value !== "PUT";
});
$("kv-form").addEventListener("submit", (event) => {
  event.preventDefault();
  operation({ method: new FormData(event.currentTarget).get("method"), key: $("kv-key").value,
    value: $("kv-value").value, id: requestID(), target: $("kv-target").value });
});
$("retry-operation").addEventListener("click", () => state.lastOperation && operation(state.lastOperation));
$("check-quorum").addEventListener("click", () => {
  $("kv-target").value = "";
  refreshTarget();
  operation({ method: "GET", key: "__raftkv_quorum_probe__", id: requestID(), probe: true });
});
$("log-window").addEventListener("change", () => state.snapshot && renderLog(state.snapshot));
$("kv-target").addEventListener("change", refreshTarget);
$("local-read").addEventListener("click", readLocal);
$("topology-nodes").addEventListener("click", (event) => {
  const id = event.target.closest("[data-node-id]")?.dataset.nodeId;
  if (!id || !state.snapshot?.demoEnabled || state.operationBusy) return;
  $("kv-target").value = id;
  refreshTarget();
  $("operations").scrollIntoView({ block: "nearest" });
});
document.querySelectorAll("[data-preset]").forEach((button) => button.addEventListener("click", () => preset(button.dataset.preset)));
$("partition-form").addEventListener("submit", (event) => {
  event.preventDefault();
  runPartition($("partition-groups").value.split("|").map((group) => group.split(",").map((id) => id.trim())));
});
$("link-form").addEventListener("submit", (event) => {
  event.preventDefault();
  linkUpdate();
});
for (const select of ["fault-from", "fault-to"]) $(select).addEventListener("change", syncLinkForm);
$("reset-faults").addEventListener("click", () => applyFaults(Object.fromEntries(ids().map((id) => [id, {}]))));
poll();
