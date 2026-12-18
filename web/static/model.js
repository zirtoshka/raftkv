export function nodeRole(node) {
  const role = node.status?.role;
  return ["leader", "follower", "candidate"].includes(role) ? role : "unreachable";
}

export function roleLabel(role) {
  return role[0].toUpperCase() + role.slice(1);
}

export function ruleFor(node, target) {
  return node.demoEnabled ? node.faults?.[target] ?? {} : null;
}

export function ruleBlocks(rule) {
  return Boolean(rule?.blocked || rule?.dropProbability === 1);
}

export function rulesExcludeMajority(snapshot) {
  const { nodes, quorum } = snapshot;
  return nodes.length > 0 && nodes.every((source) =>
    1 + nodes.filter((target) => target !== source && !ruleBlocks(ruleFor(source, target.nodeId))).length < quorum
  );
}

export function partitionRules(groups, ids) {
  const assigned = groups.flat();
  if (groups.length < 2 || groups.some((group) => group.length === 0) ||
      assigned.length !== ids.length || new Set(assigned).size !== ids.length ||
      assigned.some((id) => !ids.includes(id))) {
    throw new Error("Укажите каждый узел ровно один раз и разделите группы символом |.");
  }
  return Object.fromEntries(groups.flatMap((group) => group.map((source) => [
    source, Object.fromEntries(ids.filter((target) => !group.includes(target))
      .map((target) => [target, { blocked: true }])),
  ])));
}

export function logWindow(nodes, size) {
  const end = Math.max(0, ...nodes.map((node) => node.status?.lastLogIndex ?? 0));
  const start = Math.max(1, end - size + 1);
  const indices = Array.from({ length: Math.max(0, end - start + 1) }, (_, index) => start + index);
  const versions = new Map();
  for (const node of nodes) {
    for (const entry of node.log ?? []) {
      if (entry.index < start) continue;
      if (!versions.has(entry.index)) versions.set(entry.index, new Set());
      versions.get(entry.index).add(JSON.stringify([entry.term, entry.operation, entry.key, entry.requestId]));
    }
  }
  return { indices, end, conflicts: new Set([...versions].filter(([, values]) => values.size > 1).map(([index]) => index)) };
}

export function evidenceSignature(snapshot) {
  if (!snapshot) return "";
  return JSON.stringify([snapshot.leaderId, snapshot.leaderTerm,
    snapshot.nodes.map((node) => [node.nodeId, Boolean(node.status), node.demoEnabled, node.faults])]);
}
