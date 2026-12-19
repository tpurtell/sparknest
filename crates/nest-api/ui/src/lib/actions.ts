// Actions on a selection (a path or hf:org/name), shared by the treemap's
// context menu, model details and the files list.

import { get, post, api, type TreeNode } from "./api";
import { app, startJob, targets, toast, go, places } from "./state.svelte";
import { pick, inform, confirm, openMenu, openPlace, type MenuItem } from "./ui.svelte";
import { human, selLabel } from "./format";
import { download, remove as deletePath } from "./files.svelte";

export async function copyTo(selector: string, hosts?: string[]) {
  const to =
    hosts ??
    (await pick(
      `Copy ${selLabel(selector)} to…`,
      targets().map((t) => ({ name: t.name, kind: t.kind === "host" ? "host" : "archive" })),
    ));
  if (!to?.length) return;
  await startJob("/v1/replicate", { selector, hosts: to }, `Copying ${selLabel(selector)} to ${to.join(", ")}`);
}

/** Delete a Hugging Face repo from the hub, every copy: `hf cache rm` on
 *  the daemon's host (it knows which shared blobs other repos use). */
export async function deleteModel(selector: string, stay = false) {
  const label = selLabel(selector);
  let d: { repos?: number; revisions?: number; size?: string };
  try {
    d = (await post<{ dry_run: typeof d }>("/v1/hf/remove", { targets: [selector], dry_run: true })).dry_run;
  } catch (e) {
    toast((e as Error).message, true);
    return;
  }
  // One branch of a repo with several is a revision, not a repo: hf
  // removes that snapshot and the shared blobs only it used.
  if (!d?.repos && !d?.revisions) {
    await inform(
      `hf cannot see ${label}`,
      `Its refs may name a revision the hub does not hold. Run "Tidy hub…" in the Models view (it repairs them first), then delete it again: deleting the folder alone would leave its weights in the shared store.`,
    );
    return;
  }
  const what = d.repos
    ? `${d.revisions ?? 1} revision${d.revisions === 1 ? "" : "s"}`
    : "this branch (the repo's other branches stay)";
  const ok = await confirm(
    `Delete ${label}?`,
    `hf removes ${what} (${d.size ?? "?"}) from every host and archive store. This cannot be undone.`,
    "Delete",
    true,
  );
  if (!ok) return;
  await startJob("/v1/hf/remove", { targets: [selector] }, `Deleting ${label}`);
  if (!stay) go("models");
}

type RepairStep = { repo: string; action: string; ref: string; to: string; why: string };

/** Tidy the hub: make the refs hf ignores true again (`nest hf repair`),
 *  then prune revisions no ref points at (`hf cache prune`). Each step is
 *  shown before anything changes; model files are only ever removed by
 *  prune, and only what no current snapshot links. */
export async function tidyHub() {
  let steps: RepairStep[];
  try {
    steps = (await post<{ steps: RepairStep[] }>("/v1/hf/repair", { dry_run: true })).steps ?? [];
  } catch (e) {
    toast((e as Error).message, true);
    return;
  }
  const act = steps.filter((s) => s.action !== "report");
  const name = (r: string) => r.replace(/^(models|datasets)--/, "").replace("--", "/");
  const line = (s: RepairStep) =>
    `${name(s.repo)}: ${
      s.action === "point" ? `refs/${s.ref} → ${s.to.slice(0, 12)}` : s.action === "drop-ref" ? `drop refs/${s.ref}` : s.action === "remove-repo" ? "remove (only refs, nothing downloaded)" : `left alone: ${s.why}`
    }`;
  if (act.length) {
    const ok = await confirm(
      `Repair ${act.length} ref${act.length === 1 ? "" : "s"}?`,
      `hf ignores these repos (it can neither list nor delete them). From what the hub holds:\n\n${steps.map(line).join("\n")}\n\nModel files are not touched.`,
      "Repair",
    );
    if (!ok) return;
    try {
      await post("/v1/hf/repair", { dry_run: false });
      toast(`Repaired ${act.length} ref${act.length === 1 ? "" : "s"}`);
    } catch (e) {
      toast((e as Error).message, true);
      return;
    }
  } else if (steps.length) {
    await inform("Refs left alone", steps.map(line).join("\n"));
  }
  let report: { revisions?: number; size?: string; incomplete?: number; output?: string };
  try {
    report = (await post<{ report: typeof report }>("/v1/hf/prune", { dry_run: true })).report ?? {};
  } catch (e) {
    toast((e as Error).message, true);
    return;
  }
  if (!report.revisions && !report.incomplete) {
    await inform("The hub is tidy", act.length ? "Refs repaired; no detached revisions or incomplete downloads." : "No refs to repair, no detached revisions or incomplete downloads.");
    return;
  }
  const ok = await confirm(
    `Prune ${report.revisions ?? 0} detached revision${report.revisions === 1 ? "" : "s"}?`,
    `hf cache prune removes revisions no ref points at${report.incomplete ? ` and ${report.incomplete} incomplete download${report.incomplete === 1 ? "" : "s"}` : ""}, freeing ${report.size ?? "?"}. Blobs a current snapshot links stay. Anything that loads an old revision by its commit loses it. \`nest hf prune\` lists them.`,
    "Prune",
    true,
  );
  if (!ok) return;
  try {
    const r = await post<{ rules_removed?: string[] }>("/v1/hf/prune", { dry_run: false });
    const gone = r.rules_removed ?? [];
    toast(`Pruned ${report.revisions ?? 0} revision${report.revisions === 1 ? "" : "s"}${gone.length ? `; rules removed with them: ${gone.join(", ")}` : ""}`);
  } catch (e) {
    toast((e as Error).message, true);
  }
}

export async function removeFrom(selector: string, hosts?: string[]) {
  const from =
    hosts ??
    (await pick(
      `Remove ${selLabel(selector)} from…`,
      targets().map((t) => ({ name: t.name, kind: t.kind === "host" ? "host" : "archive" })),
      true,
      "The last copy of a file is never removed.",
    ));
  if (!from?.length) return;
  // Removing a copy never loses data (the last copy always stays), so it
  // happens at once; what was kept is explained.
  try {
    const v = await post<{ hosts: { host: string; removed: number; refused: [number, string][] }[] }>("/v1/evict", {
      selector,
      hosts: from,
    });
    const kept = v.hosts.filter((r) => r.refused.length);
    const removed = v.hosts.reduce((a, r) => a + r.removed, 0);
    if (removed) toast(`Removed ${removed} file${removed === 1 ? "" : "s"} of ${selLabel(selector)} from ${v.hosts.filter((r) => r.removed).map((r) => r.host).join(", ")}`);
    if (kept.length) {
      const n = kept.reduce((a, r) => a + r.refused.length, 0);
      await inform(
        removed ? `Kept ${n} file${n === 1 ? "" : "s"}` : `Not removed from ${kept.map((r) => r.host).join(", ")}`,
        `${n === 1 ? "That file is" : "Those files are"} the last copy anywhere in sparknest, so ${n === 1 ? "it stays" : "they stay"}. Copy ${selLabel(selector)} somewhere else (or offload it to an archive) first.`,
      );
    }
  } catch (e) {
    toast((e as Error).message, true);
  }
}

export async function keepOn(selector: string) {
  const hosts = await pick(
    `Keep ${selLabel(selector)} on…`,
    [{ name: "@all", kind: "group" }, ...app.groups.map((g) => ({ name: "@" + g.name, kind: "group" })), ...targets().map((t) => ({ name: t.name, kind: t.kind }))],
    true,
    "Makes an automatic rule: copies follow new files, and plans never remove them from these places.",
  );
  if (!hosts?.length) return;
  const name = selLabel(selector).replace(/[^a-zA-Z0-9_-]+/g, "-").replace(/^-|-$/g, "").slice(0, 40) || "rule";
  try {
    await api("PUT", "/v1/rules/" + encodeURIComponent(name), { selector, hosts, auto: true });
    toast(`Rule ${name}: ${selLabel(selector)} → ${hosts.join(", ")}`);
  } catch (e) {
    toast((e as Error).message, true);
  }
}

export interface PassthroughState {
  files: number;
  always: number;
}
export const passthroughState = (selector: string) =>
  get<PassthroughState>("/v1/passthrough?selector=" + encodeURIComponent(selector));

/** Hand a selection's files to the kernel on every host that has them all
 *  (ADR-053), or return them to each host's policy. Asks when `always` is
 *  not given. Resolves to whether anything changed. */
export async function setPassthrough(selector: string, always?: boolean): Promise<boolean> {
  const label = selLabel(selector);
  if (always === undefined) {
    let s: PassthroughState;
    try {
      s = await passthroughState(selector);
    } catch (e) {
      toast((e as Error).message, true);
      return false;
    }
    const all = s.files > 0 && s.always === s.files;
    const ok = await confirm(
      all ? `Return ${label} to each host's policy?` : `Always passthrough ${label}?`,
      all
        ? "Hosts go back to their own passthrough policy: reads of files with copies on several hosts may be spread over them again."
        : `Hosts with a complete local copy hand ${s.files === 1 ? "this file" : `these ${s.files.toLocaleString()} files`} to the kernel: the lowest latency, but reads are never spread over other copies.${s.always ? ` ${s.always.toLocaleString()} already are.` : ""}`,
      all ? "Return" : "Always passthrough",
    );
    if (!ok) return false;
    always = !all;
  }
  try {
    const r = await post<{ files: number; changed: number; errors: string[] }>("/v1/passthrough", { selector, always });
    if (r.errors.length) toast(`${r.errors.length} file${r.errors.length === 1 ? "" : "s"} of ${label} not changed: ${r.errors[0]}`, true);
    else toast(always ? `${label}: always passthrough where a host has it all` : `${label}: back to each host's policy`);
    return true;
  } catch (e) {
    toast((e as Error).message, true);
    return false;
  }
}

/** The context menu for a treemap block (or any node with a selector). */
export function nodeMenu(n: TreeNode, x: number, y: number, scope: string | null, zoom?: () => void) {
  const sel = n.selector;
  const sub = `${human(n.bytes)}${n.files > 1 ? ` · ${n.files.toLocaleString()} files` : ""}${n.hosts?.length ? ` · on ${n.hosts.join(", ")}` : ""}`;
  if (n.kind === "free") {
    return openMenu(x, y, n.name, sub, [
      { label: "Plan to make room here", icon: "plans", run: () => go("plans", "", { host: n.name.replace(/^free on /, "") }) },
    ]);
  }
  if (!sel) return openMenu(x, y, n.name, sub, [{ label: "Nothing to act on here", disabled: true }]);
  const isHost = scope && places().some((h) => h.name === scope);
  const items: MenuItem[] = [];
  if (zoom && (n.children?.length || n.truncated)) items.push({ label: "Zoom in", icon: "zoom", run: zoom });
  if (n.kind === "repo" || n.kind === "revision") items.push({ label: "Model details", icon: "info", run: () => go("models", sel) });
  items.push(
    { label: "Place…", icon: "target", hint: "hosts, replicas, archive", run: () => openPlace(sel, n.kind === "repo" ? n.name : selLabel(sel)) },
    { label: "Copy to…", icon: "copy", run: () => copyTo(sel) },
    { label: "Keep on… (rule)", icon: "pin", run: () => keepOn(sel) },
    { label: "Passthrough…", icon: "bolt", hint: "lowest latency", run: () => setPassthrough(sel) },
    { sep: true, label: "" },
  );
  if (isHost) items.push({ label: `Remove from ${scope}`, icon: "trash", danger: true, run: () => removeFrom(sel, [scope!]) });
  items.push({ label: "Remove from…", icon: "trash", danger: true, run: () => removeFrom(sel) });
  // A branch of a repo cached at several: its snapshot, through hf.
  if (n.kind === "revision")
    items.push({ sep: true, label: "" }, { label: "Delete branch…", icon: "trash", danger: true, run: () => deleteModel(sel, true) });
  if (n.path) {
    const dir = n.kind === "dir" || n.kind === "group";
    items.push(
      { sep: true, label: "" },
      { label: dir ? "Download as .tar" : "Download", icon: "up", run: () => download(n.path!) },
      { label: "Show in files", icon: "files", run: () => go("files", n.kind === "file" ? n.path!.slice(0, n.path!.lastIndexOf("/")) || "/" : n.path!) },
      n.kind === "repo"
        ? { label: "Delete model…", icon: "trash", danger: true, run: () => deleteModel(sel, true) }
        : { label: "Delete everywhere…", icon: "trash", danger: true, run: () => deletePath(n.path!, n.kind !== "file") },
    );
  }
  openMenu(x, y, n.name, sub, items);
}
