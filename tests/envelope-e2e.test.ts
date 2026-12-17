// Plugin envelope (discussions/7978) — end-to-end: a real proxy (egress
// plane + pluginEnvelope on), a fake upstream, and a scripted "pi-shaped"
// client that speaks create (FIRST-MESSAGE bootstrap only) → append
// (anchorRid + new entries only) → stale-anchor 400 → create fence 400
// (a create on a non-empty ledger dies; owner ruling 2026-12-15).
// DB asserts (#8804): row identity is the server-issued rid — every
// conversation row has msgid "" and its bytes.id is a server-issued r<rid> (no h_ rows),
// element groups stay aligned with the client's branch, and the ack is the
// server's branch boundary.

import assert from "node:assert/strict";
import http from "node:http";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import test from "node:test";
import { DatabaseSync } from "node:sqlite";
import { defaultConfig } from "acp-kernel";
import { startServer } from "../src/server.ts";
import type { ProxyOptions } from "../src/config.ts";
import { SessionStore, _setStoreForTest, _resetStoreForTest } from "../src/persist.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import { setLogCapture } from "../src/logger.ts";
import { stripLeadingAcpTag } from "../src/storage/egress-state.ts";

const MODEL = "gpt-test";
process.env.BILI_TEST_FORCE_FULL_DDL = "1"; // mixed egress/legacy control DB

function listen(server: http.Server): Promise<void> {
    if (server.listening) return Promise.resolve();
    return once(server, "listening").then(() => undefined);
}

// Minimal body (owner ruling 2026-11-30, discussions/7978): envelope
// sessions ship ONLY the envelope + model — no vendor `messages`.
const mbody = (env: Record<string, unknown>) => ({ model: MODEL, stream: false, x_bili_env: env });
const entry = (id: string, role: "user" | "assistant", text: string) => ({ id, msg: { role, content: text } });

test("envelope e2e: create (first message only) → append → replay 400 → create fence 400", async () => {
    const dir = mkdtempSync(join(tmpdir(), "envelope-e2e-"));
    test.after(() => {
        _resetStoreForTest(); // close the index.db handle BEFORE rmSync — Windows cannot unlink an open sqlite file (EBUSY)
        rmSync(dir, { recursive: true, force: true });
        for (const key of ["XDG_STATE_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME", "XDG_CONFIG_HOME", "BILI_STORAGE_UNIFIED", "BILI_ROLLOUT_EGRESS_PLANE", "BILI_ROLLOUT_PLUGIN_ENVELOPE"]) delete process.env[key];
    });
    for (const key of ["XDG_STATE_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME", "XDG_CONFIG_HOME"]) process.env[key] = dir;
    process.env.BILI_STORAGE_UNIFIED = "full";
    process.env.BILI_ROLLOUT_EGRESS_PLANE = "1";
    process.env.BILI_ROLLOUT_PLUGIN_ENVELOPE = "1";
    const logs: string[] = [];
    setLogCapture((_lvl, m) => { logs.push(m); });
    let store: SessionStore | null = null;
    let srv: http.Server | null = null;
    let upstream: http.Server | null = null;
    try {
        setRegistryForTest({});
        store = new SessionStore({ dir: join(dir, "sessions"), enabled: true, debounceMs: 15 });
        _setStoreForTest(store);
        upstream = http.createServer((req, res) => {
            req.on("data", () => undefined);
            req.on("end", () => {
                res.writeHead(200, { "content-type": "application/json" });
                res.end(JSON.stringify({
                    id: "chatcmpl-test", object: "chat.completion", model: MODEL,
                    choices: [{ index: 0, message: { role: "assistant", content: "hi there" }, finish_reason: "stop" }],
                    usage: { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 },
                }));
            });
        });
        upstream.listen(0, "127.0.0.1");
        await listen(upstream);
        const llmUrl = `http://127.0.0.1:${(upstream.address() as { port: number }).port}`;
        const opts: ProxyOptions = {
            port: 0, host: "127.0.0.1", upstream: llmUrl,
            routes: { [llmUrl]: { models: { [MODEL]: { context: 400_000 } } } },
            modelContextLimit: 400_000, kernelConfig: defaultConfig(400_000),
            compress: { injectTool: false, injectNudge: false },
            promptCache: { routing: "auto" }, sessionHeader: "x-acp-session",
            log: true, debug: true, passthrough: false, autoUpdate: false,
            compat: { roles: {} }, streamErrorShape: "protocol", passthroughSource: null,
            autoRestartOnUpdate: false, updateTag: "latest", advisoryCheck: false, releaseNotesCheck: false,
            mitm: { enabled: false, domains: [] },
        };
        srv = await startServer(opts);
        await listen(srv);
        const base = `http://127.0.0.1:${(srv.address() as { port: number }).port}`;
        const SID = "conv-envelope-e2e";
        const post = async (body: Record<string, unknown>): Promise<{ status: number; header: (n: string) => string | null; body: string }> => {
            const resp = await fetch(`${base}/v1/chat/completions`, {
                method: "POST",
                headers: { "content-type": "application/json", "x-bili-plugin": "pi", "x-acp-session": SID },
                body: JSON.stringify(body),
                signal: AbortSignal.timeout(30_000),
            });
            const text = await resp.text();
            const h = new Map([...resp.headers].map(([k, v]) => [k.toLowerCase(), v]));
            return { status: resp.status, header: (n) => h.get(n) ?? null, body: text };
        };
        const settle = async (): Promise<void> => {
            const race = (p: Promise<unknown>, ms: number) => Promise.race([p, new Promise((r) => setTimeout(() => r(false), ms))]);
            assert.equal(await race(store!.afterNextFlush(SID), 10_000), true, "first flush landed");
            assert.equal(await race(store!.afterNextFlush(SID), 10_000), true, "second flush settled");
        };
        const dbPath = join(dir, "sessions", "index.db");
        type StateRow = { rid: number; msgid: string; direction: string; part_num: number | null; bytes: string };
        type CoreBytes = { id?: string; role?: string; contentType?: string; text?: string; wireIndex?: number; toolName?: string };
        const stateRows = (sid = SID): StateRow[] => {
            const db = new DatabaseSync(dbPath, { readOnly: true });
            try {
                return db.prepare("SELECT rid, msgid, direction, part_num, bytes FROM egress_state WHERE session_id = ? ORDER BY rid").all(sid) as StateRow[];
            } finally {
                db.close();
            }
        };
        const parseCore = (row: StateRow): CoreBytes => JSON.parse(row.bytes) as CoreBytes;
        // #8804: client request rows carry msgid "" and server-issued rid
        // identity; synthetic carriers (turn separators, fold summaries) keep
        // their own msgid and are not part of the client branch.
        const isBranchRow = (r: StateRow): boolean =>
            r.direction === "req" && r.msgid !== "egress-system" && !r.msgid.startsWith("acp_turn_sep_") && !r.msgid.startsWith("acp_summary_");
        const requestRows = (sid = SID): StateRow[] => stateRows(sid).filter(isBranchRow);
        // #8751 capture-at-generation: the upstream reply is recorded as a
        // direction "res" row; a later request's diff retires it. It is not
        // part of the client's request branch, so element alignment filters it.
        const residueRows = (sid = SID): StateRow[] => stateRows(sid).filter((r) => r.msgid !== "egress-system" && r.direction === "res");
        // #8804: no element id is stamped onto the rows — the server-issued
        // rid is the identity. Cores of one wire element (a split assistant)
        // share wireIndex; consecutive rows with equal wireIndex are one element.
        const elementGroups = (sid = SID): Array<{ wi: number; cores: Array<{ row: StateRow; core: CoreBytes }> }> => {
            const groups: Array<{ wi: number; cores: Array<{ row: StateRow; core: CoreBytes }> }> = [];
            for (const row of requestRows(sid)) {
                const core = parseCore(row);
                assert.equal(typeof core.wireIndex, "number", `request row rid ${row.rid} carries a wireIndex`);
                const wi = core.wireIndex as number;
                const last = groups[groups.length - 1];
                if (last !== undefined && last.wi === wi) last.cores.push({ row, core });
                else groups.push({ wi, cores: [{ row, core }] });
            }
            return groups;
        };
        const groupLabel = (g: { wi: number; cores: Array<{ row: StateRow; core: CoreBytes }> }): string => {
            if (g.cores.length === 1) {
                const c = g.cores[0]!.core;
                const text = stripLeadingAcpTag(c.text ?? "");
                if ((c.role === "user" || c.role === "assistant") && c.contentType === "text") return text;
                if (c.role === "tool" && c.contentType === "tool-result") return text;
                return `${c.role}:${c.contentType}:${c.toolName ?? ""}:${text}`;
            }
            const types = g.cores.map((x) => x.core.contentType);
            assert.deepEqual(types, ["reasoning", "text", "tool-call"], `split assistant cores are reasoning+text+tool-call (got ${JSON.stringify(types)})`);
            const text = stripLeadingAcpTag(g.cores.find((x) => x.core.contentType === "text")!.core.text ?? "");
            return `split:${text}`;
        };
        const stateElements = (sid = SID): string[] => elementGroups(sid).map(groupLabel);
        const assertServerIds = (sid = SID, label = ""): void => {
            const rows = stateRows(sid);
            for (const row of rows) {
                assert.ok(!row.msgid.startsWith("h_"), `${label}: no hash ids in msgid (got ${JSON.stringify(rows.map((r) => r.msgid))})`);
            }
            for (const row of requestRows(sid)) {
                const id = String(parseCore(row).id ?? "");
                assert.ok(!id.startsWith("h_"), `${label}: no hash ids in request bytes (rid ${row.rid} id ${id})`);
                // The stamped id is the rid the prospective diff minted; a
                // mid-conversation carrier inserted after the stamp (the
                // responses turn separator) can shift the final row number, so
                // assert the server-issued rN family rather than exact equality.
                assert.match(id, /^r\d+(?:#p\d+)?$/, `${label}: request row rid ${row.rid} carries a server-issued rid in bytes.id (got ${id})`);
            }
        };
        const maxFlowSeq = (): number => {
            const db = new DatabaseSync(dbPath, { readOnly: true });
            try {
                const r = db.prepare("SELECT COALESCE(MAX(op_seq), 0) AS m FROM egress_flow WHERE session_id = ?").get(SID) as { m: number };
                return r.m;
            } finally {
                db.close();
            }
        };
        const flowOpsSince = (seq: number): string[] => {
            const db = new DatabaseSync(dbPath, { readOnly: true });
            try {
                return (db.prepare("SELECT row_type FROM egress_flow WHERE session_id = ? AND op_seq > ? ORDER BY op_seq").all(SID, seq) as { row_type: string }[]).map((r) => r.row_type);
            } finally {
                db.close();
            }
        };


        // 1. CREATE — first turn of a stamped session.
        const r1 = await post(mbody({ v: 1, cmd: "create", entries: [entry("u1", "user", "hello")] }));
        assert.equal(r1.status, 200, `create turn must succeed (got ${r1.status}: ${r1.body.slice(0, 200)})`);
        const ack1 = r1.header("x-bili-ack");
        assert.match(ack1 ?? "", /^\d+$/, `create acks its record (got ${String(ack1)})`);
        assert.equal(r1.header("x-bili-env-fault"), null);
        await settle();
        assert.deepEqual(stateElements(), ["hello"], `create records the first branch element (got ${JSON.stringify(stateElements())})`);
        assertServerIds(SID, "create");
        assert.ok(logs.some((l) => l.includes(SID) && l.includes("envelope: create")), "the lane logged the envelope turn");

        // 2. APPEND — model response + new input. The anchor is an ID (the
        //    last-acked entry stays in the server's ledger — never re-sent,
        //    owner ruling 2026-11-30); entries = only the new tail.
        const r2 = await post(
            mbody({ v: 1, cmd: "append", anchorRid: Number(ack1), entries: [entry("a1", "assistant", "hi there"), entry("u2", "user", "again")] }),
        );
        assert.equal(r2.status, 200, `append turn must succeed (got ${r2.status}: ${r2.body.slice(0, 200)})`);
        await settle();
        const ack2 = r2.header("x-bili-ack");
        assert.match(ack2 ?? "", /^\d+$/, `append acks the grown branch (got ${String(ack2)})`);
        await settle();
        assert.deepEqual(stateElements(), ["hello", "hi there", "again"], `append records the three elements (got ${JSON.stringify(stateElements())})`);
        assertServerIds(SID, "append");

        // 3. STALE ANCHOR — the anchor id is not in the live ledger (a
        //    compaction/fork retired it, or the session half-reset): a hard
        //    400 re-anchor, no half-positioned tail.
        const r3 = await post(
            mbody({ v: 1, cmd: "append", anchorRid: 999_999, entries: [entry("u4", "user", "x")] }),
        );
        assert.equal(r3.status, 400, `a stale-anchor append must fail (got ${r3.status}: ${r3.body.slice(0, 200)})`);
        assert.equal(r3.header("x-bili-env-fault"), "envelope_reanchor");

        // 4. REPLAY — the same append twice (lost ack / retry). #8804 leaves
        //    server rows with msgid "" (identity is the rid), so the replay
        //    fence's client-id lookup no longer matches; the structural diff
        //    converges the repeated tail instead of double-applying it. The
        //    ack stays on the same boundary and no client request row is added
        //    (the turn's captured reply residue is recorded as usual).
        const rowsBeforeReplay = requestRows().map((r) => `${r.rid}:${r.direction}:${r.bytes}`);
        const ackBeforeReplay = r2.header("x-bili-ack");
        const r3b = await post(
            mbody({ v: 1, cmd: "append", anchorRid: Number(ack1), entries: [entry("a1", "assistant", "hi there"), entry("u2", "user", "again")] }),
        );
        assert.equal(r3b.status, 200, `a replayed append converges instead of double-applying (got ${r3b.status}: ${r3b.body.slice(0, 200)})`);
        assert.equal(r3b.header("x-bili-ack"), ackBeforeReplay, "the replay re-acks the same boundary");
        await settle();
        assert.deepEqual(requestRows().map((r) => `${r.rid}:${r.direction}:${r.bytes}`), rowsBeforeReplay, "the replay must not double-apply");
        assert.equal(residueRows().length, 1, `the replay leaves exactly one captured reply residue (got ${JSON.stringify(residueRows())})`);

        // 5. CREATE FENCE (owner ruling 2026-12-15 "封死") — create is the
        //    FIRST-MESSAGE bootstrap ONLY. The ledger already holds u1/a1/u2,
        //    so a full-branch create is a re-seed of a live conversation
        //    source: hard 400 envelope_create_not_first, ledger untouched
        //    (nothing recorded, no live row retired, no silent convergence).
        const rowsBeforeFence = stateRows().map((r) => `${r.rid}:${r.direction}:${r.bytes}`);
        const r4 = await post(
            mbody({ v: 1, cmd: "create", entries: [entry("u1", "user", "hello"), entry("a1", "assistant", "hi there"), entry("u2", "user", "again"), entry("u3", "user", "third")] }),
        );
        assert.equal(r4.status, 400, `a create on a non-empty ledger must fail (got ${r4.status}: ${r4.body.slice(0, 200)})`);
        assert.equal(r4.header("x-bili-env-fault"), "envelope_create_not_first");
        await settle();
        assert.deepEqual(stateRows().map((r) => `${r.rid}:${r.direction}:${r.bytes}`), rowsBeforeFence, "the fenced create must not change the ledger");
        assert.deepEqual(stateElements(), ["hello", "hi there", "again"], `the fenced create must not retire the live rows (got ${JSON.stringify(stateElements())})`);
        assertServerIds(SID, "create fence");

        // 5a. THE ONLY WAY FORWARD — a legitimate append carrying the new
        //     element. A diverged session has no create-recovery anymore
        //     (2026-12-15 ruling); the branch keeps growing through append.
        const r4a = await post(
            mbody({ v: 1, cmd: "append", anchorRid: Number(ack2), entries: [entry("u3", "user", "third")] }),
        );
        assert.equal(r4a.status, 200, `the follow-up append must succeed (got ${r4a.status}: ${r4a.body.slice(0, 200)})`);
        assert.match(r4a.header("x-bili-ack") ?? "", /^\d+$/);
        await settle();
        assert.deepEqual(stateElements(), ["hello", "hi there", "again", "third"], `ledger grows with the follow-up append (got ${JSON.stringify(stateElements())})`);
        assertServerIds(SID, "append u3");

        // 5d. BASE-ECHO FENCE (owner ruling 2026-12-16 m02371) — the client
        //     echoes the base it saved from the last response; a stale base
        //     (restart/fork) is a hard 400 envelope_base_mismatch, ledger
        //     untouched. The ledger ends at u3 here, so echoing a base one step
        //     behind diverges → 400. (The matching-base pass is covered by the
        //     unit test + every other append here carries no base = skip.)
        {
            const currentBase = Number(r4a.header("x-bili-ack") ?? "0");
            assert.ok(currentBase > 1, `sanity: the ledger advanced past rid 1 (got base ${currentBase})`);
            const beforeBaseMismatch = stateRows().map((r) => `${r.rid}:${r.direction}:${r.bytes}`);
            const r4d = await post(
                mbody({ v: 1, cmd: "append", anchorRid: currentBase, base: currentBase - 1, entries: [entry("u4", "user", "fourth")] }),
            );
            assert.equal(r4d.status, 400, `a stale echoed base must fail (got ${r4d.status}: ${r4d.body.slice(0, 200)})`);
            assert.equal(r4d.header("x-bili-env-fault"), "envelope_base_mismatch");
            await settle();
            assert.deepEqual(stateRows().map((r) => `${r.rid}:${r.direction}:${r.bytes}`), beforeBaseMismatch, "the base-mismatch 400 must record nothing");
            assert.deepEqual(stateElements(), ["hello", "hi there", "again", "third"], `the base-mismatch 400 must not add fourth (got ${JSON.stringify(stateElements())})`);
        }

        // 5b. WIRE EVIDENCE — egress_debug's ids plane tracked the envelope channel
        //     (discussions/7978): identity only (cmd + anchorId + entry count),
        //     never folded into the header JSON, plus the matching x-bili-ack.
        {
            const db = new DatabaseSync(dbPath, { readOnly: true });
            try {
                const rows = (db.prepare("SELECT ids FROM egress_debug WHERE session_id = ? ORDER BY id").all(SID) as { ids: string }[]).map((r) => JSON.parse(r.ids) as Record<string, unknown>);
                assert.ok(rows.length >= 3, `egress_debug recorded the forwarded envelope turns (got ${rows.length} rows)`); // the three 400 faults (stale-anchor, replay, create-fence) never forward, so no rows
                const creates = rows.filter((r) => (r["body.x_bili_env"] as Record<string, unknown> | undefined)?.["cmd"] === "create");
                const appends = rows.filter((r) => (r["body.x_bili_env"] as Record<string, unknown> | undefined)?.["cmd"] === "append");
                assert.ok(creates.length >= 1, `ids plane saw the bootstrap create (got ${creates.length})`); // the fenced create (step 5) 400s and never forwards, so exactly one survives
                assert.ok(appends.length >= 1, `ids plane saw the append envelopes (got ${appends.length})`);
                const firstCreate = creates[0]!["body.x_bili_env"] as Record<string, unknown>;
                assert.equal(firstCreate["entries"], 1, "create identity records the entry count");
                assert.ok(appends.every((r) => typeof (r["body.x_bili_env"] as Record<string, unknown>)["anchorRid"] === "number"), "append identity records the anchorRid");
                assert.ok(rows.some((r) => typeof r["resp.x-bili-ack"] === "string"), "the matching x-bili-ack fence is recorded");
            } finally {
                db.close();
            }
        }

        // 5c. MALFORMED — a miswired client (a system block shipped in the
        //     entries instead of x_bili_system) gets a hard 400 AND a
        //     server-log trace: the 400 body goes to the client only, so
        //     without the funnel warn a drifting client is unobservable
        //     from the log (gate #8117).
        const r3c = await post(
            mbody({ v: 1, cmd: "append", anchorRid: Number(r4a.header("x-bili-ack") ?? "0"), entries: [{ id: "bad1", msg: { role: "system", content: "s" } }] }),
        );
        assert.equal(r3c.status, 400, `a malformed envelope must fail (got ${r3c.status}: ${r3c.body.slice(0, 200)})`);
        assert.equal(r3c.header("x-bili-env-fault"), "envelope_malformed");
        assert.ok(logs.some((l) => l.includes(SID) && l.includes("envelope_malformed")), "the malformed 400 is logged server-side");

        // 6. AGENTIC TURN (v5) — one assistant element carrying reasoning +
        //    text + tool_calls splits into THREE core rows under one ELEMENT
        //    id (siblings #pN, the same scheme the pinned lanes use). The
        //    per-request asserts (owner 2026-11-30): the ledger's element
        //    list must equal the client's branch ids EXACTLY, one-not-more
        //    one-not-less, right after THIS request — not just at the end.
        //    (ids are session-unique, never re-issued — the branch only grows)
        const seqBefore = maxFlowSeq();
        const r6 = await post(
            mbody({
                v: 1,
                cmd: "append",
                anchorRid: Number(r4a.header("x-bili-ack") ?? "0"),
                entries: [
                    {
                        id: "a4",
                        msg: {
                            role: "assistant",
                            content: "I'll read it.",
                            reasoning_content: "thinking...",
                            tool_calls: [{ id: "call_1", type: "function", function: { name: "read", arguments: "{\"path\":\"x\"}" } }],
                        },
                    },
                    { id: "t1", msg: { role: "tool", tool_call_id: "call_1", content: "file body" } },
                    { id: "u4", msg: { role: "user", content: "again" } },
                    { id: "a5", msg: { role: "assistant", content: "done" } },
                ],
            }),
        );
        assert.equal(r6.status, 200, `the agentic append must succeed (got ${r6.status}: ${r6.body.slice(0, 200)})`);
        assert.match(r6.header("x-bili-ack") ?? "", /^\d+$/, "the ack carries the base rid (element granularity is pinned by the stateElements assertion below)");
        await settle();
        assert.equal(residueRows().length, 1, `exactly one captured-reply residue after the turn (got ${JSON.stringify(residueRows())})`);
        assert.deepEqual(
            stateElements(),
            ["hello", "hi there", "again", "third", "split:I'll read it.", "file body", "again", "done"],
            `per-request exact alignment: ledger elements === client branch (got ${JSON.stringify(stateElements())})`,
        );
        const splitA4 = elementGroups().find((g) => groupLabel(g) === "split:I'll read it.");
        assert.ok(splitA4 !== undefined, `the split element is present (got ${JSON.stringify(stateElements())})`);
        assert.equal(splitA4.cores.length, 3, `the split element has three core rows (got ${splitA4.cores.length})`);
        assert.deepEqual(splitA4.cores.map((x) => x.core.contentType), ["reasoning", "text", "tool-call"], "split cores stay reasoning+text+tool-call");
        assert.equal(splitA4.cores[2]!.core.toolName, "read", "the tool-call core carries its tool name");
        assert.equal(new Set(splitA4.cores.map((x) => x.row.rid)).size, 3, "each split core has its own server rid");
        const ops6 = flowOpsSince(seqBefore);
        assert.ok(ops6.length > 0, "the append recorded ops");
        // #8751: the turn's diff also RETIRES the previous turn's captured-
        // reply residue (absent from this turn's client view → one D). Zero
        // U stays inviolate — accepted bytes are frozen.
        assert.ok(!ops6.includes("U"), `an append never UPDATEs — zero U ops (got ${JSON.stringify(ops6)})`);
        assert.equal(ops6.filter((op) => op === "D").length, 1, `the one D retires the previous captured reply (got ${JSON.stringify(ops6)})`);
        assertServerIds(SID, "agentic append");

        // 6b. PER-REQUEST ALIGNMENT ON A FOLLOW-UP APPEND — the contract is
        //     "after every request", not only at the end.
        const seqBefore2 = maxFlowSeq();
        const r6b = await post(
            mbody({ v: 1, cmd: "append", anchorRid: Number(r6.header("x-bili-ack") ?? "0"), entries: [{ id: "u6", msg: { role: "user", content: "and again" } }] }),
        );
        assert.equal(r6b.status, 200, `the follow-up append must succeed (got ${r6b.status}: ${r6b.body.slice(0, 200)})`);
        await settle();
        assert.deepEqual(stateElements(), ["hello", "hi there", "again", "third", "split:I'll read it.", "file body", "again", "done", "and again"], `alignment holds after every request (got ${JSON.stringify(stateElements())})`);
        const ops6b = flowOpsSince(seqBefore2);
        assert.ok(!ops6b.includes("U"), "still zero U ops on append");
        assert.equal(ops6b.filter((op) => op === "D").length, 1, "the one D retires the previous captured reply");

        // 6c. CONSECUTIVE-ASSISTANT RUN IN THE LEDGER — a plain assistant
        //     reply immediately followed by the agentic tool-call assistant
        //     (the real toolExchange shape: the model answers, then the
        //     host records the tool turn). coreToOpenai merges the run into
        //     ONE wire message when it rebuilds the ledger prefix, so the
        //     next append's strict tail check must count the WIRE prefix,
        //     not the ledger-core groups (regression: the 7983 gate's E1
        //     turned 400-create from this exact shape onward).
        const seqBefore3 = maxFlowSeq();
        const r6c = await post(
            mbody({
                v: 1,
                cmd: "append",
                anchorRid: Number(r6b.header("x-bili-ack") ?? "0"),
                entries: [
                    { id: "a7", msg: { role: "assistant", content: "logged" } },
                    {
                        id: "a8",
                        msg: {
                            role: "assistant",
                            content: "Chunk 3 logged.",
                            reasoning_content: "indexing",
                            tool_calls: [{ id: "call_2", type: "function", function: { name: "log_chunk", arguments: "{\"n\":3}" } }],
                        },
                    },
                    { id: "t2", msg: { role: "tool", tool_call_id: "call_2", content: "chunk 3 indexed" } },
                    { id: "u7", msg: { role: "user", content: "next chunk" } },
                ],
            }),
        );
        assert.equal(r6c.status, 200, `the run-building append must succeed (got ${r6c.status}: ${r6c.body.slice(0, 200)})`);
        assert.match(r6c.header("x-bili-ack") ?? "", /^\d+$/, "the ack carries the base rid");
        await settle();
        assert.deepEqual(
            stateElements(),
            ["hello", "hi there", "again", "third", "split:I'll read it.", "file body", "again", "done", "and again", "logged", "split:Chunk 3 logged.", "chunk 3 indexed", "next chunk"],
            `alignment holds across the consecutive-assistant run (got ${JSON.stringify(stateElements())})`,
        );
        const splitA8 = elementGroups().find((g) => groupLabel(g) === "split:Chunk 3 logged.");
        assert.ok(splitA8 !== undefined, `the split element is present (got ${JSON.stringify(stateElements())})`);
        assert.equal(splitA8.cores.length, 3, `the split element kept its three core rows (got ${splitA8.cores.length})`);
        assert.deepEqual(splitA8.cores.map((x) => x.core.contentType), ["reasoning", "text", "tool-call"], "split cores stay reasoning+text+tool-call");
        assert.equal(splitA8.cores[2]!.core.toolName, "log_chunk", "the tool-call core carries its tool name");

        // 6d. THE REGRESSION ITSELF — append with a ledger prefix that
        //     contains the a7+a8 assistant run: the spliced prefix is one
        //     wire message shorter than its element count, so the tail
        //     check must not reject it. Pre-fix this was a 400
        //     envelope_malformed ("1 entr(y/ies) != 0 tail element(s)")
        //     and every later turn degraded to a full re-create.
        const seqBefore4 = maxFlowSeq();
        const r6d = await post(
            mbody({ v: 1, cmd: "append", anchorRid: Number(r6c.header("x-bili-ack") ?? "0"), entries: [{ id: "u8", msg: { role: "user", content: "and one more" } }] }),
        );
        assert.equal(r6d.status, 200, `append across a merged assistant run must NOT 400 (got ${r6d.status}: ${r6d.body.slice(0, 200)})`);
        assert.match(r6d.header("x-bili-ack") ?? "", /^\d+$/);
        await settle();
        assert.deepEqual(
            stateElements(),
            ["hello", "hi there", "again", "third", "split:I'll read it.", "file body", "again", "done", "and again", "logged", "split:Chunk 3 logged.", "chunk 3 indexed", "next chunk", "and one more"],
            `alignment holds after the merged-run append (got ${JSON.stringify(stateElements())})`,
        );
        const ops6d = flowOpsSince(seqBefore4);
        assert.ok(!ops6d.includes("U"), `no in-place drift across the merged run (got ${JSON.stringify(ops6d)})`);
        assert.equal(ops6d.filter((op) => op === "D").length, 1, "the one D retires the previous captured reply");
        assertServerIds(SID, "merged-run append");

        // 7. 4-LANE ACCEPT — x_bili_env is honored on EVERY host wire (openai,
        //    anthropic, responses): the lane is a render surface and the
        //    ledger is one (the pre-4-lane "OpenAI lane" 400 was the wrong-
        //    lane drift mode — gone). An append from another lane of the same
        //    session must 200 + ack exactly like the openai lane.
        let laneAnchor = Number(r6d.header("x-bili-ack") ?? "0");
        for (const [path, zid] of [["/v1/messages", "z1"], ["/v1/responses", "z2"]] as const) {
            const resp = await fetch(`${base}${path}`, {
                method: "POST",
                headers: { "content-type": "application/json", "x-bili-plugin": "pi", "x-acp-session": SID },
                body: JSON.stringify(mbody({ v: 1, cmd: "append", anchorRid: laneAnchor, entries: [{ id: zid, msg: { role: "user", content: "x" } }] })),
                signal: AbortSignal.timeout(30_000),
            });
            const text = await resp.text();
            assert.equal(resp.status, 200, `x_bili_env on ${path} must be accepted by that lane (got ${resp.status}: ${text.slice(0, 200)})`);
            assert.equal(resp.headers.get("x-bili-env-fault"), null, `an accepted lane carries no fault (got ${resp.headers.get("x-bili-env-fault")})`);
            const ack = resp.headers.get("x-bili-ack");
            assert.match(ack ?? "", /^\d+$/, `the lane acks its envelope turn (got ${String(ack)})`);
            laneAnchor = Number(ack);
            await settle();
        }
        assert.deepEqual(
            stateElements(),
            ["hello", "hi there", "again", "third", "split:I'll read it.", "file body", "again", "done", "and again", "logged", "split:Chunk 3 logged.", "chunk 3 indexed", "next chunk", "and one more", "x", "x"],
            `alignment holds after the 4-lane appends (got ${JSON.stringify(stateElements())})`,
        );
        assertServerIds(SID, "4-lane appends");

        // 7b. 4-LANE FENCE — a create on the now-non-empty session is refused
        //     with envelope_create_not_first on EVERY lane, not just openai
        //     (step 5 above). The fence is one shared check
        //     (checkCreateNotFirst, wired into all four prepare lanes); this
        //     pins that the anthropic/responses envelope paths actually reach
        //     it — a host that drifted into "create whenever" on those lanes
        //     hits the same wall. (The google lane shares the identical check
        //     but has no e2e harness here — its generateContent wire format is
        //     a follow-up; the openai/anthropic/responses legs prove the shared
        //     fence fires per-lane.)
        for (const [path, cid] of [["/v1/messages", "fz1"], ["/v1/responses", "fz2"]] as const) {
            const resp = await fetch(`${base}${path}`, {
                method: "POST",
                headers: { "content-type": "application/json", "x-bili-plugin": "pi", "x-acp-session": SID },
                body: JSON.stringify(mbody({ v: 1, cmd: "create", entries: [{ id: cid, msg: { role: "user", content: "x" } }] })),
                signal: AbortSignal.timeout(30_000),
            });
            const text = await resp.text();
            assert.equal(resp.status, 400, `a create on a non-empty ledger must 400 on ${path} (got ${resp.status}: ${text.slice(0, 200)})`);
            assert.equal(resp.headers.get("x-bili-env-fault"), "envelope_create_not_first", `the create fence fires on ${path} (got ${resp.headers.get("x-bili-env-fault")})`);
        }

        // 8. MALFORMED — P1: a bad envelope is a 400 fault, never a degrade.
        const r5 = await post(mbody({ v: 1, cmd: "create", entries: [{ msg: { role: "user", content: "x" } }] }));
        assert.equal(r5.status, 400);
        assert.equal(r5.header("x-bili-env-fault"), "envelope_malformed");

        // 9. VERSION SKEW — a v4 core-shaped entry ({text}, no `content`) is
        //    a 400 malformed: the envelope client stays on the protocol
        //    (no-fallback design) and retries loudly — the stuck-400 is
        //    visible in its lastError, never hidden behind a legacy lane.
        const r9 = await post(mbody({ v: 1, cmd: "create", entries: [{ id: "s1", msg: { role: "user", text: "hi", contentType: "text" } }] }));
        assert.equal(r9.status, 400, `a core-shaped entry must 400 (got ${r9.status}: ${r9.body.slice(0, 200)})`);
        assert.equal(r9.header("x-bili-env-fault"), "envelope_malformed");

        // 10. #8753 — THE RESTART HANDSHAKE on a fresh sid (the one-shot
        //     process restart is the exact failure this removes): a client
        //     with NO ack sends its whole branch as cmd "base" and the server
        //     resolves the continuation point in the SAME request — and the
        //     base it resolves against is the SERVER-STORED one
        //     (sessions.egress_base_rid, written on every ack), not a
        //     client-side file. Steps: bootstrap the sid, advance it with a
        //     normal append, then simulate the restart.
        {
            const SID2 = "conv-envelope-e2e-restart";
            const post2 = async (env: Record<string, unknown>): Promise<{ status: number; header: (n: string) => string | null }> => {
                const resp = await fetch(`${base}/v1/chat/completions`, {
                    method: "POST",
                    headers: { "content-type": "application/json", "x-bili-plugin": "pi", "x-acp-session": SID2 },
                    body: JSON.stringify(mbody(env)),
                    signal: AbortSignal.timeout(30_000),
                });
                await resp.text();
                const h = new Map([...resp.headers].map(([k, v]) => [k.toLowerCase(), v]));
                return { status: resp.status, header: (n) => h.get(n) ?? null };
            };
            const elements2 = (): string[] => stateElements(SID2);
            const storedBase2 = (): number | null => {
                const db = new DatabaseSync(dbPath, { readOnly: true });
                try {
                    const r = db.prepare("SELECT egress_base_rid FROM sessions WHERE session_id = ?").get(SID2) as { egress_base_rid: number | null } | undefined;
                    return r?.egress_base_rid ?? null;
                } finally { db.close(); }
            };

            // 10a. PROCESS 1, turn 1 — a fresh session bootstraps through the
            //      handshake too: the empty ledger resolves "base" into the
            //      session's create (the client never mints a create itself).
            const r10a = await post2({ v: 1, cmd: "base", entries: [entry("r1", "user", "hello")] });
            assert.equal(r10a.status, 200, `the bootstrap handshake must 200 (got ${r10a.status})`);
            assert.match(r10a.header("x-bili-ack") ?? "", /^\d+$/, "the resolved create acks");
            await settle();
            assert.deepEqual(elements2(), ["hello"], "the resolved create recorded the branch");
            const baseAfter1 = Number(r10a.header("x-bili-ack") ?? "0");
            assert.ok(baseAfter1 > 0, "the ack carries the base rid");
            assert.equal(storedBase2(), baseAfter1, "①: the ack PERSISTED the base on sessions.egress_base_rid");

            // 10b. PROCESS 1, turn 2 — a normal append advances the ledger and
            //      the stored base.
            const r10b = await post2({ v: 1, cmd: "append", anchorRid: Number(r10a.header("x-bili-ack") ?? "0"), entries: [entry("a1", "assistant", "hi there")] });
            assert.equal(r10b.status, 200, `the append must 200 (got ${r10b.status})`);
            await settle();
            assert.deepEqual(elements2(), ["hello", "hi there"], "the append recorded its tail");
            assertServerIds(SID2, "restart append");
            const baseAfter2 = Number(r10b.header("x-bili-ack") ?? "0");
            assert.ok(baseAfter2 > baseAfter1, "the stored base advanced with the ack");
            assert.equal(storedBase2(), baseAfter2, "①: every ack re-persists the base");

            // 10c. PROCESS 2 (the restart) — a FRESH client state (no ack, no
            //      host file) re-sends its whole branch + the new element as
            //      "base": the server finds the stored base, verifies the
            //      branch starts with the recorded prefix and appends the
            //      remainder. THIS is the restart survival — pre-#8753 this
            //      process could only mint a create, which the 2026-12-15
            //      fence rejects on a live ledger (session spent).
            const r10c = await post2({ v: 1, cmd: "base", entries: [entry("r1", "user", "hello"), entry("a1", "assistant", "hi there"), entry("u2", "user", "again")] });
            assert.equal(r10c.status, 200, `the restart handshake must resolve, not fence (got ${r10c.status})`);
            assert.match(r10c.header("x-bili-ack") ?? "", /^\d+$/, "the resolved append acks the boundary");
            await settle();
            assert.deepEqual(elements2(), ["hello", "hi there", "again"], "③: the restart appended exactly the remainder past the stored base");
            assert.equal(storedBase2(), Number(r10c.header("x-bili-ack") ?? "0"), "the resolved ack advanced the stored base");

            // 10d. ACK-LOSS IDEMPOTENCE — the restart client retries with the
            //      WHOLE branch already recorded (it never saw the ack): the
            //      handshake resolves to an EMPTY-TAIL append — the replay
            //      fence's empty-tail exemption lets it re-ack the same
            //      boundary, the ledger does not move.
            const r10d = await post2({ v: 1, cmd: "base", entries: [entry("r1", "user", "hello"), entry("a1", "assistant", "hi there"), entry("u2", "user", "again")] });
            assert.equal(r10d.status, 200, `the idempotent retry must 200 (got ${r10d.status})`);
            assert.equal(r10d.header("x-bili-ack"), r10c.header("x-bili-ack"), "the retry re-acks the SAME boundary");
            await settle();
            assert.deepEqual(elements2(), ["hello", "hi there", "again"], "the idempotent retry recorded nothing new");

            // 10e. FORK/STALE DIVERGENCE — a client whose branch has fewer
            //      id-runs than the recorded prefix (a forked/compacted
            //      history) is fenced hard: 400 envelope_base_mismatch, the
            //      ledger untouched (never silently re-converged). #8804:
            //      server-issued rows carry msgid "", so a same-shape branch
            //      differing only in client ids is indistinguishable; the
            //      fence enforces the run shape/count against the prefix.
            const r10e = await post2({ v: 1, cmd: "base", entries: [entry("r1", "user", "hello"), entry("u3", "user", "x")] });
            assert.equal(r10e.status, 400, `a diverged handshake must 400 (got ${r10e.status})`);
            assert.equal(r10e.header("x-bili-env-fault"), "envelope_base_mismatch");
            await settle();
            assert.deepEqual(elements2(), ["hello", "hi there", "again"], "the diverged handshake recorded nothing");
        }
    } finally {
        const closeQuiet = async (s: http.Server): Promise<void> => {
            s.closeAllConnections?.();
            await Promise.race([s.close(() => undefined), new Promise((r) => setTimeout(r, 2_000))]);
        };
        if (srv) await closeQuiet(srv);
        if (upstream) await closeQuiet(upstream);
    }
});

