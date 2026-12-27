// #3000: asynchronous compress on the plugin tool route. The compress call
// queues the external summary and returns at once; the fold commits later
// only while the queued span is unchanged, and the outcome reaches the model
// once through the pending-retrieval carrier. A local summary server holds
// its replies until the test releases them, so "while the summary runs" is
// deterministic. Nothing here touches a real provider or a fixed port.
import assert from "node:assert/strict";
import { afterEach, beforeEach, test } from "node:test";
import http from "node:http";
import { once } from "node:events";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { AddressInfo } from "node:net";
import { createCore, defaultConfig, type Config, type CoreMessage } from "acp-kernel";
import { _resetAsyncCompressForTest, reportLostAsyncJobs, settleAsyncJobsForPreflight } from "../src/async-compress.ts";
import { applyConfiguredCompression } from "../src/external-summary-compress.ts";
import { SummaryCredentialStore } from "../src/external-summary-credentials.ts";
import { parseCompressInput } from "../src/compress-tool.ts";
import { createSession, withSessionLock, type Session } from "../src/session.ts";
import { commitRetrievals, snapshotPendingRetrievals } from "../src/store.ts";
import { applyRanges, type AsyncCommitHost, type RewriteCtx } from "../src/stream.ts";
import { rmrf } from "./tmp-rm.ts";

process.env.NODE_ENV = "test";

const SUMMARY = "Historical work completed. Preserve src/example.ts:27, error E_TEST, the no-deploy constraint, and the unfinished testing task.";
const RAW = "Historical source src/example.ts:27 E_TEST; do not deploy; still add tests. ".repeat(90);
/** Placeholder target served by the local test server, never a real model. */
const SUMMARY_TARGET_NAME = "summary-primary";

interface Harness {
    ctx: RewriteCtx;
    session: Session;
    messages: CoreMessage[];
    /** Resolves after each host commit, in order. */
    commits: Promise<void>[];
    release: () => void;
    calls: () => number;
}

let root = "";
let previousConfig: string | undefined;
let previousAsync: string | undefined;
const servers: http.Server[] = [];

beforeEach(() => {
    _resetAsyncCompressForTest();
    root = mkdtempSync(join(tmpdir(), "bili-3000-"));
    previousConfig = process.env.BILI_CONFIG_FILE;
    previousAsync = process.env.BILI_COMPRESS_ASYNC;
    process.env.BILI_CONFIG_FILE = join(root, "config.json");
    delete process.env.BILI_COMPRESS_ASYNC;
});

afterEach(async () => {
    for (const server of servers.splice(0)) {
        server.closeAllConnections();
        await new Promise<void>((resolve) => server.close(() => resolve()));
    }
    if (previousConfig === undefined) delete process.env.BILI_CONFIG_FILE; else process.env.BILI_CONFIG_FILE = previousConfig;
    if (previousAsync === undefined) delete process.env.BILI_COMPRESS_ASYNC; else process.env.BILI_COMPRESS_ASYNC = previousAsync;
    rmrf(root);
});

/** A summary server that answers only after release(). */
async function summaryServer(): Promise<{ url: string; release: () => void; calls: () => number }> {
    const held: http.ServerResponse[] = [];
    let released = false;
    let count = 0;
    const answer = (res: http.ServerResponse): void => {
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify({ status: "completed", output_text: SUMMARY }));
    };
    const server = http.createServer((req, res) => {
        req.resume();
        req.on("end", () => {
            count += 1;
            if (released) answer(res); else held.push(res);
        });
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    servers.push(server);
    return {
        url: `http://127.0.0.1:${(server.address() as AddressInfo).port}/primary`,
        release: () => { released = true; for (const res of held.splice(0)) answer(res); },
        calls: () => count,
    };
}

async function harness(asyncSwitch: boolean | undefined): Promise<Harness> {
    const server = await summaryServer();
    new SummaryCredentialStore().set("primary", "test-primary-key");
    const core = createCore();
    const config = defaultConfig(400_000) as Config & { externalSummary?: unknown };
    config.externalSummary = {
        enabled: true,
        budget: { totalTimeoutMs: 10_000, targetTimeoutMs: 10_000, maxSummaryBytes: 10_000 },
        targets: [{ name: "primary", protocol: "responses", url: server.url, model: SUMMARY_TARGET_NAME, credentialRef: "secret:primary" }],
        ...(asyncSwitch === undefined ? {} : { async: asyncSwitch }),
    };
    config.preserveRecentMessages = 0;
    config.preserveRecentTokens = 0;
    config.compress.minCompressRange = 100;
    const session = createSession(`issue3000-${Math.random()}`);
    const messages: CoreMessage[] = [
        { id: "history-a", role: "assistant", contentType: "text", text: RAW },
        { id: "history-b", role: "user", contentType: "text", text: RAW },
        { id: "current-task", role: "user", contentType: "text", text: "Current task: finish tests without deployment." },
    ];
    session.state = core.processTurn({ messages, state: session.state, config, tokenCount: 10000, renderTags: "text-only" }).state;
    const commits: Promise<void>[] = [];
    let settle: (() => void) | undefined;
    const nextCommit = (): void => { commits.push(new Promise<void>((resolve) => { settle = resolve; })); };
    nextCommit();
    const host: AsyncCommitHost = async (commit) => {
        await withSessionLock(session, () => commit({ core, config, session, messages, log: () => {} }));
        const done = settle;
        nextCommit();
        done?.();
    };
    const ctx: RewriteCtx = { core, config, session, messages, log: () => {}, asyncCommit: host };
    return { ctx, session, messages, commits, release: server.release, calls: server.calls };
}

function rangeOf(session: Session, id: string): Record<string, unknown> {
    const ref = session.state.messageRefs.byRaw[id];
    return { content: [{ startId: ref, endId: ref }] };
}

function receipts(session: Session): string[] {
    return (session.pendingRetrievals ?? []).map((pending) => pending.injection?.text ?? "");
}

test("#3000: switch on — the call returns QUEUED before the summary, then the fold commits with one receipt", async () => {
    const h = await harness(true);
    const queued = await applyConfiguredCompression(rangeOf(h.session, "history-a"), h.ctx);
    assert.equal(queued.outcome, "queued", queued.text);
    assert.match(queued.text, /^\[Compression QUEUED: async compress ac/);
    assert.equal(h.session.state.blocks.filter((block) => block.active).length, 0, "nothing folded while generating");
    h.release();
    await h.commits[0];
    const active = h.session.state.blocks.filter((block) => block.active);
    assert.equal(active.length, 1, "the fold landed after the summary");
    assert.equal(active[0].summary.includes("src/example.ts:27"), true, "the external summary is the block text");
    assert.equal(receipts(h.session).length, 1);
    assert.match(receipts(h.session)[0], /^\[Async compress ac\S+: applied 1\/1 range\(s\)\./);
    assert.equal(h.session.metadata.asyncCompressJobs, undefined, "settled jobs leave no persisted marker");
    // The next request carries the outcome, then settles it once.
    const attached = snapshotPendingRetrievals(h.session);
    assert.equal(attached.length, 1, "the next request still carries the outcome");
    commitRetrievals(h.session, attached.map((pending) => pending.ref));
    assert.equal(receipts(h.session).length, 0, "delivered once, then gone");
});

test("#3000: a second call over a span a live job covers is refused with the job id (A4)", async () => {
    const h = await harness(true);
    const first = await applyConfiguredCompression(rangeOf(h.session, "history-a"), h.ctx);
    const jobId = /async compress (\S+),/.exec(first.text)?.[1];
    assert.ok(jobId, first.text);
    const second = await applyConfiguredCompression(rangeOf(h.session, "history-a"), h.ctx);
    assert.equal(second.outcome, "refused", second.text);
    assert.equal(second.reason, "async:pending");
    assert.ok(second.text.includes(jobId), second.text);
    h.release();
    await h.commits[0];
    assert.equal(h.calls(), 1, "no second summary was paid for");
    assert.equal(h.session.state.blocks.filter((block) => block.active).length, 1, "exactly one fold");
});

test("#3000/#8261: a range with no room to shrink is left out, and the summary still folds the range it was written for", async () => {
    const h = await harness(true);
    h.messages[0].text = RAW.slice(0, 90);
    h.ctx.config.compress.minSummaryLength = 120;
    const refs = h.session.state.messageRefs.byRaw;
    const queued = await applyConfiguredCompression({ content: ["history-a", "history-b"].map((id) => ({ startId: refs[id], endId: refs[id] })) }, h.ctx);
    assert.equal(queued.outcome, "queued", queued.text);
    assert.match(queued.text, /, 1 range\(s\)\./);
    h.release();
    await h.commits[0];
    const active = h.session.state.blocks.filter((block) => block.active);
    assert.deepEqual(active.map((block) => block.effectiveMessageIds), [["history-b"]]);
    assert.equal(h.calls(), 1, "no summary was paid for the range without room");
});

test("#3000: a range that left the conversation meanwhile is dropped, nothing folds (A2)", async () => {
    const h = await harness(true);
    await applyConfiguredCompression(rangeOf(h.session, "history-a"), h.ctx);
    h.messages.splice(0, 1); // native compaction / rewrite removed the span
    h.release();
    await h.commits[0];
    assert.equal(h.session.state.blocks.filter((block) => block.active).length, 0);
    assert.match(receipts(h.session)[0], /nothing folded\. Dropped 1: .*range left the conversation/);
});

test("#3000: a span folded by another path meanwhile is dropped, the newer fold stays (A2)", async () => {
    const h = await harness(true);
    await applyConfiguredCompression(rangeOf(h.session, "history-a"), h.ctx);
    const ref = h.session.state.messageRefs.byRaw["history-a"];
    const direct = applyRanges(parseCompressInput({ content: [{ startId: ref, endId: ref, summary: "z".repeat(120) }] }), h.ctx);
    assert.equal(direct.outcome, "applied", direct.text);
    h.release();
    await h.commits[0];
    const active = h.session.state.blocks.filter((block) => block.active);
    assert.equal(active.length, 1, "only the meanwhile fold");
    assert.equal(active[0].summary, "z".repeat(120));
    assert.match(receipts(h.session)[0], /range was folded, restored or rewritten meanwhile/);
});

test("#3000: preflight waits for a generating job and commits it first; the host commit then finds nothing (A5)", async () => {
    const h = await harness(true);
    await applyConfiguredCompression(rangeOf(h.session, "history-a"), h.ctx);
    const settling = withSessionLock(h.session, () => settleAsyncJobsForPreflight({ ...h.ctx, asyncCommit: undefined }));
    h.release();
    const created = await settling;
    assert.equal(created, 1, "preflight saw the async fold before judging the window");
    await h.commits[0];
    assert.equal(h.session.state.blocks.filter((block) => block.active).length, 1, "committed once");
    assert.equal(receipts(h.session).length, 1, "one receipt");
});

test("#3000: switch off — byte-identical synchronous path (A6)", async () => {
    for (const asyncSwitch of [undefined, false]) {
        const h = await harness(asyncSwitch);
        h.release();
        const result = await applyConfiguredCompression(rangeOf(h.session, "history-a"), h.ctx);
        assert.equal(result.outcome, "applied", result.text);
        assert.equal((h.session.pendingRetrievals ?? []).length, 0, "no async receipt");
    }
});

test("#3000: BILI_COMPRESS_ASYNC overrides the config key both ways", async () => {
    process.env.BILI_COMPRESS_ASYNC = "0";
    const off = await harness(true);
    off.release();
    assert.equal((await applyConfiguredCompression(rangeOf(off.session, "history-a"), off.ctx)).outcome, "applied");
    process.env.BILI_COMPRESS_ASYNC = "1";
    const on = await harness(undefined);
    assert.equal((await applyConfiguredCompression(rangeOf(on.session, "history-a"), on.ctx)).outcome, "queued");
    on.release();
    await on.commits[0];
});

test("#3000: a host without the commit seam stays synchronous even with the switch on", async () => {
    const h = await harness(true);
    h.release();
    const result = await applyConfiguredCompression(rangeOf(h.session, "history-a"), { ...h.ctx, asyncCommit: undefined });
    assert.equal(result.outcome, "applied", result.text);
});

test("#3000: a job recorded before a restart is reported lost once, nothing folds", () => {
    const session = createSession(`issue3000-lost-${Math.random()}`);
    session.metadata.asyncCompressJobs = [{ id: "acgone", createdAt: 1 }];
    reportLostAsyncJobs(session);
    reportLostAsyncJobs(session);
    assert.equal(receipts(session).length, 1);
    assert.match(receipts(session)[0], /^\[Async compress acgone: lost/);
    assert.equal(session.metadata.asyncCompressJobs, undefined);
});

test("#3000: a neighbour the recent zone released meanwhile stays visible; the summarized messages still fold", async () => {
    const h = await harness(true);
    h.ctx.config.preserveRecentMessages = 1; // current-task is the recent zone while the call is queued
    const refs = h.session.state.messageRefs.byRaw;
    await applyConfiguredCompression({ content: [{ startId: refs["history-a"], endId: refs["current-task"] }] }, h.ctx);
    h.messages.push({ id: "next-task", role: "user", contentType: "text", text: "Next task: write the report." });
    h.session.state = h.ctx.core.processTurn({ messages: h.messages, state: h.session.state, config: h.ctx.config, tokenCount: 10000, renderTags: "text-only" }).state;
    h.release();
    await h.commits[0];
    const active = h.session.state.blocks.filter((block) => block.active);
    assert.equal(active.length, 1, receipts(h.session)[0]);
    assert.deepEqual([...active[0].effectiveMessageIds].sort(), ["history-a", "history-b"], "nothing unsummarized folds");
});

/** Queue a range whose middle turn is protected, let the conversation move on, commit; returns the ids folded. */
async function foldAroundProtectedTurn(protectedAtCommit: string[]): Promise<string[]> {
    const h = await harness(true);
    h.ctx.config.protectedTools = ["todo"];
    const turn = (n: number, tool: string): CoreMessage[] => [
        { id: `think-${n}`, role: "assistant", contentType: "reasoning", text: `Plan step ${n}.` },
        { id: `call-${n}`, role: "assistant", contentType: "tool-call", toolName: tool, toolCallId: `t${n}`, text: "{}" },
        { id: `result-${n}`, role: "tool", contentType: "tool-result", toolName: tool, toolCallId: `t${n}`, text: RAW },
    ];
    h.messages.splice(1, 1, ...turn(1, "read"), ...turn(2, "todo"), ...turn(3, "read"), { id: "history-b", role: "user", contentType: "text", text: RAW });
    const refresh = (): void => {
        h.session.state = h.ctx.core.processTurn({ messages: h.messages, state: h.session.state, config: h.ctx.config, tokenCount: 10000, renderTags: "text-only" }).state;
    };
    refresh();
    const refs = h.session.state.messageRefs.byRaw;
    const queued = await applyConfiguredCompression({ content: [{ startId: refs["history-a"], endId: refs["result-3"] }] }, h.ctx);
    assert.equal(queued.outcome, "queued", queued.text);
    h.messages.push({ id: "next-task", role: "user", contentType: "text", text: "Next task: write the report." });
    refresh();
    h.ctx.config.protectedTools = protectedAtCommit;
    h.release();
    await h.commits[0];
    const active = h.session.state.blocks.filter((block) => block.active);
    assert.equal(active.length, 1, receipts(h.session)[0]);
    return [...active[0].effectiveMessageIds].sort();
}

test("#3000: a message the queued fold left out inside its range does not cut the fold short", async () => {
    assert.deepEqual(await foldAroundProtectedTurn(["todo"]), ["call-1", "call-3", "history-a", "result-1", "result-3", "think-1", "think-3"]);
});

test("#3000: a message left out inside the range stays visible when its protection ends before the commit", async () => {
    const folded = await foldAroundProtectedTurn([]);
    assert.ok(folded.includes("history-a"));
    assert.deepEqual(folded.filter((id) => id.endsWith("-2")), [], "nothing unsummarized folds");
});
