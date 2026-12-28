// Native compaction boundary identity/delivery/consumption across all four
// prepare transports: richer POST idempotency, private metadata strip, sticky
// stale-block archive, partial overlap retaining live originals.

import assert from "node:assert/strict";
import http from "node:http";
import { once } from "node:events";
import test from "node:test";

process.env.NODE_ENV = "test";
process.env.BILI_PERSIST = "0";

import { defaultConfig } from "acp-kernel";
import type { BiliMessage } from "acp-kernel/wire";
import { startServer } from "../src/server.ts";
import { SessionStore, _setStoreForTest } from "../src/persist.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import { listSessions, _resetSessionsForTest, preCompactionArchiveOf, type Session } from "../src/session.ts";
import { _resetPluginStateForTest } from "../src/plugin.ts";
import { encodeBoundaryHeader, NATIVE_BOUNDARY_BODY_FIELD, NATIVE_BOUNDARY_HEADER } from "../src/native-boundary.ts";
import { withoutArchivedCarriers } from "../src/server/core-pipeline.ts";

const WINDOW = 30_000;
const FOLD_SUMMARY = "MAIN-SUMMARY-SETUP-CONTEXT-FOLDED-BY-COMPRESSION-LONG-ENOUGH-FOR-KERNEL-MIN-LENGTH-CHECK";

type Msg = { role: "user" | "assistant"; text: string };

function seedMessages(): Msg[] {
    return Array.from({ length: 12 }, (_, i) => ({
        role: i % 2 === 0 ? "user" : "assistant",
        text: `message ${i} ${"x".repeat(2000)}`,
    }));
}

function findSession(conv: string): Session | undefined {
    return listSessions().find((s) => s.id === conv || s.meta.label === conv);
}

type ProtocolName = "openai" | "anthropic" | "google" | "responses";

function pluginHeaders(conv: string): Record<string, string> {
    return {
        "content-type": "application/json",
        "x-bili-plugin": "pi",
        "x-bili-plugin-conversation": conv,
        "x-bili-plugin-purpose": "conversation",
    };
}

function makeWireBody(protocol: ProtocolName, conv: string, messages: Msg[], extra: Record<string, unknown> = {}): Record<string, unknown> {
    const base: Record<string, unknown> =
        protocol === "openai" ? {
            model: "gpt-test", max_tokens: 1024, stream: false,
            messages: messages.map((m) => ({ role: m.role, content: m.text })),
        } : protocol === "anthropic" ? {
            model: "claude-test", max_tokens: 1024, stream: false,
            messages: messages.map((m) => ({ role: m.role, content: m.text })),
        } : protocol === "google" ? {
            contents: messages.map((m) => ({ role: m.role === "user" ? "user" : "model", parts: [{ text: m.text }] })),
            generationConfig: { maxOutputTokens: 1024 },
        } : {
            model: "gpt-resp", stream: false, session_id: conv,
            instructions: "You are the test coding agent.",
            input: messages.map((m) => ({ type: "message", role: m.role, content: m.text })),
        };
    return { ...base, ...extra };
}

function parseSse(_raw: string): void { /* non-stream responses are plain JSON */ }

function upstreamReply(protocol: ProtocolName, raw: string): Record<string, unknown> {
    if (raw.includes("TASK: The conversation segment below")) {
        return { id: "sum_1", object: "chat.completion", created: 1, model: "gpt-test", choices: [{ index: 0, message: { role: "assistant", content: "summary" }, finish_reason: "stop" }] };
    }
    if (protocol === "openai") {
        return { id: "chatcmpl-1", object: "chat.completion", created: 1, model: "gpt-test", choices: [{ index: 0, message: { role: "assistant", content: "ok" }, finish_reason: "stop" }], usage: { prompt_tokens: 100, completion_tokens: 5, total_tokens: 105 } };
    }
    if (protocol === "anthropic") {
        return { id: "msg_1", type: "message", role: "assistant", model: "claude-test", content: [{ type: "text", text: "ok" }], stop_reason: "end_turn", usage: { input_tokens: 100, output_tokens: 5 } };
    }
    if (protocol === "google") {
        return { candidates: [{ content: { role: "model", parts: [{ text: "ok" }] }, finishReason: "STOP" }], usageMetadata: { promptTokenCount: 100, candidatesTokenCount: 5, totalTokenCount: 105 } };
    }
    return { id: "resp_1", object: "response", status: "completed", output: [{ type: "message", id: "msg_1", role: "assistant", content: [{ type: "output_text", text: "ok" }] }], usage: { input_tokens: 100, output_tokens: 5, total_tokens: 105 } };
}

type UpstreamRequest = { path: string; headers: http.IncomingHttpHeaders; body: string };

async function startHarness(): Promise<{
    proxyBase: string;
    upstreamOrigin: string;
    requests: UpstreamRequest[];
    close: () => Promise<void>;
}> {
    _setStoreForTest(new SessionStore({ enabled: false }));
    setRegistryForTest({});
    _resetSessionsForTest();
    _resetPluginStateForTest();
    const requests: UpstreamRequest[] = [];
    const upstream = http.createServer((req, res) => {
        const chunks: Buffer[] = [];
        req.on("data", (c: Buffer) => chunks.push(c));
        req.on("end", () => {
            const raw = Buffer.concat(chunks).toString("utf8");
            const path = req.url ?? "";
            requests.push({ path, headers: req.headers, body: raw });
            const protocol: ProtocolName = path.includes("/v1/messages") ? "anthropic"
                : path.includes(":generateContent") ? "google"
                : path.includes("/v1/responses") ? "responses" : "openai";
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify(upstreamReply(protocol, raw)));
        });
    });
    upstream.listen(0, "127.0.0.1");
    await once(upstream, "listening");
    const upstreamPort = (upstream.address() as { port: number }).port;
    const upstreamOrigin = `http://127.0.0.1:${upstreamPort}`;
    const proxy = await startServer({
        port: 0,
        host: "127.0.0.1",
        upstream: "http://127.0.0.1",
        routes: {
            [upstreamOrigin]: {
                models: {
                    "gpt-test": { context: WINDOW },
                    "claude-test": { context: WINDOW },
                    "gemini-test": { context: WINDOW },
                    "gpt-resp": { context: WINDOW },
                },
            },
        },
        modelContextLimit: WINDOW,
        kernelConfig: defaultConfig(WINDOW, { preserveRecentMessages: 2, preserveRecentTokens: 2000, compress: { minCompressRange: 1000, maxSummaryLength: 20000, minSummaryLength: 50 } }),
        compress: { injectTool: true, injectNudge: true },
        promptCache: { routing: "auto" },
        sessionHeader: "x-acp-session",
        log: false,
        debug: false,
        passthrough: false,
        autoUpdate: false,
        compat: { roles: {} },
        streamErrorShape: "protocol",
        passthroughSource: null,
        autoRestartOnUpdate: false,
        updateTag: "latest",
        advisoryCheck: false,
        releaseNotesCheck: false,
        mitm: { enabled: false, domains: [] },
    });
    await once(proxy, "listening");
    const proxyPort = (proxy.address() as { port: number }).port;
    const proxyBase = `http://127.0.0.1:${proxyPort}`;
    return {
        proxyBase,
        upstreamOrigin,
        requests,
        close: async () => {
            proxy.close();
            proxy.closeIdleConnections?.();
            await once(proxy, "close");
            upstream.close();
            upstream.closeIdleConnections?.();
            await once(upstream, "close");
        },
    };
}

function wireUrl(h: Awaited<ReturnType<typeof startHarness>>, protocol: ProtocolName, model: string): string {
    const suffix = protocol === "openai" ? "/v1/chat/completions"
        : protocol === "anthropic" ? "/v1/messages"
        : protocol === "google" ? `/v1beta/models/${model}:generateContent`
        : "/v1/responses";
    return `${h.proxyBase}/bili/${h.upstreamOrigin}${suffix}`;
}

async function postJson(url: string, headers: Record<string, string>, body: unknown): Promise<{ status: number; json: Record<string, unknown> }> {
    const r = await fetch(url, { method: "POST", headers, body: JSON.stringify(body) });
    const text = await r.text();
    let json: Record<string, unknown> = {};
    try {
        json = JSON.parse(text) as Record<string, unknown>;
    } catch {
        parseSse(text);
    }
    return { status: r.status, json };
}

async function seedFold(h: Awaited<ReturnType<typeof startHarness>>, protocol: ProtocolName, conv: string, model: string): Promise<{ session: Session; blockId: string }> {
    const headers = pluginHeaders(conv);
    const url = wireUrl(h, protocol, model);
    const seed = await postJson(url, headers, makeWireBody(protocol, conv, seedMessages()));
    assert.equal(seed.status, 200, `${protocol}: seed request succeeds`);
    const tool = await postJson(`${h.proxyBase}/__bili/plugin/tool`, { "content-type": "application/json" }, {
        conversationId: conv,
        tool: "compress",
        args: { content: [{ startId: "m00001", endId: "m00007", topic: "folded head", summary: FOLD_SUMMARY }] },
    });
    assert.ok(tool.json.ok === true || typeof tool.json.result === "string", `${protocol}: plugin fold accepted`);
    const session = findSession(conv);
    assert.ok(session, `${protocol}: session bound`);
    const block = session!.state.blocks.find((b) => b.active);
    assert.ok(block, `${protocol}: active fold block exists`);
    return { session: session!, blockId: block!.blockId };
}

async function postCompact(h: Awaited<ReturnType<typeof startHarness>>, body: Record<string, unknown>): Promise<Record<string, unknown>> {
    const r = await postJson(`${h.proxyBase}/__bili/plugin/compact`, { "content-type": "application/json" }, body);
    assert.equal(r.status, 200, "compact endpoint answers 200");
    return r.json;
}

test("native boundary POST: accepted/duplicate/stale/idempotent acknowledgements", async () => {
    const h = await startHarness();
    const conv = "boundary-post";
    try {
        const { session } = await seedFold(h, "openai", conv, "gpt-test");
        const base = {
            conversationId: conv,
            firstKeptEntryId: "e9",
            method: "threshold",
            tokensBefore: 12000,
            tokensAfter: 3000,
        };
        const first = await postCompact(h, { ...base, compactionEntryId: "cx-1", previousBoundaryId: null, generation: 1 });
        assert.equal(first.status, "accepted");
        assert.equal((session.metadata.compactionBoundary as { pending?: boolean }).pending, true);

        const duplicate = await postCompact(h, { ...base, compactionEntryId: "cx-1", previousBoundaryId: null, generation: 1 });
        assert.equal(duplicate.status, "duplicate");
        assert.equal(duplicate.duplicate, true);
        assert.equal((session.metadata.compactionBoundary as { pending?: boolean }).pending, true, "duplicate keeps pending state");

        const second = await postCompact(h, { ...base, compactionEntryId: "cx-2", previousBoundaryId: "cx-1", generation: 2 });
        assert.equal(second.status, "accepted");
        assert.equal((session.metadata.compactionBoundary as { boundary?: { compactionEntryId?: string } }).boundary?.compactionEntryId, "cx-2");

        const stale = await postCompact(h, { ...base, compactionEntryId: "cx-1", previousBoundaryId: null, generation: 1 });
        assert.equal(stale.status, "stale");
        assert.equal(stale.stale, true);
        assert.equal((session.metadata.compactionBoundary as { boundary?: { compactionEntryId?: string } }).boundary?.compactionEntryId, "cx-2", "stale never overwrites the newer boundary");

        const turn = await postJson(wireUrl(h, "openai", "gpt-test"), pluginHeaders(conv), makeWireBody("openai", conv, seedMessages().slice(7)));
        assert.equal(turn.status, 200, "post-compaction turn succeeds");
        const consumed = findSession(conv)!;
        const boundary = consumed.metadata.compactionBoundary as { pending?: boolean; archivedBlocks?: string[]; seenBoundaryIds?: string[] };
        assert.equal(boundary.pending, false, "boundary consumed on next prepare");
        assert.ok((boundary.archivedBlocks ?? []).length >= 1, "stale block archived");
        assert.deepEqual(boundary.seenBoundaryIds, ["cx-1", "cx-2"]);

        const replayed = await postCompact(h, { ...base, compactionEntryId: "cx-2", previousBoundaryId: "cx-1", generation: 2 });
        assert.equal(replayed.status, "duplicate");
        assert.equal(replayed.duplicate, true);
        assert.equal((consumed.metadata.compactionBoundary as { pending?: boolean }).pending, false, "duplicate of a consumed boundary never re-pends it");
    } finally {
        await h.close();
    }
});

test("native boundary: all four prepare transports archive stale blocks, retain live originals and strip private metadata", async () => {
    const h = await startHarness();
    try {
        const protocols: Array<{ protocol: ProtocolName; model: string; delivery: "post" | "body" | "header" }> = [
            { protocol: "openai", model: "gpt-test", delivery: "post" },
            { protocol: "anthropic", model: "claude-test", delivery: "body" },
            { protocol: "google", model: "gemini-test", delivery: "header" },
            { protocol: "responses", model: "gpt-resp", delivery: "post" },
        ];
        for (const { protocol, model, delivery } of protocols) {
            const conv = `boundary-${protocol}`;
            const { session, blockId } = await seedFold(h, protocol, conv, model);
            const boundary = {
                sessionId: conv,
                compactionEntryId: `cx-${protocol}`,
                previousBoundaryId: null,
                firstKeptEntryId: "e9",
                method: "threshold",
                tokensBefore: 12000,
                tokensAfter: 3000,
                generation: 1,
            };
            const headers = pluginHeaders(conv);
            const extraBody: Record<string, unknown> = {};
            if (delivery === "post") {
                const ack = await postCompact(h, { conversationId: conv, ...boundary });
                assert.equal(ack.status, "accepted", `${protocol}: POST accepted`);
            } else if (delivery === "body") {
                extraBody[NATIVE_BOUNDARY_BODY_FIELD] = boundary;
            } else {
                headers[NATIVE_BOUNDARY_HEADER] = encodeBoundaryHeader(boundary);
            }
            const beforeCount = h.requests.length;
            const turn = await postJson(wireUrl(h, protocol, model), headers, makeWireBody(protocol, conv, seedMessages().slice(7), extraBody));
            assert.equal(turn.status, 200, `${protocol}: post-compaction turn succeeds`);
            const upstream = h.requests.slice(beforeCount).find((r) => !r.path.includes("TASK: The conversation segment below"));
            assert.ok(upstream, `${protocol}: upstream request captured`);

            const live = findSession(conv)!;
            const block = live.state.blocks.find((b) => b.blockId === blockId);
            assert.equal(block?.active, false, `${protocol}: stale block archived/deactivated`);
            assert.equal(block?.archivedByNativeCompaction, true, `${protocol}: archive is sticky`);
            assert.ok(preCompactionArchiveOf(live)[blockId], `${protocol}: block retained in pre-compaction archive`);
            const bmeta = live.metadata.compactionBoundary as { pending?: boolean; archivedBlocks?: string[]; boundary?: { compactionEntryId?: string } };
            assert.equal(bmeta.pending, false, `${protocol}: boundary consumed`);
            assert.ok((bmeta.archivedBlocks ?? []).includes(blockId), `${protocol}: archivedBlocks names the block`);
            assert.equal(bmeta.boundary?.compactionEntryId, `cx-${protocol}`, `${protocol}: boundary identity persisted`);

            assert.ok(!upstream!.body.includes(FOLD_SUMMARY), `${protocol}: stale summary not rendered over live history`);
            assert.ok(upstream!.body.includes("message 8 "), `${protocol}: live tail originals retained`);
            assert.ok(!upstream!.body.includes(NATIVE_BOUNDARY_BODY_FIELD), `${protocol}: private body metadata stripped before upstream`);
            assert.equal(upstream!.headers[NATIVE_BOUNDARY_HEADER], undefined, `${protocol}: private boundary header stripped before upstream`);
            assert.ok(session.id === live.id, `${protocol}: session identity retained`);
        }
    } finally {
        await h.close();
    }
});

type TextPart = { text?: string };

/** The reply shapes upstreamReply sends, one per protocol. */
type HarnessReply = {
    choices?: Array<{ message: { content: string } }>;
    content?: TextPart[];
    candidates?: Array<{ content: { parts: TextPart[] } }>;
    output?: Array<{ content: TextPart[] }>;
};

function replyText(json: Record<string, unknown>): string {
    const reply = json as HarnessReply;
    const parts = reply.content ?? reply.candidates?.[0]?.content.parts ?? reply.output?.[0]?.content ?? [];
    return reply.choices?.[0]?.message.content ?? parts.map((p) => p.text ?? "").join("");
}

test("native boundary: an archived summary stays off the wire on every later turn", async () => {
    const h = await startHarness();
    try {
        const protocols: Array<[ProtocolName, string]> = [["openai", "gpt-test"], ["anthropic", "claude-test"], ["google", "gemini-test"], ["responses", "gpt-resp"]];
        for (const [protocol, model] of protocols) {
            const conv = `boundary-later-${protocol}`;
            await seedFold(h, protocol, conv, model);
            await postCompact(h, { conversationId: conv, compactionEntryId: "cx-later", previousBoundaryId: null, firstKeptEntryId: "e8", method: "manual", tokensBefore: 12000, tokensAfter: 3000, generation: 1 });
            const history: Msg[] = [{ role: "user", text: "host compaction summary" }, ...seedMessages().slice(8), { role: "user", text: "question 1 after compaction" }];
            for (let turn = 1; turn <= 3; turn++) {
                const before = h.requests.length;
                const reply = await postJson(wireUrl(h, protocol, model), pluginHeaders(conv), makeWireBody(protocol, conv, history));
                assert.equal(reply.status, 200, `${protocol} turn ${turn}: succeeds`);
                const body = h.requests.slice(before).at(-1)!.body;
                assert.ok(!body.includes(FOLD_SUMMARY), `${protocol} turn ${turn}: archived summary stays off the wire`);
                assert.ok(body.includes(`question ${turn} after compaction`), `${protocol} turn ${turn}: the new question is sent`);
                assert.ok(body.includes("message 11 "), `${protocol} turn ${turn}: live originals are sent`);
                history.push({ role: "assistant", text: replyText(reply.json) }, { role: "user", text: `question ${turn + 1} after compaction` });
            }
        }
    } finally {
        await h.close();
    }
});

test("native boundary: dropping an archived summary moves the relay cut with it", () => {
    const session = { state: { blocks: [{ blockId: "b1", archivedByNativeCompaction: true }, { blockId: "b2" }] } } as unknown as Session;
    const view = ["r1", "acp_summary_b1", "acp_summary_b2", "r2", "r3"].map((id) => ({ id, role: "user", contentType: "text", text: id }) as BiliMessage);
    const relay = { reanchored: false, tailDelta: { mode: "continue" as const, tailFrom: 4 } };
    const kept = withoutArchivedCarriers(session, view, relay);
    assert.deepEqual(kept.map((m) => m.id), ["r1", "acp_summary_b2", "r2", "r3"], "only the archived summary is dropped");
    assert.deepEqual(kept.slice(relay.tailDelta.tailFrom).map((m) => m.id), ["r3"], "the cut still starts at the first new row");
});

test("native boundary: partial overlap archives stale summary and keeps live originals on the wire", async () => {
    const h = await startHarness();
    const conv = "boundary-partial";
    try {
        const { blockId } = await seedFold(h, "openai", conv, "gpt-test");
        await postCompact(h, { conversationId: conv, compactionEntryId: "cx-partial", firstKeptEntryId: "e5", method: "threshold", tokensBefore: 10000, tokensAfter: 4000 });
        const beforeCount = h.requests.length;
        const turn = await postJson(wireUrl(h, "openai", "gpt-test"), pluginHeaders(conv), makeWireBody("openai", conv, seedMessages().slice(4)));
        assert.equal(turn.status, 200, "partial compaction turn succeeds");
        const upstream = h.requests.slice(beforeCount).find((r) => !r.path.includes("TASK: The conversation segment below"));
        assert.ok(upstream, "upstream request captured");
        assert.ok(!upstream!.body.includes(FOLD_SUMMARY), "stale summary never renders over live remaining content");
        assert.ok(upstream!.body.includes("message 4 "), "live original at the overlap boundary retained");
        assert.ok(upstream!.body.includes("message 11 "), "live tail original retained");
        const session = findSession(conv)!;
        const block = session.state.blocks.find((b) => b.blockId === blockId);
        assert.equal(block?.active, false, "partial block deactivated");
        assert.equal(block?.archivedByNativeCompaction, true, "partial block sticky-archived");
        assert.match(preCompactionArchiveOf(session)[blockId]!.reason, /partial overlap/i);
        const bmeta = session.metadata.compactionBoundary as { partiallyReplacedBlocks?: string[] };
        assert.deepEqual(bmeta.partiallyReplacedBlocks, [blockId]);
    } finally {
        await h.close();
    }
});
