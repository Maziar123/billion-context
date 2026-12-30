// #3000: an async-compress outcome is queued on the pending-retrieval carrier and must ride
// the NEXT plugin-lane forward exactly once — including with CCR off, its default. Before the
// fix the CCR-off request stamp dropped the carrier and the prepare attached nothing, so the
// model never read the outcome line.
//
// What later turns carry depends on the egress plane. Off: the line is ephemeral and is gone on
// the following turn. On: the record leg books it in the ledger like any other message, so later
// turns replay that one row in place — it is history then, not a second delivery.

import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { once } from "node:events";

process.env.NODE_ENV = "test";
process.env.BILI_PERSIST = "0";

import { defaultConfig } from "acp-kernel";
import { startServer } from "../src/server.ts";
import type { ProxyOptions } from "../src/config.ts";
import { SessionStore, _setStoreForTest } from "../src/persist.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import { listSessions } from "../src/session.ts";

const MODEL = "test-model";
const OUTCOME = "[Async compress actest01: applied 1/1 range(s). receipt-marker-3000]";

function okAnthropic(): string {
    return JSON.stringify({
        id: "msg_1", type: "message", role: "assistant", model: MODEL,
        content: [{ type: "text", text: "ok" }], stop_reason: "end_turn",
        usage: { input_tokens: 10, output_tokens: 3 },
    });
}

/** The text parts of one forwarded request, in wire order. */
function wireTexts(forward: string): string[] {
    const { messages } = JSON.parse(forward) as { messages: { content: { text: string }[] }[] };
    return messages.flatMap((message) => message.content.map((part) => part.text));
}

/** Queue one outcome after the first turn, then forward three more turns; `copies` counts the
 *  outcome line in each forwarded request. */
async function forwardFourTurns(egressPlane: "0" | "1"): Promise<{ forwards: string[]; copies: number[] }> {
    const planeBefore = process.env.BILI_ROLLOUT_EGRESS_PLANE;
    process.env.BILI_ROLLOUT_EGRESS_PLANE = egressPlane;
    const forwards: string[] = [];
    const upstream = http.createServer((req, res) => {
        let body = "";
        req.on("data", (chunk) => (body += chunk));
        req.on("end", () => {
            forwards.push(body);
            res.writeHead(200, { "content-type": "application/json" });
            res.end(okAnthropic());
        });
    });
    upstream.listen(0, "127.0.0.1");
    await once(upstream, "listening");
    const upstreamPort = (upstream.address() as { port: number }).port;
    _setStoreForTest(new SessionStore({ enabled: false }));
    setRegistryForTest({});
    const proxy = await startServer({
        port: 0, host: "127.0.0.1", upstream: "http://127.0.0.1", routes: {},
        modelContextLimit: 200_000, kernelConfig: defaultConfig(200_000),
        compress: { injectTool: true, injectNudge: false },
        promptCache: { routing: "auto" }, sessionHeader: "x-acp-session", log: false, debug: false,
        passthrough: false, autoUpdate: false, compat: { roles: {} }, streamErrorShape: "protocol",
        passthroughSource: null, autoRestartOnUpdate: false, updateTag: "latest", advisoryCheck: false,
        releaseNotesCheck: false, mitm: { enabled: false, domains: [] },
    } as ProxyOptions);
    await once(proxy, "listening");
    const proxyPort = (proxy.address() as { port: number }).port;
    const conv = `async-outcome-3000-plane-${egressPlane}`;
    const post = async (messages: unknown[]): Promise<void> => {
        const res = await fetch(`http://127.0.0.1:${proxyPort}/bili/http://127.0.0.1:${upstreamPort}/v1/messages`, {
            method: "POST",
            headers: { "content-type": "application/json", "x-bili-plugin": "test-agent", "x-acp-session": conv },
            body: JSON.stringify({ model: MODEL, max_tokens: 64_000, messages }),
        });
        assert.equal(res.status, 200, await res.text());
    };
    try {
        const turn1 = [{ role: "user", content: "start the job" }];
        await post(turn1);
        const session = listSessions().find((s) => s.id === conv);
        assert.ok(session, "plugin session exists");
        const id = "async_compress_actest01";
        (session.pendingRetrievals ??= []).push({ ref: id, tokens: 0, chars: OUTCOME.length, queuedAt: Date.now(), ccr: false,
            injection: { id, role: "user", contentType: "text", text: OUTCOME } });
        const turn2 = [...turn1, { role: "assistant", content: [{ type: "text", text: "working" }] }, { role: "user", content: "continue" }];
        await post(turn2);
        assert.equal((session.pendingRetrievals ?? []).length, 0, "a delivered outcome leaves the carrier");
        const turn3 = [...turn2, { role: "assistant", content: [{ type: "text", text: "done" }] }, { role: "user", content: "next" }];
        await post(turn3);
        await post([...turn3, { role: "assistant", content: [{ type: "text", text: "sure" }] }, { role: "user", content: "last" }]);
        return { forwards, copies: forwards.map((forward) => forward.split("receipt-marker-3000").length - 1) };
    } finally {
        proxy.close();
        upstream.close();
        if (planeBefore === undefined) delete process.env.BILI_ROLLOUT_EGRESS_PLANE;
        else process.env.BILI_ROLLOUT_EGRESS_PLANE = planeBefore;
    }
}

test("#3000 e2e: egress plane off — a queued outcome rides the next CCR-off plugin forward once, then never again", async () => {
    const { copies } = await forwardFourTurns("0");
    assert.deepEqual(copies, [0, 1, 0, 0]);
});

test("#3000 e2e: egress plane on — a delivered outcome stays one ledger row, replayed in place", async () => {
    const { forwards, copies } = await forwardFourTurns("1");
    assert.deepEqual(copies, [0, 1, 1, 1]);
    const delivered = wireTexts(forwards[1]!);
    for (const later of forwards.slice(2)) {
        assert.deepEqual(wireTexts(later).slice(0, delivered.length), delivered, "the turn that delivered the outcome is replayed unchanged");
    }
});
