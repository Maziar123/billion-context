// #3000: an async-compress outcome is queued on the pending-retrieval carrier and must ride
// the NEXT plugin-lane forward exactly once — including with CCR off, its default. Before the
// fix the CCR-off request stamp dropped the carrier and the prepare attached nothing, so the
// model never read the outcome line.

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

test("#3000 e2e: a queued outcome rides the next CCR-off plugin forward once, then never again", async () => {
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
    const conv = "async-outcome-3000";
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
        assert.equal(forwards[1]!.split("receipt-marker-3000").length - 1, 1, "the outcome rides the next forward exactly once");
        assert.equal((session.pendingRetrievals ?? []).length, 0, "a delivered outcome leaves the carrier");
        await post([...turn2, { role: "assistant", content: [{ type: "text", text: "done" }] }, { role: "user", content: "next" }]);
        assert.ok(!forwards[2]!.includes("receipt-marker-3000"), "never delivered twice");
    } finally {
        proxy.close();
        upstream.close();
    }
});
