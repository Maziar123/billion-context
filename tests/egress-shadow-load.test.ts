/**
 * Regression test for patch/bili-egress-shadow-load (ec371300e):
 * in shadow mode, an egress-on session writes no JSON envelope, so a cold
 * loadSync() sees no envelope and must fall back to the unified view to
 * preserve identity metadata (egressAuthority, reportedWindow, lastModel).
 * A non-egress session with no JSON envelope must still return null.
 */
process.env.BILI_PERSIST_ZSTD = "0";
process.env.BILI_STORAGE_UNIFIED = "shadow";
process.env.BILI_ROLLOUT_EGRESS_PLANE = "1";

import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInitialState } from "acp-kernel";
import { SessionStore } from "../src/persist.ts";
import { planEgressTurn } from "../src/server/egress-turn-planner.ts";
import { recordEgressTurn } from "../src/storage/egress-record.ts";
import type { Session } from "../src/session.ts";
import { rmrf } from "./tmp-rm.ts";

function makeSession(id: string, metadata: Record<string, unknown>): Session {
    return {
        id,
        meta: { protocol: "openai" },
        stats: {
            requests: 1,
            tokensSaved: 0,
            inputTokens: 0,
            cachedTokens: 0,
            outputTokens: 0,
            cacheSamples: 0,
            lastInputTokens: 0,
            compressCreditTokens: 0,
            contextTokens: 0,
        },
        metadata,
        state: createInitialState(),
        createdAt: Date.now(),
        lastSeen: Date.now(),
        blockContents: new Map(),
        inFlight: 0,
        persisted: false,
    };
}

test("shadow mode loads an egress-on session from unified store when no JSON envelope exists", async () => {
    const dir = mkdtempSync(join(tmpdir(), "bili-eg-shadow-load-"));
    try {
        const store = new SessionStore({ dir, debounceMs: 5, enabled: true });
        const opStore = store.egressOpLogStore();
        assert.ok(opStore, "unified egress op-log store must be open in shadow mode");

        const s = makeSession("eg-shadow-1", {
            egressAuthority: true,
            pluginAgent: "omp",
            lastModel: "test-model",
            reportedWindow: 1_000_000,
        });
        recordEgressTurn(planEgressTurn({
            store: opStore,
            sessionId: s.id,
            prev: undefined,
            conversation: [{ id: "", role: "user", contentType: "text", text: "hello" }],
            systemText: "sys",
            nowMs: Date.now(),
        }));
        opStore.ensureEgressIdentity({
            sessionId: s.id,
            parentSessionId: null,
            protocol: "openai",
            label: null,
            title: null,
            hostTitle: null,
            namespace: "proxy",
            origin: null,
            createdAt: s.createdAt,
            updatedAt: s.lastSeen,
            metaJson: JSON.stringify(s.meta),
            metadataJson: JSON.stringify(s.metadata),
        });
        assert.equal(existsSync(join(dir, "eg-shadow-1.json")), false, "no JSON envelope written");
        store.closeQuietly();

        const reloaded = new SessionStore({ dir, debounceMs: 5, enabled: true });
        try {
            const back = reloaded.loadSync(s.id, { protocol: "openai" });
            assert.ok(back, "egress-on session must reload from unified store without envelope");
            assert.equal(back.metadata["egressAuthority"], true);
            assert.equal(back.metadata["lastModel"], "test-model");
            assert.equal(back.metadata["reportedWindow"], 1_000_000);

            // Negative control: unknown/non-egress session without envelope returns null.
            assert.equal(reloaded.loadSync("missing-non-egress", { protocol: "openai" }), null);
        } finally {
            reloaded.closeQuietly();
        }
    } finally {
        rmrf(dir);
    }
});
