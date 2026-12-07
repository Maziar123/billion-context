// Local carry (bili-patch prune-source/input/pending): stripOrphanedToolCalls
// exempted EVERY compress call from orphan removal. A completed compress call
// whose result was covered by a fold then survived as an unpaired tool_call,
// and the exemption keyed on the call id alone, so a later pending call
// reusing the same host id was misread as completed too.
//
// The guard now takes the SOURCE messages (the pre-fold view) and exempts a
// compress call only while it is genuinely pending — no result for that
// message id anywhere in the source. Ids, not toolCallIds: hosts reuse
// call ids for later calls (#3046 family).
import { test } from "node:test";
import assert from "node:assert/strict";
import { prune } from "../src/prune.js";
import { createInitialState } from "../src/state.js";
import type {
  CompressionBlock,
  CompressionState,
  CoreMessage,
} from "../src/types.js";

const isMcp = (name: string): boolean =>
  name === "compress" || name === "mcp__bili__compress";

function block(overrides: Partial<CompressionBlock>): CompressionBlock {
  return {
    blockId: "b0",
    runId: "r0",
    tier: 1,
    summary: "summary",
    directMessageIds: [],
    effectiveMessageIds: [],
    directBlockIds: [],
    createdAt: 1000,
    survivedCount: 0,
    generation: "young",
    active: true,
    ...overrides,
  };
}

function stateCovering(ids: string[]): CompressionState {
  const s = createInitialState();
  s.blocks.push(block({ blockId: "b1", effectiveMessageIds: ids }));
  return s;
}

function call(id: string, name: string, callId: string): CoreMessage {
  return {
    id,
    role: "assistant",
    contentType: "tool-call",
    toolName: name,
    toolCallId: callId,
    text: "{}",
  };
}

function result(id: string, callId: string): CoreMessage {
  return {
    id,
    role: "user",
    contentType: "tool-result",
    toolCallId: callId,
    text: "done",
  };
}

function view(...messages: CoreMessage[]): CoreMessage[] {
  return [
    { id: "u0", role: "user", contentType: "text", text: "start" },
    ...messages,
  ];
}

test("a settled compress call whose result was covered is stripped (no unpaired call)", () => {
  // c1r is covered by an active block, so it leaves the rebuilt view; the
  // SOURCE still proves c1 completed -> the call is not exempt.
  const out = prune(
    view(call("c1c", "compress", "c1"), result("c1r", "c1")),
    stateCovering(["c1r"]),
  );
  assert.ok(
    !out.some((m) => m.id === "c1c"),
    "completed compress call is not left behind",
  );
});

test("a pending compress call still survives (no result in the source)", () => {
  const out = prune(
    view(call("c2c", "mcp__bili__compress", "c2")),
    stateCovering(["c1r"]),
    { isCompressTool: isMcp },
  );
  assert.ok(
    out.some((m) => m.id === "c2c"),
    "pending MCP compress call keeps the #3222 parity exemption",
  );
});

test("a reused call id does not make a later pending call look settled (ids, not toolCallIds)", () => {
  const out = prune(
    view(
      call("c1c", "compress", "reused"),
      result("c1r", "reused"),
      call("c2c", "compress", "reused"),
    ),
    stateCovering(["c1r"]),
  );
  assert.ok(
    !out.some((m) => m.id === "c1c"),
    "the completed first call is stripped",
  );
  assert.ok(
    out.some((m) => m.id === "c2c"),
    "the later pending call with the same toolCallId survives",
  );
});

test("non-compress orphans and the bare-name exemption are unchanged", () => {
  const out = prune(
    view(call("c3c", "bash", "c3"), call("c4c", "compress", "c4")),
    stateCovering(["c1r"]),
  );
  assert.ok(!out.some((m) => m.id === "c3c"), "bash orphan still stripped");
  assert.ok(
    out.some((m) => m.id === "c4c"),
    "pending bare compress still exempt",
  );
});
