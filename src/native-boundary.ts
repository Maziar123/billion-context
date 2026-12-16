// Native host compaction boundary identity + private request metadata.
//
// A host-native compaction (OMP /compact, auto compaction, pi manual /compact)
// replaces the summarized prefix while the conversation id stays the same.
// The boundary record lets bili identify the exact compaction generation,
// deduplicate repeated notifications, reject delayed (stale) ones, and recover
// the latest boundary from the host's model branch when the standalone POST
// never arrived. Transported privately between plugin and proxy only; every
// prepare lane strips it before provider egress.

export const NATIVE_BOUNDARY_BODY_FIELD = "biliNativeBoundary";
export const NATIVE_BOUNDARY_HEADER = "x-bili-native-boundary";

export interface NativeCompactionBoundary {
    /** Conversation/session identifier the boundary belongs to. */
    sessionId: string;
    /** Host compaction entry id — the boundary's stable identity. */
    compactionEntryId: string;
    /** Prior boundary id when the host exposes the chain. */
    previousBoundaryId: string | null;
    /** First host entry retained after the compaction summary. */
    firstKeptEntryId: string | null;
    /** Compaction method (manual, threshold, overflow, idle, ...). */
    method: string;
    tokensBefore: number;
    tokensAfter: number;
    /** Monotonic generation when the host exposes one. */
    generation?: number;
}

export type BoundaryDisposition = "accepted" | "duplicate" | "stale";

const MAX_ID_LENGTH = 256;
const MAX_METHOD_LENGTH = 64;

function isObject(value: unknown): value is Record<string, unknown> {
    return value !== null && typeof value === "object" && !Array.isArray(value);
}

function cleanString(value: unknown, max = MAX_ID_LENGTH): string | undefined {
    if (typeof value !== "string") return undefined;
    const trimmed = value.trim();
    if (trimmed.length === 0 || trimmed.length > max) return undefined;
    return trimmed;
}

function cleanNullableString(value: unknown): string | null {
    return cleanString(value) ?? null;
}

function cleanTokens(value: unknown): number {
    if (typeof value === "number" && Number.isFinite(value) && value >= 0) return Math.floor(value);
    if (typeof value === "string" && /^\d+$/.test(value.trim())) return Number.parseInt(value.trim(), 10);
    return 0;
}

function cleanGeneration(value: unknown): number | undefined {
    if (typeof value === "number" && Number.isFinite(value) && value >= 0) return Math.floor(value);
    if (typeof value === "string" && /^\d+$/.test(value.trim())) return Number.parseInt(value.trim(), 10);
    return undefined;
}

function pickStrings(...values: unknown[]): string | undefined {
    for (const value of values) {
        const s = cleanString(value);
        if (s !== undefined) return s;
    }
    return undefined;
}

/** Build a boundary record from a host compaction entry
 *  (`session_compact` event's `compactionEntry`, or a branch entry of type
 *  `compaction`). Tolerant of both flat entries and nested `compaction` /
 *  `details` payloads. Returns undefined when no stable entry id exists. */
export function boundaryFromCompactionEntry(raw: unknown, sessionId: string): NativeCompactionBoundary | undefined {
    if (!isObject(raw)) return undefined;
    const nested = isObject(raw.compaction) ? raw.compaction : isObject(raw.details) ? raw.details : {};
    const id = pickStrings(raw.compactionEntryId, raw.id, nested.compactionEntryId, nested.id);
    if (id === undefined) return undefined;
    const method = pickStrings(raw.method, nested.method, raw.reason, nested.reason) ?? "native";
    const previous = cleanNullableString(raw.previousBoundaryId ?? nested.previousBoundaryId);
    const firstKept = cleanNullableString(raw.firstKeptEntryId ?? nested.firstKeptEntryId);
    const tokensBefore = cleanTokens(raw.tokensBefore ?? nested.tokensBefore);
    const tokensAfter = cleanTokens(raw.tokensAfter ?? nested.tokensAfter);
    const generation = cleanGeneration(raw.generation ?? nested.generation);
    return {
        sessionId: cleanString(sessionId) ?? sessionId,
        compactionEntryId: id,
        previousBoundaryId: previous,
        firstKeptEntryId: firstKept,
        method: method.slice(0, MAX_METHOD_LENGTH),
        tokensBefore,
        tokensAfter,
        ...(generation !== undefined ? { generation } : {}),
    };
}

/** Latest native compaction entry on a host model branch (reverse scan). */
export function latestBoundaryFromBranch(branch: unknown, sessionId: string): NativeCompactionBoundary | undefined {
    if (!Array.isArray(branch)) return undefined;
    for (let i = branch.length - 1; i >= 0; i--) {
        const entry = branch[i];
        if (!isObject(entry)) continue;
        if (entry.type !== "compaction" && entry.compactionEntry === undefined) continue;
        const source = entry.compactionEntry !== undefined ? entry.compactionEntry : entry;
        const boundary = boundaryFromCompactionEntry(source, sessionId);
        if (boundary !== undefined) return boundary;
    }
    return undefined;
}

/** Parse the flat or nested boundary payload accepted by
 *  POST /__bili/plugin/compact. Returns undefined for legacy bodies that carry
 *  only `conversationId` (those keep the historical pending-marker behavior). */
export function parseBoundaryPayload(body: unknown, conversationId: string): NativeCompactionBoundary | undefined {
    if (!isObject(body)) return undefined;
    const nested = isObject(body.boundary) ? body.boundary : isObject(body.compactionEntry) ? body.compactionEntry : {};
    const id = pickStrings(body.compactionEntryId, nested.compactionEntryId, nested.id);
    if (id === undefined) return undefined;
    const sessionId = pickStrings(body.sessionId, nested.sessionId) ?? conversationId;
    const method = pickStrings(body.method, nested.method, body.reason, nested.reason) ?? "native";
    const previous = cleanNullableString(body.previousBoundaryId ?? nested.previousBoundaryId);
    const firstKept = cleanNullableString(body.firstKeptEntryId ?? nested.firstKeptEntryId);
    const tokensBefore = cleanTokens(body.tokensBefore ?? nested.tokensBefore);
    const tokensAfter = cleanTokens(body.tokensAfter ?? nested.tokensAfter);
    const generation = cleanGeneration(body.generation ?? nested.generation);
    return {
        sessionId,
        compactionEntryId: id,
        previousBoundaryId: previous,
        firstKeptEntryId: firstKept,
        method: method.slice(0, MAX_METHOD_LENGTH),
        tokensBefore,
        tokensAfter,
        ...(generation !== undefined ? { generation } : {}),
    };
}

/** Validate an untrusted boundary object (private request metadata or stored
 *  metadata). Returns undefined on any malformed identity. */
export function normalizeBoundary(raw: unknown, fallbackSessionId?: string): NativeCompactionBoundary | undefined {
    if (!isObject(raw)) return undefined;
    const id = pickStrings(raw.compactionEntryId, raw.id);
    if (id === undefined) return undefined;
    const sessionId = pickStrings(raw.sessionId) ?? fallbackSessionId;
    if (sessionId === undefined) return undefined;
    const generation = cleanGeneration(raw.generation);
    return {
        sessionId,
        compactionEntryId: id,
        previousBoundaryId: cleanNullableString(raw.previousBoundaryId),
        firstKeptEntryId: cleanNullableString(raw.firstKeptEntryId),
        method: (pickStrings(raw.method) ?? "native").slice(0, MAX_METHOD_LENGTH),
        tokensBefore: cleanTokens(raw.tokensBefore),
        tokensAfter: cleanTokens(raw.tokensAfter),
        ...(generation !== undefined ? { generation } : {}),
    };
}

export function boundaryToNotifyPayload(conversationId: string, boundary: NativeCompactionBoundary): Record<string, unknown> {
    return {
        conversationId,
        sessionId: boundary.sessionId || conversationId,
        compactionEntryId: boundary.compactionEntryId,
        previousBoundaryId: boundary.previousBoundaryId,
        firstKeptEntryId: boundary.firstKeptEntryId,
        method: boundary.method,
        tokensBefore: boundary.tokensBefore,
        tokensAfter: boundary.tokensAfter,
        ...(boundary.generation !== undefined ? { generation: boundary.generation } : {}),
    };
}

export function encodeBoundaryHeader(boundary: NativeCompactionBoundary): string {
    return Buffer.from(JSON.stringify(boundary), "utf8").toString("base64url");
}

export function decodeBoundaryHeader(value: unknown, fallbackSessionId: string): NativeCompactionBoundary | undefined {
    if (typeof value !== "string" || value.trim().length === 0) return undefined;
    try {
        const text = value.trim();
        const json = /^[A-Za-z0-9_-]+$/.test(text)
            ? Buffer.from(text, "base64url").toString("utf8")
            : text;
        return normalizeBoundary(JSON.parse(json), fallbackSessionId);
    } catch {
        return undefined;
    }
}

/** Read + remove the private boundary body field from an inbound request and
 *  fall back to the private header. Callers strip unconditionally before any
 *  upstream forward. */
export function takeNativeBoundaryFromRequest(
    parsed: Record<string, unknown> | undefined,
    headers: Record<string, string | string[] | undefined> | undefined,
    sessionId: string,
): NativeCompactionBoundary | undefined {
    let raw: unknown;
    if (parsed !== undefined) {
        raw = parsed[NATIVE_BOUNDARY_BODY_FIELD];
        delete parsed[NATIVE_BOUNDARY_BODY_FIELD];
    }
    const fromBody = normalizeBoundary(raw, sessionId);
    if (fromBody !== undefined) return fromBody;
    return decodeBoundaryHeader(headers?.[NATIVE_BOUNDARY_HEADER], sessionId);
}

/** Decide whether a freshly arrived boundary is new, a duplicate of the active
 *  record, or older than the active record (delayed notification). Unknown
 *  relations fall through to `accepted` so consecutive compactions that do not
 *  expose a chain or generation still advance. */
export function classifyBoundaryArrival(
    current: NativeCompactionBoundary | undefined,
    seenIds: readonly string[],
    incoming: NativeCompactionBoundary,
): BoundaryDisposition {
    if (current === undefined) return seenIds.includes(incoming.compactionEntryId) ? "duplicate" : "accepted";
    if (incoming.compactionEntryId === current.compactionEntryId) return "duplicate";
    if (seenIds.includes(incoming.compactionEntryId)) return "stale";
    if (incoming.previousBoundaryId !== null && incoming.previousBoundaryId === current.compactionEntryId) return "accepted";
    if (current.previousBoundaryId !== null && current.previousBoundaryId === incoming.compactionEntryId) return "stale";
    if (typeof incoming.generation === "number" && typeof current.generation === "number") {
        if (incoming.generation < current.generation) return "stale";
        if (incoming.generation > current.generation) return "accepted";
    }
    return "accepted";
}
