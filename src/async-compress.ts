// #3000: asynchronous compress on the plugin tool route. With the switch on, a
// compress call validates and probes exactly as the synchronous path does,
// queues the external-summary work and returns at once; the summary runs
// without the session lock, and the fold commits later — as soon as the
// summary is ready (the host re-takes the lock), or earlier inside a request's
// preflight when the window needs room. A commit re-validates every range
// against the CURRENT conversation and drops it (fail closed) when the span
// moved; the revision epoch is not the guard, because appended turns move it
// without touching a queued range. The outcome reaches the model once, as an
// ephemeral carrier on its next request (same lifecycle as range restores).

const RETRIEVED_ID_PREFIX = "acp_retrieved_";
import type { ParsedRange, parseCompressInput } from "./compress-tool.js";
import type { ExternalSummaryBatchResult, SummaryWork } from "./external-summary.js";
import { describeExternalSummaryFailure, externalSummaryFailureAdvice } from "./external-summary.js";
import { newExternalCallId } from "./external-summary-marker.js";
import { compressAsyncOverride } from "./knobs.js";
import { compressResult, type ProxyToolResult } from "./proxy-tool-result.js";
import type { ExternalSummarySettings } from "./external-summary-settings.js";
import { currentContextObservation, recordContextObservation } from "./cache-ledger.js";
import { egressOpLogSource } from "./egress-fold-booking.js";
import { effectiveConfig, markDirty, withSessionLock, type Session } from "./session.js";
import { applyRanges, recordExternalSummaryFailure, type AsyncCommitHost, type RewriteCtx } from "./stream.js";
import type { Config, CoreMessage } from "acp-kernel";

/** The part of ConfiguredSummaryPlan a job needs. */
interface AsyncSummaryPlan {
    summarize(work: readonly SummaryWork[], signal?: AbortSignal): Promise<ExternalSummaryBatchResult>;
    readonly stats: { attempts: number };
}

export interface QueuedRange {
    range: ParsedRange;
    /** The probe range (padded marker summary) that identified this range's blocks at queue time. */
    probe: ParsedRange;
    coveredIds: ReadonlySet<string>;
    /** Active blocks the span touched at queue time: blockId → summary. */
    overlap: ReadonlyMap<string, string>;
}

type JobState = "generating" | "ready" | "settled";

interface AsyncJob {
    id: string;
    sessionId: string;
    createdAt: number;
    deadline: number;
    parsed: ReturnType<typeof parseCompressInput>;
    /** Every probe of the call, in order — the kernel judges a batch whole. */
    probes: ParsedRange[];
    ranges: QueuedRange[];
    plan: AsyncSummaryPlan;
    state: JobState;
    batch?: ExternalSummaryBatchResult;
    error?: string;
    generated: Promise<void>;
}

type PersistedJob = { id: string; createdAt: number };
const METADATA_KEY = "asyncCompressJobs";
const jobs = new Map<string, AsyncJob[]>();
let sequence = 0;

/** BILI_COMPRESS_ASYNC > compress.externalSummary.async > false. */
export function asyncCompressEnabled(externalSummary: ExternalSummarySettings | undefined): boolean {
    return compressAsyncOverride() ?? (externalSummary?.enabled === true && externalSummary.async === true);
}

function persisted(session: Session): PersistedJob[] {
    const value = session.metadata[METADATA_KEY];
    return Array.isArray(value) ? value.filter((entry): entry is PersistedJob => typeof entry?.id === "string") : [];
}

function setPersisted(session: Session, entries: PersistedJob[]): void {
    if (entries.length > 0) session.metadata[METADATA_KEY] = entries;
    else delete session.metadata[METADATA_KEY];
}

function liveJobs(sessionId: string): AsyncJob[] {
    return (jobs.get(sessionId) ?? []).filter((job) => job.state !== "settled");
}

function forget(job: AsyncJob, session: Session): void {
    const rest = (jobs.get(job.sessionId) ?? []).filter((other) => other !== job);
    if (rest.length > 0) jobs.set(job.sessionId, rest); else jobs.delete(job.sessionId);
    setPersisted(session, persisted(session).filter((entry) => entry.id !== job.id));
}

/** Queue the outcome line for the model's next request — once per job. */
function queueReceipt(session: Session, jobId: string, text: string): void {
    const id = `${RETRIEVED_ID_PREFIX}async_compress_${jobId}`;
    const pending = (session.pendingRetrievals ??= []);
    if (pending.some((entry) => entry.ref === id)) return;
    pending.push({ ref: id, tokens: 0, chars: text.length, queuedAt: Date.now(), ccr: false,
        injection: { id, role: "user", contentType: "text", text } });
}

/** Jobs recorded in session metadata but absent from this process were lost
 *  to a proxy restart: report each once, fold nothing. */
export function reportLostAsyncJobs(session: Session): void {
    const known = new Set((jobs.get(session.id) ?? []).map((job) => job.id));
    const entries = persisted(session);
    const lost = entries.filter((entry) => !known.has(entry.id));
    if (lost.length === 0) return;
    for (const entry of lost) queueReceipt(session, entry.id, `[Async compress ${entry.id}: lost — bili restarted before its summary finished. Nothing was folded; compress the range again if it is still worth folding.]`);
    setPersisted(session, entries.filter((entry) => known.has(entry.id)));
}

function coveredIdsOf(blocks: readonly { effectiveMessageIds: readonly string[] }[]): Set<string> {
    return new Set(blocks.flatMap((block) => block.effectiveMessageIds));
}

function overlapOf(state: RewriteCtx["session"]["state"], covered: ReadonlySet<string>): Map<string, string> {
    return new Map(state.blocks
        .filter((block) => block.active && block.effectiveMessageIds.some((id) => covered.has(id)))
        .map((block) => [block.blockId, block.summary]));
}

/** Snapshot one validated range for later commit. `blocks` are the preview
 *  blocks the range's probe produced; `state` is the pre-fold state. */
export function queuedRange(range: ParsedRange, probe: ParsedRange, blocks: readonly { effectiveMessageIds: readonly string[] }[], state: RewriteCtx["session"]["state"]): QueuedRange {
    const coveredIds = coveredIdsOf(blocks);
    return { range, probe, coveredIds, overlap: overlapOf(state, coveredIds) };
}

/** Queue the call: refuse a span a live job already covers, otherwise start
 *  generation and return the QUEUED receipt. */
export function queueAsyncCompression(input: {
    ctx: RewriteCtx;
    host: AsyncCommitHost;
    plan: AsyncSummaryPlan;
    budgetMs: number;
    parsed: ReturnType<typeof parseCompressInput>;
    probes: ParsedRange[];
    ranges: QueuedRange[];
    work: SummaryWork[];
}): ProxyToolResult {
    const { ctx, host, plan } = input;
    reportLostAsyncJobs(ctx.session);
    const clash = liveJobs(ctx.session.id).find((job) => job.ranges.some((queued) =>
        input.ranges.some((range) => [...range.coveredIds].some((id) => queued.coveredIds.has(id)))));
    if (clash) return compressResult(`[Compression REFUSED: async compress ${clash.id} is still generating a summary for this span. Nothing compressed; keep working — its outcome arrives on a later request.]`, "refused", 0, "async:pending");
    const createdAt = Date.now();
    const job: AsyncJob = {
        id: `ac${createdAt.toString(36)}${(sequence++).toString(36)}`, sessionId: ctx.session.id, createdAt,
        deadline: createdAt + input.budgetMs, parsed: input.parsed, probes: input.probes, ranges: input.ranges,
        plan, state: "generating", generated: Promise.resolve(),
    };
    // A detached generation: its controller is never tied to the tool call,
    // whose HTTP request ends with this receipt.
    job.generated = plan.summarize(input.work, new AbortController().signal).then(
        (batch) => { job.batch = batch; },
        (error: unknown) => { job.error = error instanceof Error ? error.message : String(error); },
    ).finally(() => { if (job.state === "generating") job.state = "ready"; });
    jobs.set(job.sessionId, [...(jobs.get(job.sessionId) ?? []), job]);
    setPersisted(ctx.session, [...persisted(ctx.session), { id: job.id, createdAt }]);
    const log = ctx.log;
    void job.generated
        .then(() => job.state === "ready" ? host((commitCtx) => { commitAsyncJob(job, commitCtx); }) : undefined)
        .catch((error: unknown) => log(`[async-compress] ${job.id} commit failed: ${error instanceof Error ? error.message : String(error)}`));
    log(`[async-compress] ${job.id} queued ${input.ranges.length} range(s); summary generating in the background`);
    return compressResult(`[Compression QUEUED: async compress ${job.id}, ${input.ranges.length} range(s). The external summary is generating in the background — keep working; the fold lands when it is ready and still valid, and its outcome arrives on a later request. Do not re-send this call.]`, "queued", 0);
}

function staleReason(queued: QueuedRange, ctx: RewriteCtx, ids: ReadonlySet<string>): string | undefined {
    for (const id of queued.coveredIds) if (!ids.has(id)) return "range left the conversation (native compaction or rewrite)";
    const now = overlapOf(ctx.session.state, queued.coveredIds);
    if (now.size !== queued.overlap.size || [...now].some(([blockId, summary]) => queued.overlap.get(blockId) !== summary)) {
        return "range was folded, restored or rewritten meanwhile";
    }
    return undefined;
}

/** Messages between the first and last covered one that the fold left out. */
function leftOutInside(messages: RewriteCtx["messages"], covered: ReadonlySet<string>): string[] {
    const first = messages.findIndex((message) => covered.has(message.id));
    const last = messages.findLastIndex((message) => covered.has(message.id));
    return first < 0 ? [] : messages.slice(first, last + 1).filter((message) => !covered.has(message.id)).map((message) => message.id);
}

/** Commit a READY job against `ctx` (caller holds the session lock). Returns
 *  the number of blocks created; a job commits at most once. */
function commitAsyncJob(job: AsyncJob, ctx: RewriteCtx): number {
    if (job.state !== "ready") return 0;
    job.state = "settled";
    forget(job, ctx.session);
    const total = job.ranges.length;
    if (job.batch === undefined || job.batch.results.length === 0) {
        const why = job.error ?? (job.batch ? describeExternalSummaryFailure(job.batch) : "no result");
        ctx.log(`[async-compress] ${job.id} generation failed: ${why}`);
        queueReceipt(ctx.session, job.id, `[Async compress ${job.id}: failed — ${why}. Nothing was folded.]`);
        return 0;
    }
    const batch = job.batch;
    const messages = ctx.compressMessages ?? ctx.messages;
    const ids = new Set(messages.map((message) => message.id));
    const dropped: string[] = [];
    const candidates: Array<{ index: number; queued: QueuedRange; summary: string }> = [];
    for (const [index, queued] of job.ranges.entries()) {
        const result = batch.results[index];
        if (result?.status !== "success") { dropped.push(`${queued.range.startRef}-${queued.range.endRef}: summary failed`); continue; }
        const why = staleReason(queued, ctx, ids);
        if (why) { dropped.push(`${queued.range.startRef}-${queued.range.endRef}: ${why}`); continue; }
        candidates.push({ index, queued, summary: result.summary });
    }
    // The kernel re-judges the surviving ranges as one batch. Only messages a
    // summary was written from may fold, so every other message is protected:
    // the recent zone moves on while the summary runs, and without this the
    // span grows into a neighbour the zone used to hold back. A message the
    // queued fold left out INSIDE its range (a protected tool's turn) is the
    // exception: the kernel leaves it out again by the same rule, while an
    // explicit protection cuts the fold short there (#3953) and strands the
    // rest. Only a range that would now fold such a message gets it protected.
    // Either change alters what siblings may take, so judge again until stable.
    let ok: ParsedRange[] = [];
    let survivors = candidates;
    let protectedMessageIds = new Set<string>();
    const guarded = new Set<QueuedRange>();
    while (survivors.length > 0) {
        const state = ctx.session.state;
        const summarized = new Set(survivors.flatMap((c) => [...c.queued.coveredIds]));
        const inside = new Set(survivors.filter((c) => !guarded.has(c.queued)).flatMap((c) => leftOutInside(messages, c.queued.coveredIds)));
        protectedMessageIds = new Set(messages.filter((m) => !summarized.has(m.id) && !inside.has(m.id)).flatMap((m) => state.messageRefs.byRaw[m.id] ?? []));
        const before = new Map(state.blocks.map((block) => [block.blockId, block.summary]));
        const preview = ctx.core.applyCompression({ messages, state, config: ctx.config, ranges: survivors.map((c) => c.queued.probe), protectedMessageIds });
        const fits = survivors.filter(({ queued }) => {
            const covered = coveredIdsOf(preview.state.blocks.filter((block) => block.summary === queued.probe.summary && before.get(block.blockId) !== block.summary));
            return covered.size > 0 && [...covered].every((id) => queued.coveredIds.has(id));
        });
        if (fits.length === survivors.length) {
            ok = fits.map((c) => ({ ...c.queued.range, summary: c.summary, compressCallId: newExternalCallId() }));
            break;
        }
        const misfits = survivors.filter((c) => !fits.includes(c));
        const unguarded = misfits.filter((c) => !guarded.has(c.queued));
        if (unguarded.length > 0) { for (const c of unguarded) guarded.add(c.queued); continue; }
        for (const c of misfits) dropped.push(`${c.queued.range.startRef}-${c.queued.range.endRef}: fold would cover a different span now`);
        survivors = fits;
    }
    const droppedNote = dropped.length > 0 ? ` Dropped ${dropped.length}: ${dropped.join("; ")}.` : "";
    if (ok.length === 0) {
        if (dropped.length === total && batch.results.every((result) => result.status !== "success") && job.plan.stats.attempts > 0) {
            recordExternalSummaryFailure(ctx, job.ranges.map((queued) => queued.range), externalSummaryFailureAdvice(batch));
        }
        ctx.log(`[async-compress] ${job.id} committed 0/${total} range(s);${droppedNote}`);
        queueReceipt(ctx.session, job.id, `[Async compress ${job.id}: nothing folded.${droppedNote}]`);
        return 0;
    }
    const restoredBefore = new Set(ctx.session.state.blocks.filter((block) => block.restoredInline).map((block) => block.blockId));
    const applied = applyRanges({ ...job.parsed, ranges: ok }, ctx, { loopTracking: false, protectedMessageIds });
    for (const block of ctx.session.state.blocks) {
        if (restoredBefore.has(block.blockId) && !block.restoredInline) block.compressCallId = newExternalCallId();
    }
    const created = applied.blocksCreated ?? 0;
    const head = applied.text.split("\n", 1)[0];
    ctx.log(`[async-compress] ${job.id} committed ${ok.length}/${total} range(s) after ${Date.now() - job.createdAt}ms;${droppedNote} ${head}`);
    queueReceipt(ctx.session, job.id, `[Async compress ${job.id}: applied ${ok.length}/${total} range(s). ${head}${droppedNote}]`);
    return created;
}

/** Preflight seam (caller holds the session lock): wait for this session's
 *  generating jobs up to their own deadlines, then commit every ready job
 *  against `ctx` so the window judgment sees those folds first. Returns the
 *  blocks created. */
export async function settleAsyncJobsForPreflight(ctx: RewriteCtx, signal?: AbortSignal): Promise<number> {
    reportLostAsyncJobs(ctx.session);
    const live = liveJobs(ctx.session.id);
    if (live.length === 0) return 0;
    const waitMs = Math.max(0, Math.max(...live.map((job) => job.deadline)) - Date.now());
    // Executor form: package engines allow Node 20, which lacks Promise.withResolvers.
    let timer: NodeJS.Timeout | undefined;
    const stop = new Promise<void>((resolve) => {
        timer = setTimeout(resolve, waitMs);
        signal?.addEventListener("abort", () => resolve(), { once: true });
    });
    try {
        await Promise.race([Promise.all(live.map((job) => job.generated)), stop]);
    } finally {
        clearTimeout(timer);
    }
    let created = 0;
    for (const job of live) created += commitAsyncJob(job, ctx);
    return created;
}

/** #3000 host helper: build the plugin-route tool context (shared between the
 *  synchronous tool call and the deferred async commit) plus the asyncCommit
 *  host wrapper that re-acquires the session lock and nets freed credit. */
export function makePluginAsyncCommitHost(args: {
    session: Session;
    buildCtx: (asyncCommit?: AsyncCommitHost) => {
        core: RewriteCtx["core"];
        config: Config;
        messages: CoreMessage[];
        compressMessages: CoreMessage[] | undefined;
        session: Session;
        log: (msg: string) => void;
        asyncCommit?: AsyncCommitHost;
    };
}): AsyncCommitHost {
    const { session, buildCtx } = args;
    return (commit) => withSessionLock(session, () => {
        const before = currentContextObservation(session);
        const creditBefore = session.stats.compressCreditTokens ?? 0;
        commit(buildCtx());
        const creditDelta = (session.stats.compressCreditTokens ?? 0) - creditBefore;
        if (before && creditDelta !== 0) recordContextObservation(session, Math.max(0, before.tokens - creditDelta), "estimate");
        markDirty(session);
    });
}

/** #3000: build a fresh plugin-route compressMessages/LoopCtx snapshot for
 *  deferred async commits without duplicating the upstream #9414/#8841 logic
 *  in plugin.ts. */
export function buildPluginToolContext(args: {
    session: Session;
    core: RewriteCtx["core"];
    baseConfig: Config;
    log: (level: "info" | "warn", msg: string) => void;
    asyncCommit?: AsyncCommitHost;
}): {
    core: RewriteCtx["core"];
    config: Config;
    messages: CoreMessage[];
    compressMessages: CoreMessage[] | undefined;
    session: Session;
    log: (msg: string) => void;
    asyncCommit?: AsyncCommitHost;
} {
    const { session, core, baseConfig, log, asyncCommit } = args;
    const mem = session.transient?.pluginMessages;
    const rawMessages = mem ? (mem.processed.length > 0 ? mem.processed : mem.original) : (session.pluginSnapshot ?? []);
    const compressMessages = (() => {
        if (session.metadata.egressAuthority === true) {
            const egressSource = egressOpLogSource(session);
            if (!egressSource || egressSource.length === 0) {
                log("warn", `[${session.id}] [plugin] egress flow empty for an egress session — folding nothing this pass (#9414: no raw-window fallback; the h_ block-coverage guard is the backstop)`);
                return [];
            }
            return egressSource;
        }
        const src = mem && mem.original.length > 0 ? mem.original : undefined;
        return src && src.length > 0 ? src : undefined;
    })();
    return {
        core,
        config: effectiveConfig(session, baseConfig),
        messages: rawMessages,
        compressMessages,
        session,
        log: (m) => log("info", `[${session.id}] [plugin] ${m}`),
        ...(asyncCommit ? { asyncCommit } : {}),
    };
}

/** Test seam: drop every job (no receipts). */
export function _resetAsyncCompressForTest(): void {
    jobs.clear();
    sequence = 0;
}
