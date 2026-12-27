import type { PendingRetrieval, Session } from "./session.js";

// #3400: per-request stamp of the acp_read_original_image TOOL registration gate.
// The rescale PASS itself runs on every lane (governed by the BILI_IMAGE_RESCALE
// knob); only the manifest registration and the annotation's invocation entry
// follow this stamp — codex/plugin lanes get size-only notes.
const EFFECTIVE_IMAGE_RESCALE_KEY = "effectiveImageRescale";

/** Stamp whether acp_read_original_image may be registered for this session's
 *  lane (per-request). */
export function storeEffectiveImageRescale(session: Session, armed: boolean | undefined): void {
    // Absent == not armed (imageRescaleToolArmed reads === true). Writing only the
    // armed state keeps non-armed lanes' metadata byte-identical to pre-#3400
    // (storage-render digests pin that shape).
    if (armed === true) session.metadata[EFFECTIVE_IMAGE_RESCALE_KEY] = true;
    else delete session.metadata[EFFECTIVE_IMAGE_RESCALE_KEY];
}

/** Read back the #3400 tool-registration stamp. */
export function imageRescaleToolArmed(session: Session | undefined): boolean {
    return session?.metadata[EFFECTIVE_IMAGE_RESCALE_KEY] === true;
}

// #3000: plain ephemeral carriers. An async-compress outcome line is queued on
// the session and rides the NEXT plugin-lane request; it is snapshotted onto
// the outgoing body (not consumed), committed when upstream accepts, or dropped
// when the forward fails. Absent carrier arrays (legacy rows, test harnesses)
// read as empty; writers assign a defined array.
function carrierOf(session: Session): PendingRetrieval[] {
    return session.pendingRetrievals ?? [];
}

/** Snapshot the currently-queued carriers WITHOUT removing them. */
export function snapshotPendingRetrievals(session: Session): PendingRetrieval[] {
    return carrierOf(session).slice();
}

/** Confirmed upstream success: remove the delivered refs from the queue. */
export function commitRetrievals(session: Session, refs: Iterable<string>): void {
    const requested = [...new Set(refs)];
    if (requested.length === 0) return;
    const reqSet = new Set(requested);
    session.pendingRetrievals = carrierOf(session).filter((p) => !reqSet.has(p.ref));
}

/** Undelivered loss: remove the refs from the queue. */
export function dropRetrievals(session: Session, refs: Iterable<string>, _reason: string): void {
    const requested = [...new Set(refs)];
    if (requested.length === 0) return;
    const reqSet = new Set(requested);
    session.pendingRetrievals = carrierOf(session).filter((p) => !reqSet.has(p.ref));
}

// #3000: keep per-request attached carrier refs off the shared lane types
// (lane-converters.ts, lane-runtime.ts, Prepared) via a WeakMap keyed on the
// Prepared object itself so concurrent requests on one session never clobber
// each other.
const pendingByPrepared = new WeakMap<object, string[]>();

/** Bind the carrier refs snapshotted onto `prepared` for later settlement. */
export function bindAttachedRetrievals(prepared: object, refs: readonly string[]): void {
    if (refs.length > 0) pendingByPrepared.set(prepared, [...refs]);
}

/** Settle the carrier refs bound to `prepared` (called once by relay.ts). */
export function settleAttachedRetrievals(prepared: object, session: Session, delivered: boolean, reason: string): void {
    const refs = pendingByPrepared.get(prepared);
    if (!refs || refs.length === 0) return;
    pendingByPrepared.delete(prepared);
    if (delivered) commitRetrievals(session, refs);
    else dropRetrievals(session, refs, reason);
}
