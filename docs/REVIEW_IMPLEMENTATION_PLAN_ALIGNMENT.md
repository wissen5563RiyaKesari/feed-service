# Implementation Plan Alignment Review

**Subject:** `sentinel-feed-service` implementation plan  
**Reviewed against:** `SENTINEL_CONTEXT.md` and the feed-service LLD  
**Review date:** 2026-12-10  
**Overall assessment:** Broadly aligned, with several important requirements still missing or unresolved.

## Summary

The plan is well structured and broadly aligned with the component boundaries and most of the project context. It has actionable phases, negative tests, evidence requirements, and explicit integration gates.

Before implementation, reconcile the environment baseline and make the unresolved behavior requirements below explicit. The retry schedule and AT-2 evidence also need clarification.

## Previously identified LLD gaps

| Gap | Plan coverage | Assessment |
|---|---|---|
| Malformed-message idempotency | D-P3/OI-3 specify raw-hash identity, and V7.1 requires stable malformed-input identity and duplicate-only redelivery ([plan, lines 90–101](./IMPLEMENTATION_PLAN_sentinel-feed-service.md#L90); [line 293](./IMPLEMENTATION_PLAN_sentinel-feed-service.md#L293)). | **Partly addressed, still unresolved.** The plan says “delivery ID” for parsed envelopes, while the context specifies `messageId`. Confirm that this means the envelope's `header.messageId`. Make the malformed-redelivery test explicitly assert no second case and the expected duplicate outcome. |
| `FACT_EXTRA_FIELD` write failure must not block a record | Not present in the plan's tasks, tests, integration gates, or DoD mapping. | **Missing.** Add this requirement to the store contract/integration gate and verify it. The context states it explicitly ([context, line 75](../../docs/SENTINEL_CONTEXT.md#L75)). |
| `RULE_BREACH_01` suggested action | The plan tests source-rule results but has no D-2/OI entry or suggested-action handling ([plan, lines 95–103](./IMPLEMENTATION_PLAN_sentinel-feed-service.md#L95)). | **Missing.** Track the context's undecided D-2 and recommended configurable `DISCARD` suggestion ([context, line 181](../../docs/SENTINEL_CONTEXT.md#L181)). Assign the implementation boundary, even if it belongs to Hospital. |
| Whether checks 1–3 create a fact row | Phase 2 routes whole-envelope failures but does not specify the fact-row behavior ([plan, lines 213–223](./IMPLEMENTATION_PLAN_sentinel-feed-service.md#L213)). | **Unresolved.** The context's failure-class summary says checks 1–7 produce a fact, while the LLD says whole-envelope failures have no fact. Record a decision or explicitly document checks 1–3 as an exception. |

## Additional alignment findings

### 1. Environment baseline and paths conflict with the context

The plan hardcodes `C:\Users\Riya\...` paths and reports Python, Maven, Docker, and Git as missing ([plan, lines 7–9](./IMPLEMENTATION_PLAN_sentinel-feed-service.md#L7); [lines 50–68](./IMPLEMENTATION_PLAN_sentinel-feed-service.md#L50)). The context gives the pack location as `D:\Projects\sentinel-mock-data-pack\sentinel-pack` and reports Maven, Docker, Git, and `py` with Python 3.15.2 on this machine ([context, lines 101–102](../../docs/SENTINEL_CONTEXT.md#L101); [line 196](../../docs/SENTINEL_CONTEXT.md#L196)).

**Action:** Re-probe the actual working environment and update paths and gates before using the plan. Its current “blocked until provisioned” baseline may be wrong.

### 2. Retry count and backoff schedule need to agree

The plan chooses five total attempts but lists five delays: `2,5,10,20,40` seconds ([plan, lines 91–92](./IMPLEMENTATION_PLAN_sentinel-feed-service.md#L91); [lines 350–351](./IMPLEMENTATION_PLAN_sentinel-feed-service.md#L350)). Five total attempts normally allow four retry delays, leaving the 40-second delay unused. Specify the exact attempt/delay sequence when resolving OI-4, consistent with context P4 ([context, line 187](../../docs/SENTINEL_CONTEXT.md#L187)).

### 3. AT-2 has no explicit verification

The plan maps the LLD definition of done but does not clearly assert the expected initial state of 619 events or identify an AT-2 evidence step. The feed only contributes to AT-2 and the store owns the export, so this may be an integration-gate check rather than feed-owned testing. Still, record the expected result and evidence owner as specified in the context ([context, lines 156–164](../../docs/SENTINEL_CONTEXT.md#L156)).

## Areas that align well

- Responsibilities for the contract, feed, store, Hospital, converter, and platform are clearly separated.
- Stand-in tests are distinguished from real integration evidence.
- The plan covers check ordering, transaction and offset behavior, replay compatibility, dual-run isolation, metrics, AT-7/AT-8 evidence, and the 80% coverage target.
- AT-9 and AT-10 are appropriately outside this component's scope.

## Recommended disposition

Keep the plan's phase structure. Before implementation:

1. Reconcile the environment baseline and filesystem paths with the actual workspace.
2. Resolve and precisely test parsed and malformed-message identity/idempotency.
3. Add the `FACT_EXTRA_FIELD` failure invariant to the store integration contract and verification.
4. Track D-2 and specify the `RULE_BREACH_01` suggested-action behavior and owner.
5. Resolve whether whole-envelope failures create a fact row.
6. Make the retry-attempt and backoff sequence unambiguous.
7. Add explicit AT-2 expected-state evidence and an owner.

