# Dagular / whiskdag — Efficiency Improvement Ideas

A reference catalogue of ways to make Dagular (the functional DSL for serverless
workflows on Apache OpenWhisk, distributed as the `whiskdag` npm package) more
efficient. Compiled as input for the thesis "Future Work" chapter, a possible
follow-up paper, and an implementation roadmap.

---

## Framing: why these optimizations are possible

A Dagular program compiles to a JSON AST that becomes, at runtime, a **directed
acyclic graph (DAG) of data dependencies**. The Scala interpreter in the
OpenWhisk controller wraps every value in a `scala.concurrent.Future`, so
independent sub-expressions run in parallel and serialize only where one
depends on another. The graph *is* the program.

The central insight that justifies almost every idea below: **the Dagular
compiler has global, static visibility of the entire dependency graph**, whereas
the OpenWhisk platform only ever sees one invocation at a time. The most
valuable optimizations are therefore the ones that exploit this whole-graph view
— things the platform fundamentally cannot do.

A recurring enabler (see the dedicated section near the end) is **richer,
purity-annotated action type signatures** in the Redis schema store; several
optimizations depend on knowing an action's input/output shapes and whether it
is pure.

Each idea below is described with: the concept, why it helps Dagular
specifically, how it would work (and where in the codebase), the challenges, how
to measure it, and a rough effort/feasibility estimate.

---

# Part I — Headline ideas (ranked, highest merit first)

These are ranked by overall merit = impact × novelty × fit with the
"whole-graph compiler" narrative. They mostly act at runtime or as graph-level
transformations.

## 1. Action fusion (whole-graph operator fusion)

**Concept.** A compile-time pass that finds chains (and simple trees) of action
invocations whose intermediate results are not needed elsewhere, and merges them
so they execute in a *single* container instead of N separate ones.

**Why it helps Dagular.** In FaaS, a workflow's cost is roughly
`work + N x overhead`, where overhead = cold-start probability x cold-start time
+ scheduling latency + network transfer of each intermediate result + activation
bookkeeping. For workflows of many small actions — most real workflows — that
per-invocation overhead dominates the actual work. A chain `A -> B -> C` of three
trivial actions pays the overhead three times and ships two intermediate JSON
blobs across the network. Fuse it into one action and you pay the overhead once;
B's input becomes a local function return rather than a network round-trip. Only
Dagular can decide this safely, because the compiler can see that B's output is
consumed *only* by C and B's input comes *only* from A — a global property the
OpenWhisk scheduler has no access to. This is the WiseFuse idea, done at
compile time with full source-level information rather than reconstructed from
runtime traces.

**How it would work.** A pass over the AST/DAG identifies maximal "linear
segments": nodes where each intermediate has exactly one producer and one
consumer and the actions are fusion-compatible. It emits a synthetic fused
action whose body runs the constituents in sequence inside one container, and
rewrites the graph to invoke the fused unit once.

**Challenges.** Cross-language chains cannot be naively fused (a JavaScript
action and a Python action need two runtimes); restrict fusion to same-runtime
segments, or fuse only Dagular-native operations (binops, indexing, dict/list
construction) that currently round-trip. Error semantics must be preserved (a
failure inside the fused unit must remain attributable to the right constituent).
The fused action needs the maximum memory of its parts, and you lose independent
per-action retry/scaling.

**Measurement.** Build a synthetic chain of K small actions, sweep K, and plot
end-to-end latency and billed time with fusion off vs on. Savings should track
`(K-1) x per-invocation overhead`, with a clear crossover point where fusion
always wins.

**Effort / feasibility.** High impact, hard to implement (research-paper sized).
The cross-language restriction is the main limiter.

## 2. Bounded-parallelism `map` with container reuse

**Concept.** For `map x in list { f(x) }` over a large list, do not fire N
independent invocations at once. Fire at most P concurrently, and as each
finishes, feed the next element into the freed slot — letting the platform reuse
the warm container.

**Why it helps Dagular.** A naive parallel map over 1,000 elements triggers up to
1,000 *simultaneous cold starts*. This is the single most common pathological
pattern in real serverless workflows: it spikes latency, multiplies cost, and
often trips the platform's per-namespace concurrency throttle so half the
invocations queue or fail. Bounding concurrency to P turns ~1,000 cold starts
into ~P cold starts + ~1,000 warm executions, because the same containers are
reused wave after wave.

**How it would work.** In the Scala interpreter, the `map_expr` case currently
builds a `Future` per element and sequences them — effectively unbounded
concurrency. Replace that with a bounded work-pool of size P: maintain a queue of
pending elements, keep at most P futures in flight, and dispatch the next element
as each completes. P is a tunable (default derived from the action's memory limit
and the platform's concurrency cap) and can adapt at runtime (additive-increase /
multiplicative-decrease on observed latency: back off when latencies rise,
signalling cold-start pressure).

**Challenges.** Choosing P: too low underuses parallelism; too high recreates the
cold-start storm — an adaptive controller solves this. Container reuse is
ultimately the platform's decision; you influence it by spacing invocations
rather than controlling it directly. Optional further step: true batching (K
elements per invocation), but that requires batch-aware actions and breaks the
black-box model, so keep it opt-in.

**Measurement.** Map over lists of growing N; plot cold-start count, wall-clock
latency, and billed time for unbounded vs bounded(P) across several P. The
cold-start-count curve flattening is the headline result.

**Effort / feasibility.** High impact, very feasible (~1 week). Best
bang-for-buck; recommended first implementation.

## 3. Memoization of pure actions (graph-aware result caching in Redis)

**Concept.** Cache an action's *output* keyed by
`(action path + canonicalized input)`, restricted to actions declared pure
(deterministic, side-effect-free). Repeated invocations with identical inputs
skip the platform entirely.

**Why it helps Dagular.** Two angles. (1) The dataflow graph frequently contains
repeated calls — especially inside maps where many elements resolve to the same
sub-computation, or across workflow runs that recompute the same deterministic
step. (2) It elegantly reuses infrastructure you already built: the Redis schema
store and the result cache become two key-spaces in one Redis. The narrative is
clean — "the type-schema store generalizes into a result cache" — and it connects
directly to Malancioiu's cold-start caching paper, but pushed up to the graph
level where you statically know which calls are redundant.

**How it would work.** Add a purity marker (`declare @pure foo: ...`, or a flag in
the Redis schema entry). On invoking a pure action, compute
`key = hash(actionPath + canonical(input))`, check Redis: hit -> return cached
value with no invocation; miss -> invoke, store with a TTL. Canonicalization is
essential so `{a:1,b:2}` and `{b:2,a:1}` hash identically — exactly where
captured input types/shapes (see the enabler section) give you a canonical
serialization.

**Challenges.** Purity is a trust assumption; a mislabeled impure action would
return stale or wrong results, so purity must be explicit opt-in, never inferred.
Cache eviction and TTL policy (borrow Malancioiu's dynamic-TTL scheme). Does
nothing for unique-input workloads, so it is workload-dependent.

**Measurement.** A workflow with repeated pure calls (a map where elements share
sub-results); report cache hit rate, invocations issued, and latency/cost with
caching off vs on.

**Effort / feasibility.** High impact, feasible. Strongest fit with existing
infrastructure.

## 4. Common Subexpression Elimination (DAG node deduplication)

**Concept.** A compile-time pass that detects structurally-identical
sub-expressions (same operation, same input nodes) and computes them once,
sharing the result. It turns the AST *tree* into a true *DAG* with shared nodes
(hash-consing / maximal sharing).

**Why it helps Dagular.** Today `f(g(x), g(x))` has two `g(x)` subtrees and runs
`g` twice at runtime. CSE merges them into one node feeding two consumers, so `g`
runs once. It is the static, compile-time complement to memoization (#3): CSE
catches *syntactic* duplicates for free at compile time (no Redis round-trip, no
runtime cost); memoization catches *dynamic* duplicates (same value arriving by
different paths) at runtime. Together they cover both cases. A smaller shared DAG
also makes every downstream pass (fusion, scheduling) operate on a cleaner graph.

**How it would work.** After parsing, traverse bottom-up maintaining a map from a
node's structural hash (operator + canonical IDs of its children) to a canonical
node; when a structurally-identical node reappears, reuse the canonical one. For
the runtime to evaluate a shared node only once, the interpreter needs a memo
table keyed by node identity so the shared node's `Future` is computed a single
time and handed to all consumers.

**Challenges.** Soundness: must not merge calls to impure or non-deterministic
actions (two `random()` calls are legitimately different), so it depends on
purity information like #3. The interpreter currently evaluates per-AST-node;
sharing requires the memo table.

**Measurement.** Programs with redundant sub-expressions; report AST node count
and action-invocation count before/after, and the resulting latency reduction.

**Effort / feasibility.** Medium impact, feasible; elegant compile-time pass.

## 5. Critical-path-aware scheduling (makespan minimization)

**Concept.** When more nodes are ready to run than the concurrency budget allows,
run the ones on the *longest remaining dependency chain* first, since those
determine total completion time.

**Why it helps Dagular.** Future-based execution parallelizes, but under a
concurrency cap (you cannot fire everything at once on a real cluster), *order*
determines makespan. Classic DAG list-scheduling by "bottom level" (longest
weighted path to a sink) is near-optimal for minimizing total time. Dagular has
the full DAG statically, so it can compute each node's bottom-level at compile
time — and weight edges by *historical action durations* pulled from OpenWhisk's
activation records (data you already have). Scheduling using both static graph
shape and learned timing is a genuinely Dagular-specific capability.

**How it would work.** Compile-time: annotate each node with its bottom-level
using moving-average durations per action. Runtime: replace the naive
`Future.sequence` with an explicit priority ready-queue that, under a concurrency
limit, always dispatches the highest-bottom-level ready node first.

**Challenges.** Duration estimates are noisy (cold-start variance) — use moving
averages and treat them as hints. The current runtime delegates scheduling to the
Scala executor, so an explicit scheduler must be introduced. Only matters under
resource constraints; with unlimited parallelism it is a no-op.

**Measurement.** Wide workflows under a fixed concurrency limit; compare makespan
with FIFO vs critical-path ordering across graph shapes.

**Effort / feasibility.** Medium impact, medium effort.

---

# Part II — Compile-time and toolchain quick wins

Lower-ceiling but cheap to ship; good "polish" items and small thesis sections.

## 6. Batched action-existence validation

**Concept.** The pre-deployment validator currently issues one OpenWhisk REST
call per distinct referenced action. Replace the N round-trips with a single
batched query (or fetch the namespace action list once and check membership
locally).

**Why it helps.** For a 50-action workflow, validation is 50 sequential REST
round-trips today — easily the slowest part of `wsk dag deploy`. One call makes
it near-instant.

**How it would work.** In `validateReferencedActions` (Go side, `dag.go`), fetch
`Client.Actions.List` once and check the referenced set against it in memory,
instead of calling `Client.Actions.Get` per action.

**Challenges.** Listing is paginated; for namespaces with many actions you may
need a couple of list calls — still far fewer than per-action gets. Package-scoped
actions need the path-normalization logic kept consistent.

**Measurement.** Time `wsk dag deploy` for workflows referencing 1, 10, 50
actions, before vs after.

**Effort / feasibility.** Low effort, immediate win.

## 7. Local schema cache for repeated compiles

**Concept.** During iterative development the same action's schema is fetched from
Redis many times. Add a per-process LRU cache (short TTL) so repeated
`wsk dag compile` runs avoid the Redis chatter.

**Why it helps.** Makes the inner edit/compile loop near-instant and reduces load
on the shared Redis instance.

**How it would work.** Wrap the Redis schema lookups (in `loadTypeSchemas` /
`redis.go`) with an in-memory map keyed by action path, invalidated after a short
TTL or on explicit `wsk dag types` mutations.

**Challenges.** Staleness if another process updates a schema mid-session; a short
TTL plus invalidation on local writes keeps it safe.

**Measurement.** Time repeated compiles of the same program with the cache off vs
on.

**Effort / feasibility.** Low effort.

## 8. Constant folding and dead-code elimination

**Concept.** Fold compile-time-constant expressions (`1 + 2` -> `3`,
`not true` -> `false`) and drop unreachable branches (an `if` with a literal
boolean condition) and invocations whose results are never used.

**Why it helps.** Shrinks the AST so the runtime does strictly less work, and
removes pointless action invocations (the expensive thing) when a result is
discarded.

**How it would work.** A compile-time AST pass after parsing: evaluate pure
constant sub-trees; prune the untaken side of constant `if`s; mark-and-sweep
nodes whose values do not flow into the program's result or any side-effecting
invocation.

**Challenges.** Dead-code elimination must not remove invocations kept for their
*side effects* — only those provably unused and pure. Ties to purity info.

**Measurement.** AST node and invocation counts before/after on programs with
foldable constants and unused results.

**Effort / feasibility.** Low-to-medium effort.

## 9. DAG visualization

**Concept.** A subcommand (`wsk dag visualize foo.dag --output foo.svg`) that
renders the compiled AST/DAG as a Graphviz or Mermaid diagram.

**Why it helps.** Not a runtime speedup but a large *developer-efficiency* win: it
makes the parallelism in a program visible and exposes accidental serializations
(places where a spurious data dependency forces sequential execution that could
have been parallel). Excellent demo and defense material — a visual figure of "the
graph your code became."

**How it would work.** Walk the JSON AST and emit DOT/Mermaid: nodes for
operations/invocations, edges for data dependencies; colour invocation nodes
distinctly; optionally annotate with inferred types.

**Challenges.** Laying out large graphs readably; Graphviz handles this well.

**Measurement.** Qualitative (clarity), plus it doubles as a debugging aid for
the other optimizations (visualize before/after a fusion or CSE pass).

**Effort / feasibility.** Low-to-medium effort; high demonstrative value.

---

# Part III — Type-system extensions (your contribution's own runway)

These extend the gradual type checker / Redis schema store you built. They are
primarily about *correctness and expressiveness*, but several also *enable* the
Part I optimizations.

## 10. Capture action return types (close the "wires" gap)

**Concept.** The schema store currently learns *parameter* types from literal
arguments. It does not learn *return* types. Extend it to record return types so
the checker can verify action-to-action data flow.

**Why it helps.** This is the most important correctness gap. In a DAG the whole
point is wiring one action's output into another's input
(`let p = getProfile(id); sendEmail(to: p)`). Today that internal "wire" cannot be
type-checked because the type of `p` (a return value) is unknown. Capturing return
types turns the system from a *leaf-checker* (it checks the literal inputs at the
boundaries) into a full *data-flow checker* (it checks the edges of the graph).
It is also an enabler: knowing shapes powers canonical input hashing for
memoization (#3) and fusion-compatibility decisions (#1).

**How it would work.** Two sources: (a) inspect the first observed return value of
a successful deployment/invocation via the OpenWhisk activation log and record its
shape; and/or (b) extend `declare` syntax with a structured return shape rather
than a single primitive. Store return shapes in the Redis schema entry alongside
parameters.

**Challenges.** A single observed return value may not capture all variants (an
action that sometimes returns one shape, sometimes another); treat observations as
hints and union them over time. Activation-log inspection needs read access and
careful parsing.

**Measurement.** Inject type errors on internal wires (output of A mis-fed to B);
report how many are now caught at compile time that previously were not.

**Effort / feasibility.** Medium effort; highest-value single feature. The
foundational enabler for several Part I ideas.

## 11. Richer types: records, sums, generics

**Concept.** Move beyond flat primitives + `any` to structured record types
(named fields with types), discriminated unions / sum types
(`Success | Failure`), and parametric/generic containers (`array<T>`).

**Why it helps.** Real workflow payloads are structured records and tagged
unions. Even simple record types catch a large class of "missing/mis-typed field"
bugs that flat primitives miss, and they make the `wires` checks of #10 far more
precise.

**How it would work.** Extend `inferType` and `isTypeCompatible` with structural
record/sum/generic comparison; extend `declare` syntax and the schema store
representation to express them.

**Challenges.** Type-compatibility for structural records and unions is more
involved (width/depth subtyping decisions); keep it deliberately simple to start
(exact-field records, closed unions).

**Measurement.** Bug classes caught on record/union-heavy example workflows.

**Effort / feasibility.** Medium-to-high effort; strong expressiveness gain.

## 12. Schema versioning / evolution

**Concept.** Track observation timestamps per schema entry and allow newer,
confident observations to supersede stale ones, instead of the current
monotone-only store.

**Why it helps.** Today the store only grows; if an action's signature *changes*,
an old (now-incorrect) entry persists and causes false type errors. Versioning
lets the store track reality over time.

**How it would work.** Add per-parameter observation metadata (timestamp, count,
source) to the Redis entry; a supersede policy (e.g., a newer type observed N
times overrides an older one) resolves conflicts.

**Challenges.** Deciding when to trust a new observation over an old one without
flapping; a confidence threshold handles it.

**Measurement.** Simulate a signature change; verify the store converges to the
new type and stops emitting false errors.

**Effort / feasibility.** Medium effort; correctness/robustness improvement.

---

# Part IV — Platform synergies (no Dagular language change required)

These improve efficiency by cooperating with the OpenWhisk platform, using
Dagular's static graph knowledge.

## 13. Graph-aware pre-warming

**Concept.** When a workflow is deployed or invoked, inspect the AST to determine
which actions will be called, and pre-warm their containers ahead of need.

**Why it helps.** Dagular knows *statically* which actions a workflow will invoke
— information the platform's reactive pre-warming lacks. Pre-warming the predicted
set collapses cold-start latency on the critical path. Composes directly with
Malancioiu's caching layer.

**How it would work.** On invocation, walk the AST, collect the referenced action
set (you already have `extractActionInvocations`), and issue warm-up signals
(no-op invocations or platform pre-warm hints) for them, prioritized by
critical-path position (#5).

**Challenges.** Over-warming wastes resources; warm only what the graph will
actually reach (respect `if` branches — warm both sides only if cheap, otherwise
warm lazily as the condition resolves).

**Measurement.** End-to-end latency of a cold workflow with pre-warming off vs on.

**Effort / feasibility.** Medium effort; depends on platform warm-up hooks.

## 14. Co-scheduling dependent actions on the same invoker

**Concept.** If B always consumes A's output, ask the OpenWhisk scheduler to place
A and B on the same invoker, so the intermediate result never crosses the network.

**Why it helps.** Eliminates inter-invoker network transfer for tightly-coupled
edges — a complement to fusion (#1) for cases where fusion is not possible (e.g.,
cross-language pairs that still benefit from locality).

**How it would work.** Emit placement hints derived from the graph's edges; the
invoker-side scheduler honours them as soft constraints.

**Challenges.** Requires modifying OpenWhisk's scheduling layer (significant
engineering); hints must be soft to avoid load imbalance.

**Measurement.** Latency of tightly-coupled A->B pairs with and without
co-location.

**Effort / feasibility.** High effort (platform-level); high payoff for
locality-sensitive workflows.

---

# Cross-cutting enabler: typed, purity-annotated signatures

Notice that #1 (fusion), #3 (memoization), and #4 (CSE) all depend on knowing
which actions are *pure*, and #3 additionally needs *canonical input hashing*
that benefits from known input shapes; #1 benefits from knowing action
languages/shapes. All of this is information that belongs in an enriched Redis
schema entry. **If you build one foundational thing, build typed,
purity-annotated action signatures** (a combination of #10 and a `@pure` flag) —
it then powers three of the five headline optimizations.

---

# Summary table

| # | Idea | Layer | Impact | Effort | Thesis fit |
|---|------|-------|--------|--------|------------|
| 1 | Action fusion | runtime/compile | Very high | Hard | Paper-worthy |
| 2 | Bounded-parallelism map | runtime | High | ~1 week | Build first |
| 3 | Memoization via Redis | runtime | High | Medium | Reuses your infra |
| 4 | Common Subexpression Elimination | compile | Medium | Medium | Elegant |
| 5 | Critical-path scheduling | runtime | Medium | Medium | Solid |
| 6 | Batched action validation | compile/toolchain | Low | Low | Quick win |
| 7 | Local schema cache | toolchain | Low | Low | Quick win |
| 8 | Constant folding + DCE | compile | Low | Low-Med | Quick win |
| 9 | DAG visualization | toolchain/DX | Low (perf) | Low-Med | Great demo |
| 10 | Capture return types | type system | High (correctness) | Medium | Strongest feature |
| 11 | Richer types | type system | Medium-High | Med-High | Expressiveness |
| 12 | Schema versioning | type system | Medium | Medium | Robustness |
| 13 | Graph-aware pre-warming | platform | Medium-High | Medium | Synergy |
| 14 | Co-scheduling on invoker | platform | Medium-High | High | Synergy |

---

# Recommended roadmap

- **Build before the defense (one measured result + one infra showcase):**
  - #2 Bounded-parallelism map — high impact, ~1 week, unmistakable before/after.
  - #3 Memoization on top of the existing Redis store — showcases your own
    infrastructure and ties to the group's cold-start work.
- **Foundational enabler to do alongside:** #10 + `@pure` flag (typed,
  purity-annotated signatures), which unlocks #1, #3, #4.
- **Quick polish wins if time allows:** #6, #7, #8, #9.
- **Write up as Future Work / follow-up paper:** #1 fusion, #4 CSE, #5
  critical-path scheduling, #13/#14 platform synergies, #11/#12 type-system
  extensions.
