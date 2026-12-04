# consistency-lab

A hands-on lab for distributed **consistency models**. It runs a replicated key-value store under
five replication protocols (plus CRDTs) on a deterministic network simulator, injects faults,
records what clients saw, and then **checks which guarantees actually held**. When a guarantee
breaks, the checker names it and prints a minimal counter-example taken from the history.

```
$ go run ./cmd/lab -mode=quorum-rr -faults=crash -seed=27
...
  FAIL  linearizability
        key "x": no single order of these 4 ops respects both real-time order and register semantics
        p1  write(x, 7)            [ 109ms ..  133ms]
        p3  write(x, 11)           [ 259ms .. ??    ] timed out
        p2  read(x) -> 11          [ 287ms ..  297ms]
        p2  read(x) -> 7           [ 304ms ..  308ms]
```

Same quorums, same seed, but with synchronous write-back on reads (`-mode=quorum`): `PASS`.

- Standard library only, Go 1.23.
- Every run is reproducible from its seed. There are no goroutines, sockets or sleeps in the core,
  so a failing seed fails the same way on every machine.
- The tests are the experiments: each claim in this README is an assertion in `lab/lab_test.go`.

---

## Contents

- [Quick start](#quick-start)
- [The models, precisely](#the-models-precisely)
- [What the lab implements](#what-the-lab-implements)
- [What each mode costs](#what-each-mode-costs)
- [CAP and PACELC](#cap-and-pacelc)
- [Why plain quorums are not linearizable](#why-plain-quorums-are-not-linearizable)
- [Anomaly gallery](#anomaly-gallery)
- [The guarantee matrix](#the-guarantee-matrix)
- [How the checkers work](#how-the-checkers-work)
- [How this relates to real systems](#how-this-relates-to-real-systems)
- [Limitations](#limitations)
- [How this was built](#how-this-was-built)

## Quick start

With Go installed:

```sh
go test -race ./...
go run ./cmd/lab -mode=quorum -faults=partition -seed=42
go run ./cmd/lab -mode=eventual -faults=skew -seed=3 -v     # -v prints the whole history
go run ./cmd/lab -matrix -seeds=100                         # every mode x every fault, 100 seeds each
```

Without Go, through Docker:

```sh
docker run --rm -v "$PWD":/src -w /src golang:1.23 go test -race ./...
docker run --rm -v "$PWD":/src -w /src golang:1.23 go run ./cmd/lab -mode=quorum -faults=partition -seed=42
```

| Flag | Values |
|---|---|
| `-mode` | `quorum`, `quorum-rr`, `sequential`, `causal`, `eventual`, `crdt` |
| `-faults` | comma-separated list: `none`, `partition`, `skew`, `lossy`, `crash`, `all` |
| `-seed` | any integer |
| `-clients`, `-ops` | workload size (default 3 clients x 20 ops over keys `x`, `y`) |

Faults:

| Fault | What it does |
|---|---|
| `partition` | from 150 ms to 450 ms, `{r0, c0}` is cut off from `{r1, r2, c1, c2}`; messages in flight are lost too |
| `skew` | each replica's wall clock is offset by a seeded amount in ±200 ms |
| `lossy` | 5 % message loss and 1-60 ms latency, so messages between the same pair reorder freely |
| `crash` | in quorum modes, 30 % of writes crash their coordinating client after the new version reached one replica |

Layout:

```
sim/        deterministic simulator: virtual clock, event queue, seeded delays/drops/partitions, clock skew
history/    the record of what clients observed: invoke / ok / timeout, with virtual timestamps
check/      linearizability, sequential, causal, read-your-writes, monotonic reads, lost updates
kv/         replicated register store: quorum (ABD), quorum-rr, sequential, causal, eventual (LWW)
crdt/       G-Counter, PN-Counter, OR-Set, LWW-Register, with merge laws tested as properties
lab/        workload, fault injection, experiments (lab_test.go), report and matrix
cmd/lab/    the CLI
```

## The models, precisely

A *history* is the set of operations clients issued, each with an invocation time, a response time
(or none, if the client gave up) and a result. A consistency model is a predicate over histories.
Every write in the lab writes a unique value, so each read identifies exactly which write it saw.
Definitions are for read/write registers.

**Linearizability** (Herlihy & Wing, 1990). There is a single total order of all completed
operations (plus any subset of the incomplete ones) such that
1. it is *legal*: every read returns the value of the latest write before it in the order, and
2. it *respects real time*: if operation `a` returned before operation `b` was invoked, `a` comes
   before `b`.

Equivalently, each operation appears to take effect atomically at some instant between its
invocation and its response. Linearizability is *local*: a history is linearizable if and only if
the sub-history of each object is.

**Sequential consistency** (Lamport, 1979). There is a single legal total order of all operations
that respects each process's *program order*. Real time between different processes does not
matter: a read may return a stale value as long as everyone could agree on one order that explains
it. Unlike linearizability, it is **not** local. The store-buffer litmus test (each process writes
its own key, then reads the other's, and both read the initial value) is fine per key and impossible
as a whole (`TestStoreBufferIsCausalButNotSequential`).

**Causal consistency** (Ahamad et al., 1995). Define *causal order* as
`co = (program order ∪ reads-from)+`: an operation causally precedes everything later in its own
process, and a write causally precedes every read that returned it, transitively. Each process must
see a legal order of all writes (plus its own reads) that respects `co`. Concurrent writes, those
not ordered by `co`, may be seen in different orders by different processes. *Causal+*
(Lloyd et al., 2011) adds convergence: replicas resolve concurrent writes the same way.

**PRAM** (Lipton & Sandberg, 1988). Every process sees the writes of each other process in the
order that process issued them. Nothing more: writes of different processes may interleave
differently for different observers.

**Session guarantees** (Terry et al., 1994), each per client session:
- *Read your writes (RYW)*: a read reflects every earlier write of the same session.
- *Monotonic reads (MR)*: successive reads reflect a non-decreasing set of writes.
- *Monotonic writes*: a session's writes are applied everywhere in the order issued.
- *Writes follow reads*: a write is ordered after the writes whose effects the session had read.

PRAM is equivalent to RYW + MR + monotonic writes, and causal consistency to PRAM + writes follow
reads (Brzeziński, Sobaniec & Wawrzyniak, 2003-2004).

**Eventual consistency** (Terry et al., 1994; Vogels, 2009). If writes stop, all replicas
eventually converge to the same state. It is a *liveness* property. It says nothing about what a
read returns before then. **Strong eventual consistency** (Shapiro et al., 2011) adds a safety
property: any two replicas that have received the same set of updates are in the same state. CRDTs
provide it.

The strength hierarchy (each level implies the ones below it):

```
linearizable            one order, consistent with real time
     │  drop real time
sequential              one order, consistent with each process's program order
     │  drop the single global order; keep only causality
causal                  = PRAM + writes-follow-reads
     │
PRAM / sessions         = read-your-writes + monotonic reads + monotonic writes
     │
eventual                convergence once writes stop (a liveness property)
```

Strictly, eventual consistency is orthogonal: a causally consistent system need not converge,
which is why causal+ exists. Each implication is also one-way. The [matrix](#the-guarantee-matrix)
shows real histories that are sequential but not linearizable, and causal but not sequential.

## What the lab implements

| Mode | Protocol | Intended guarantee |
|---|---|---|
| `quorum` | Multi-writer **ABD** (Attiya, Bar-Noy & Dolev, 1995). N=3, R=W=2. A write queries a quorum for the highest version, then stores `(ts+1, writer, seq)` at a quorum. A read queries a quorum, takes the highest version and **writes it back to a quorum before returning**. If every reply already agreed, the write-back is skipped. | linearizable |
| `quorum-rr` | The same quorums, but a read returns at once and repairs stale replicas in the background (Dynamo-style asynchronous read repair). | eventually consistent reads, *not* linearizable |
| `sequential` | A sequencer (replica 0) assigns every write a slot in one log. All replicas apply the log in order and pull missing slots (anti-entropy). Reads are served by the client's fixed home replica. A write is acknowledged once the home replica has applied it (Attiya & Welch's "local read" algorithm). | sequential |
| `causal` | Vector clocks per replica and **causal delivery**: a remote write is applied only after everything it depends on. Clients carry a **session token** (the vector clock of their causal past), and a replica serves a request only once it has caught up with the token. Concurrent writes are ordered by `(sum(vc), origin)`, which extends causality, so replicas converge (causal+). Clients may use any replica. | causal+, RYW, MR |
| `eventual` | Any replica accepts a write, stamps it with **its own wall clock** and acknowledges at once. Replicas exchange state every 40 ms. The highest timestamp wins (LWW). Clients use any replica and have no session. | convergence only |
| `crdt` | Each replica holds a PN-Counter, an OR-Set and, for contrast, a counter kept as an LWW register updated by read-modify-write. Any replica accepts any update; replicas gossip full state every 40 ms. | strong eventual consistency |

In the async modes, replication is lazy (every 40 ms) on purpose, so that replication lag is visible.

The CRDTs (`crdt/`) are state-based. Each `Merge` is a lattice join, and the tests check it is
**commutative, associative and idempotent**, and that merging never loses state, on 500 randomly
generated executions per type. That property is why replicas may exchange state in any order, any
number of times, over a lossy network, and still converge.

## What each mode costs

Measured by the lab (mean virtual latency over seeds 1-20, no faults; one-way delay is uniform
1-10 ms, so one round trip is about 11 ms). Availability is for client `c0` while it is on the
minority side of the partition.

| Mode | Read | Write | `c0` cut off with r0 (minority) | Majority side |
|---|---|---|---|---|
| `quorum` | ~11.6 ms: 1 RTT, 2 when replicas disagree | ~22 ms: 2 RTT | **unavailable** | available |
| `quorum-rr` | ~11 ms: 1 RTT | ~22 ms: 2 RTT | unavailable | available |
| `sequential` | ~11 ms: local | ~22 ms: via sequencer | available (it holds the sequencer) | reads only; writes block |
| `causal` | ~15 ms: may wait for the replica to catch up with the token | same | **blocked** if its token is ahead of r0 | available |
| `eventual` | ~11 ms: local | ~11 ms: local | available | available |
| `crdt` | n/a | ~11 ms: local | available | available |

Two results are worth noticing:

- **Causal is not "always available".** A client that roamed to r1 before the partition carries a
  token r0 has not reached. Cut off with r0, it must wait until the partition heals. The guarantee
  is *sticky availability* (Bailis et al., *Highly Available Transactions*, 2014): you stay
  available as long as you stay with replicas that hold your causal past. Systems such as COPS pin
  clients to their local datacenter for this reason.
- **Sequential mode puts availability wherever the sequencer is.** That is a single point of
  failure, not a quorum. A real system would replicate the log with consensus (Raft or
  Multi-Paxos), and then it would be unavailable on the minority side, like `quorum`.

## CAP and PACELC

**CAP** in its proven form (Gilbert & Lynch, 2002): in an asynchronous network that can partition,
no system can guarantee both **linearizability** and **availability**, where availability means
that every request received by a non-failing node eventually gets a response. "C" in CAP means
linearizability, not ACID consistency, and the theorem only has force during a partition.

**PACELC** (Abadi, 2012) completes the picture: if there is a **P**artition, choose
**A**vailability or **C**onsistency; **E**lse, choose **L**atency or **C**onsistency. The second
half applies every day.

| Mode | P: A or C? | E: L or C? |
|---|---|---|
| `quorum` | PC (minority side times out) | EC (2 RTT writes, reads up to 2 RTT) |
| `sequential` | PC for writes away from the sequencer | EC for writes, EL for reads |
| `causal` | PA for sticky clients only | EL (local, plus waits for causal catch-up) |
| `eventual`, `crdt` | PA | EL |

Mahajan, Alvisi & Dahlin (2011) sharpen this: in their model, no consistency stronger than
real-time causal consistency can be both always-available and convergent. Causal is the strongest
model you can offer without giving up availability. That makes it the interesting boundary to
study.

## Why plain quorums are not linearizable

`R + W > N` ensures every read quorum *intersects* every write quorum. That is necessary for
linearizability but not sufficient. Intersection says a read will *see* the latest *completed*
write. It says nothing about a write that is still in flight, or whose writer crashed after
reaching only one replica:

```
r0: x=7          r1: x=7          r2: x=11   ← a writer crashed after reaching r2 only
read A asks {r1, r2}  → sees 11, returns 11      (repair of r1 sent in the background)
read B asks {r0, r1}  → r1 not repaired yet → returns 7
```

Read A returned before read B began. So A's "11" must precede B, yet B observes the older 7. No
single order fits: this is a **new-old inversion**. Asynchronous read repair only narrows the
window. ABD closes it: a read does not return until the value it is about to return is stored at a
quorum, so every later quorum intersects a replica that has it. Writes use the same two phases.
They first learn the highest timestamp from a quorum, so a newer write always gets a larger one.

The `crash` fault also found a bug in this lab's first ABD version. Versions were
`(timestamp, writerID)`. A client that crashed mid-write, then came back and read a quorum that
missed its partial write, could mint the *same* `(timestamp, writerID)` for a different value.
Seed 25 produced a non-linearizable ABD history. ABD needs every write tag to be unique, so the tag
is now `(timestamp, writerID, writerSeq)`. The comment on `kv.Version` records this. This is the
point of model-checking a protocol rather than eyeballing it.

## Anomaly gallery

Every entry reproduces exactly from its seed. Output is trimmed to the relevant verdict.

**1. Quorum + write-back survives a partition; the minority side loses availability.**

```
$ go run ./cmd/lab -mode=quorum -faults=partition -seed=42
availability (during partition): c0 0/1 ok (0%), other clients 19/19 ok (100%)
  PASS  linearizability
```

**2. New-old inversion without write-back.** (Shown at the top.) `-mode=quorum-rr -faults=crash -seed=27`
also fails monotonic reads and causal consistency. `-mode=quorum` on the same seed passes
everything.

**3. Sequential, not linearizable: a stale read from a lagging home replica.**

```
$ go run ./cmd/lab -mode=sequential -faults=partition -seed=1
  FAIL  linearizability
        key "x": no single order of these 3 ops respects both real-time order and register semantics
        p0  write(x, 9)            [ 109ms ..  122ms] @r0
        p0  write(x, 17)           [ 413ms ..  431ms] @r0
        p5  read(x) -> 9           [ 467ms ..  478ms] @r1
  PASS  sequential consistency
```

r1 had not yet caught up after the heal. Placing the read before the write of 17 explains it,
which sequential consistency allows and linearizability does not.

**4. Causal, not sequential.**

```
$ go run ./cmd/lab -mode=causal -seed=18
  FAIL  sequential consistency
        no interleaving of these 7 ops that keeps each process's program order explains every read
        p1  write(y, 11)           [ 144ms ..  162ms] @r1
        p0  write(x, 12)           [ 155ms ..  178ms] @r0
        p1  write(y, 13)           [ 207ms ..  220ms] @r0
        p2  write(x, 14)           [ 220ms ..  230ms] @r2
        p1  read(x) -> 12          [ 230ms ..  257ms] @r1
        p2  read(y) -> 11          [ 235ms ..  243ms] @r2
        p1  read(x) -> 14          [ 273ms ..  279ms] @r2
  PASS  causal consistency
```

p1 reads x=12 and then x=14, so in any single order the write of 14 comes after p1's read of 12,
and therefore after p1's earlier write y=13. p2 reads y right after writing 14, so that read also
comes after y=13, yet it returns the older 11. No interleaving works. Causal consistency allows
this: nothing p2 had observed depends causally on y=13, so p2 may still see 11.

**5. Eventual without sessions: a client misses its own write.**

```
$ go run ./cmd/lab -mode=eventual -seed=1
  FAIL  read-your-writes
        p0 wrote 12 to "x", then read back 7
        p0  write(x, 7)            [  95ms ..  106ms] @r0
        p0  write(x, 12)           [ 136ms ..  145ms] @r1
        p0  read(x) -> 7           [ 155ms ..  167ms] @r2
  FAIL  monotonic reads
        p1 read 14 from "y", then later read the older 10
```

`-mode=causal -seed=1` runs the same workload with session tokens and passes both checks.

**6. Last-writer-wins under clock skew loses an acknowledged update.**

```
$ go run ./cmd/lab -mode=eventual -faults=skew -seed=3
3 replicas, 3 clients x 20 ops, clock skew [133 7 143] ms
  FAIL  no lost updates
        replicas settled on "y" = 24, discarding the acknowledged, causally later write 28
        p1  write(y, 24)           [ 329ms ..  339ms] @r2
        p1  write(x, 26)           [ 352ms ..  362ms] @r1
        p1  write(y, 28)           [ 377ms ..  385ms] @r1
  PASS  convergence
```

The same client wrote 24 through r2 (clock +143 ms) and, 48 ms later, 28 through r1 (clock +7 ms).
28 carries the smaller timestamp, so every replica converges on 24. The store *converges*, to the
wrong value. `kv.TestLWWLosesTheLaterWriteUnderSkew` replays this step by step.

**7. CRDTs converge after a heal; a read-modify-write LWW counter does not count.**

```
$ go run ./cmd/lab -mode=crdt -faults=partition -seed=1
final state: hits=21 naive-counter=3
  PASS  convergence
  PASS  no lost updates (PN-Counter)
  FAIL  no lost updates (LWW read-modify-write counter)
        final value 3, but acknowledged increments and decrements sum to 21
  PASS  acknowledged adds survive (OR-Set)
```

## The guarantee matrix

`go run ./cmd/lab -matrix -seeds=100` runs every register mode under each single fault for seeds
1-100. A cell shows `ok` if no seed violated the property, otherwise `violations/100 (first
failing seed)`.

```
mode        faults     linearizable  sequential    causal        RYW           MR            no-lost-upd   converges
quorum      none       ok            ok            ok            ok            ok            ok            n/a
quorum      partition  ok            ok            ok            ok            ok            ok            n/a
quorum      skew       ok            ok            ok            ok            ok            ok            n/a
quorum      lossy      ok            ok            ok            ok            ok            ok            n/a
quorum      crash      ok            ok            ok            ok            ok            ok            n/a
quorum-rr   none       ok            ok            ok            ok            ok            ok            n/a
quorum-rr   partition  ok            ok            ok            ok            ok            ok            n/a
quorum-rr   skew       ok            ok            ok            ok            ok            ok            n/a
quorum-rr   lossy      ok            ok            ok            ok            ok            ok            n/a
quorum-rr   crash      3/100 (s27)   2/100 (s27)   1/100 (s27)   ok            2/100 (s27)   ok            n/a
sequential  none       1/100 (s94)   ok            ok            ok            ok            ok            ok
sequential  partition  90/100 (s1)   ok            ok            ok            ok            ok            ok
sequential  skew       ok            ok            ok            ok            ok            ok            ok
sequential  lossy      3/100 (s56)   ok            ok            ok            ok            ok            ok
sequential  crash      1/100 (s94)   ok            ok            ok            ok            ok            ok
causal      none       96/100 (s1)   3/100 (s18)   ok            ok            ok            ok            ok
causal      partition  98/100 (s1)   3/100 (s35)   ok            ok            ok            ok            ok
causal      skew       99/100 (s1)   6/100 (s46)   ok            ok            ok            ok            ok
causal      lossy      48/100 (s1)   1/100 (s77)   ok            ok            ok            ok            ok
causal      crash      96/100 (s1)   3/100 (s18)   ok            ok            ok            ok            ok
eventual    none       100/100 (s1)  94/100 (s1)   80/100 (s1)   74/100 (s1)   24/100 (s1)   ok            ok
eventual    partition  100/100 (s1)  92/100 (s1)   80/100 (s2)   77/100 (s3)   12/100 (s2)   ok            ok
eventual    skew       100/100 (s1)  98/100 (s1)   97/100 (s1)   97/100 (s1)   9/100 (s8)    44/100 (s3)   ok
eventual    lossy      79/100 (s1)   54/100 (s1)   44/100 (s4)   41/100 (s6)   6/100 (s4)    ok            ok
eventual    crash      100/100 (s1)  94/100 (s1)   80/100 (s1)   74/100 (s1)   24/100 (s1)   ok            ok
```

How to read it:
- Each mode holds exactly the guarantees it claims, under every fault, and loses the next stronger
  one. This is the hierarchy, measured.
- `crash` only affects the quorum modes. Elsewhere a client sends a single message, so a mid-write
  crash looks the same as a timeout.
- `quorum-rr` fails on only ~3 % of seeds. The inversion needs a partial write, a read that sees it,
  and a second read that starts within milliseconds and misses both the partial write and the
  repair. Rare, timing-dependent anomalies like this are exactly the ones that pass code review and
  normal testing.
- LWW loses updates **only** with skew. With synchronised clocks, a causally later write also has a
  later timestamp.
- `ok` means "not observed in 100 seeds". For `quorum` that is consistent with a proof (ABD is
  proven linearizable); for the others it is evidence, not proof.

## How the checkers work

All checkers read only the `History`, never replica state (except the converged final value used
for the lost-update check).

- **Linearizability**: the Wing & Gong search with Lowe's memoisation, the approach behind Knossos
  and Porcupine. At each step it may place any remaining operation whose invocation is not after the
  earliest response among the remaining operations. It applies that operation to a sequential
  register and backtracks on a mismatched read. A `(set of placed ops, register value)` pair that
  has already failed is never explored again. Two sound reductions keep it fast: a read that
  matches the current value is placed at once without branching, and timed-out writes nobody read
  are dropped. Because linearizability is local, each key is checked separately. A timed-out write
  has an unknown outcome, so it may take effect at any point after its invocation, or never.
- **Sequential consistency**: the same search without real time. Each process's ops are placed in
  program order, so the state is "how far each process has got + current values". It runs over all
  keys at once, because SC is not local. If the history is linearizable, SC is reported as implied.
- **Causal**: builds `co = (po ∪ rf)+` and looks for the four bad patterns of Bouajjani, Enea,
  Guerraoui & Hamza (*On verifying causal consistency*, POPL 2017) that are defined on `co`:
  CyclicCO, ThinAirRead, WriteCOInitRead and WriteCORead. The last means a read returned `w1` even
  though some `w2` to the same key with `w1 →co w2 →co read` exists.
- **Read-your-writes / monotonic reads**: per-process special cases of the above. MR additionally
  flags A → B → A flip-flops: with unique values, a superseded version cannot come back.
- **No lost updates**: the value replicas converged on must not causally precede another
  acknowledged write to the same key.
- **Minimal counter-examples**: on failure, the checker greedily deletes operations while the
  history still fails. Deleting a write also deletes the reads that saw it, so the shrink cannot
  collapse into a trivial "read of a value nobody wrote". The result is typically 2-5 operations.

Checking linearizability and SC is NP-complete in general (Gibbons & Korach, 1997), so each search
has a state budget. Past it the verdict is `????` (unknown) rather than a guess. None of the
matrix runs above reaches it.

## How this relates to real systems

Each comparison below is intentionally narrow. The lab models one idea from each system, not the
system.

- **Dynamo-style quorums** (DeCandia et al., 2007; Riak; Cassandra). `quorum-rr` is the core read
  path: N/R/W quorums and read repair. Dynamo also uses *sloppy* quorums with hinted handoff, so
  during failures R+W>N does not even guarantee intersection. Dynamo reconciles conflicts with
  vector clocks and client-side merging (siblings), not LWW. Neither is modelled here.
- **Cassandra**. Cells are reconciled by **last-write-wins on timestamps**, normally assigned by
  the coordinator's or client's clock, so `eventual` + `skew` (anomaly 6) is the relevant failure
  mode. For QUORUM reads that find disagreement, Cassandra by default performs *blocking* read
  repair to provide monotonic quorum reads, which is close to this lab's write-back. Ordering is
  still by timestamp, though, not real time. For linearizable compare-and-set, Cassandra offers
  lightweight transactions built on Paxos.
- **ABD** itself is the classic result that a linearizable register can be built from a majority
  of replicas without consensus, which is exactly why `quorum` gets no stronger than a register: no
  compare-and-set, no transactions.
- **Spanner / TrueTime** (Corbett et al., 2012). Spanner does not assume synchronised clocks. It
  *bounds* their uncertainty: TrueTime returns an interval `[earliest, latest]`. A commit waits out
  that uncertainty (commit-wait) before its effects become visible, so timestamp order matches
  real-time order. The result is external consistency, which is strict serializability across
  transactions. Contrast this with LWW here, which trusts unbounded skew and silently loses writes.
  Spanner pays for correctness with latency, the PACELC "EC" choice.
- **Session tokens in practice**. MongoDB's causally consistent sessions pass an `operationTime` /
  `clusterTime` that a node must reach before serving a read (with majority read and write
  concerns). That is the same mechanism as this lab's vector-clock token, with a scalar logical
  time in place of a vector. COPS (Lloyd et al., 2011) introduced causal+ for geo-replicated
  stores; `causal` here is a single-datacenter, vector-clock simplification of the idea.
- **CRDTs**. Riak ships CRDT data types (counters, sets, maps). Redis Enterprise Active-Active
  replication is built on CRDTs. Collaborative-editing libraries such as Automerge and Yjs use
  CRDTs, mainly *sequence* CRDTs for text and lists. This lab implements only counters, a set and a
  register, so it covers the merge-law reasoning, not text editing.
- **Checkers**. Jepsen's Knossos and the Porcupine library check linearizability with the same
  family of algorithms as `check.CheckLinearizable`. Jepsen's Elle checks transactional isolation,
  which this lab does not attempt.

## Limitations

- **Single-register semantics.** Every guarantee is about individual read/write registers. There
  are no transactions, no multi-key atomicity, and no strict serializability. The linearizability
  checker works per key (sound because of locality). That would not carry over to transactions.
- **Raft-free by design.** The sequential mode's sequencer is a single point of failure, and no
  mode uses consensus, leader election or reconfiguration. ABD's replicas never crash or lose
  state; only clients crash.
- **The causal checker is partial.** It implements the `co`-based bad patterns. The full
  characterisation of causal consistency by Bouajjani et al. adds patterns over a derived
  happens-before relation, which are not checked. A `PASS` means none of these violations was found.
  The session checkers infer version order from causality, so they are sound but not complete: two
  *concurrent* writes read in the "wrong" order are flagged only as an A → B → A flip.
- **Small, synthetic workloads.** 3 replicas, 3 clients, 60 operations, two keys. "No violation in
  100 seeds" is evidence, not proof (except where the protocol itself is proven, as ABD is).
- **Simplified fault model.** Messages are delayed, reordered, dropped and partitioned, but never
  duplicated or corrupted. Replicas do not crash or restart. Clocks are offset but do not drift.
- **Unbounded metadata.** Vector clocks, the causal replication log and OR-Set tombstones are never
  garbage-collected.

## How this was built

I wrote this while learning Go. I used AI-assisted tooling during development. I reviewed every
change, ran every experiment, and I own the design, the code and any mistakes in it. The protocols
and checkers follow the papers cited above. If you spot an error in a definition or a claim,
please open an issue.

## License

MIT © 2026 Prakash Lalwani. See [LICENSE](LICENSE).
