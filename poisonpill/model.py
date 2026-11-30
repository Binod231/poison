"""A discrete-event model of an SQS standard queue feeding a batch consumer (Lambda-style).

Semantics modelled, with the AWS documentation each rule comes from (checked 2026-11-29):

  * A consumer that receives a message and does not delete it leaves it in flight; after the
    visibility timeout the message is visible again.                       (SQS developer guide)
  * Lambda, on an invocation error, leaves the WHOLE batch in the queue "including messages that
    Lambda processed successfully", unless the function reports partial failures with
    ReportBatchItemFailures, in which case only the reported items return.   (Lambda SQS error handling)
  * maxReceiveCount is "the number of times a consumer can receive a message from a source queue
    before it is moved to a dead-letter queue".                              (SQS dead-letter queues)
  * For standard queues with maxReceiveCount > 3, a message received 3 or more times without being
    deleted is moved to the back of the queue.                               (SQS dead-letter queues)

What is NOT known and therefore parameterised: the order in which a standard queue hands messages
out again. `order` brackets it:
  fifo        returned messages keep their original place -> a failed batch re-forms identically
  shuffle     returned messages are handed out in random order -> neighbours are reshuffled
  fifo_back3  fifo, plus the documented rule: receive count >= 3 sends a message to the back
Real SQS lies somewhere in that range; the experiments report all three.

Not modelled: throttling, the batching window, long-poll timing, SQS's approximate counters, FIFO
queues, and delete-with-stale-receipt-handle errors (a late delete simply removes the message).
"""
from __future__ import annotations

import heapq
import math
import random
from dataclasses import dataclass, field

STRATEGIES = ("batch_fail", "batch_fail_idem", "partial")
ORDERS = ("fifo", "shuffle", "fifo_back3")


@dataclass
class Params:
    n: int = 5000                 # messages
    rate: float = 50.0            # Poisson arrivals per second
    workers: int = 10             # concurrent invocations
    batch: int = 10               # Lambda batch size
    window: float = 0.0           # MaximumBatchingWindowInSeconds: wait this long for a fuller batch
    visibility: float = 30.0      # seconds (the SQS default)
    max_receive: int = 3          # redrive policy maxReceiveCount
    poison_rate: float = 0.01
    median_ms: float = 80.0       # per-message processing time, lognormal
    sigma: float = 0.4
    func_timeout: float = 10.0    # seconds
    strategy: str = "batch_fail"
    order: str = "fifo"
    seed: int = 1
    # deterministic mode (used by the moto differential test)
    arrivals: list[float] | None = None
    poison_ids: set[int] | None = None


@dataclass
class Msg:
    id: int
    t_enq: float
    poison: bool
    key: float                    # ordering key for fifo-like orders
    rc: int = 0                   # receive count
    token: int = 0                # bumps on every receive; stale visibility events are ignored
    state: str = "queued"         # queued | inflight | deleted | dlq
    effects: int = 0
    t_done: float | None = None


@dataclass
class Result:
    p: Params
    msgs: list[Msg]
    invocations: int
    log: list[tuple] = field(default_factory=list)

    # ---- metrics -------------------------------------------------------------------------
    def healthy(self):
        return [m for m in self.msgs if not m.poison]

    def healthy_dlq(self) -> int:
        return sum(m.state == "dlq" for m in self.healthy())

    def poison_dlq(self) -> int:
        return sum(m.state == "dlq" for m in self.msgs if m.poison)

    def extra_effects(self) -> int:
        return sum(max(0, m.effects - 1) for m in self.healthy())

    def resolve_times(self) -> list[float]:
        """Time from enqueue until the system stops holding a healthy message: it was either
        processed and deleted, or given up on and dead-lettered. Counting dead-lettered messages
        matters: a latency over delivered messages only would hide the ones that were lost."""
        return sorted(m.t_done - m.t_enq for m in self.healthy() if m.t_done is not None)

    def pct(self, q: float) -> float:
        xs = self.resolve_times()
        return xs[min(len(xs) - 1, int(q * len(xs)))] if xs else float("nan")

    def retried(self) -> int:
        return sum(m.rc >= 2 for m in self.healthy())

    def summary(self) -> dict:
        h = len(self.healthy())
        return {
            "healthy_dlq_pct": 100.0 * self.healthy_dlq() / h if h else 0.0,
            "poison_dlq_pct": 100.0 * self.poison_dlq() / max(1, len(self.msgs) - h),
            "retried_pct": 100.0 * self.retried() / h if h else 0.0,
            "extra_effects_per_1k": 1000.0 * self.extra_effects() / h if h else 0.0,
            "p50_s": self.pct(0.50), "p99_s": self.pct(0.99),
            "invocations_per_1k": 1000.0 * self.invocations / len(self.msgs),
        }


def simulate(p: Params) -> Result:
    rnd = random.Random(p.seed)
    mu = math.log(p.median_ms / 1000.0)

    # ---- workload ----
    if p.arrivals is not None:
        times = list(p.arrivals)
    else:
        t, times = 0.0, []
        for _ in range(p.n):
            t += rnd.expovariate(p.rate)
            times.append(t)
    msgs = [Msg(i, t, (i in p.poison_ids) if p.poison_ids is not None else (rnd.random() < p.poison_rate), float(i))
            for i, t in enumerate(times)]
    cost = [rnd.lognormvariate(mu, p.sigma) for _ in msgs]   # per-message processing time, fixed per message

    heap: list[tuple] = []
    seq = 0

    def push(t, kind, payload):
        nonlocal seq
        seq += 1
        heapq.heappush(heap, (t, seq, kind, payload))

    for m in msgs:
        push(m.t_enq, "arrive", m)

    visible: list[Msg] = []
    free = p.workers
    flush_at: float | None = None   # when the batching window closes for the current partial batch
    next_key = float(len(msgs))      # keys beyond every enqueue sequence = "back of the queue"
    invocations = 0
    log: list[tuple] = []

    def to_dlq(m: Msg, now: float):
        m.state = "dlq"
        m.t_done = now
        log.append((now, "dlq", m.id))

    def requeue(m: Msg, now: float):
        """Message becomes visible again (or goes to the DLQ if it used up its receives)."""
        nonlocal next_key
        if m.rc >= p.max_receive:
            to_dlq(m, now)
            return
        m.state = "queued"
        if p.order == "fifo_back3" and p.max_receive > 3 and m.rc >= 3:
            m.key = next_key
            next_key += 1
        visible.append(m)

    def take_batch() -> list[Msg]:
        if p.order == "shuffle":
            rnd.shuffle(visible)
            batch = [visible.pop() for _ in range(min(p.batch, len(visible)))]
        else:
            visible.sort(key=lambda x: x.key)
            batch, rest = visible[:p.batch], visible[p.batch:]
            visible[:] = rest
        return batch

    def dispatch(now: float):
        nonlocal free, invocations, flush_at
        while free > 0 and visible:
            full = len(visible) >= p.batch
            if p.window > 0 and not full and not (flush_at is not None and now >= flush_at):
                if flush_at is None:                   # open the window: wait for a fuller batch
                    flush_at = now + p.window
                    push(flush_at, "flush", None)
                return
            flush_at = None
            batch = take_batch()
            free -= 1
            invocations += 1
            for m in batch:
                m.rc += 1
                m.token += 1
                m.state = "inflight"
                push(now + p.visibility, "visible", (m, m.token))
            log.append((now, "receive", tuple(m.id for m in batch)))
            run_handler(batch, now)

    def run_handler(batch: list[Msg], now: float):
        """Decide what the invocation does. Effects happen when a message is processed."""
        t = 0.0
        processed: list[Msg] = []
        failed: list[Msg] = []
        errored = False
        for m in batch:
            if t + cost[m.id] > p.func_timeout:        # function timeout: invocation is killed
                t, errored = p.func_timeout, True
                break
            t += cost[m.id]
            if m.poison:
                failed.append(m)
                if p.strategy != "partial":            # naive handler raises at the first failure
                    errored = True
                    break
                continue
            processed.append(m)
        for m in processed:
            if p.strategy == "batch_fail_idem":
                m.effects = max(m.effects, 1)          # dedupe store: the side effect runs once
            else:
                m.effects += 1
        push(now + t, "finish", (batch, processed, errored))

    # ---- event loop ----
    # Events that share a timestamp are applied together before anything is dispatched. This matters:
    # the messages of one received batch carry the same visibility deadline, so they become visible
    # at the same instant and the next poll sees them together (it assumes a ReceiveMessage call
    # returns every visible message up to the batch size, which long polling normally does).
    def handle(now: float, kind: str, payload):
        nonlocal free
        if kind == "arrive":
            visible.append(payload)
        elif kind == "visible":
            m, token = payload
            if m.state == "inflight" and m.token == token:
                requeue(m, now)
        elif kind == "finish":
            _batch, processed, errored = payload
            free += 1
            if not errored:                            # success path: delete what was processed
                for m in processed:
                    if m.state == "queued":            # visibility expired while it was processed:
                        visible.remove(m)              # a late delete still removes it
                    if m.state in ("queued", "inflight"):
                        m.state, m.t_done = "deleted", now
            # on error nothing is deleted. With partial reporting the handler returns normally, so
            # this is the `not errored` branch and the poison messages simply stay in flight.
        # "flush" needs no action: dispatch() sees that the batching window has closed

    while heap:
        now, _, kind, payload = heapq.heappop(heap)
        handle(now, kind, payload)
        while heap and heap[0][0] <= now + 1e-9:
            _, _, k2, p2 = heapq.heappop(heap)
            handle(now, k2, p2)
        dispatch(now)

    return Result(p, msgs, invocations, log)
