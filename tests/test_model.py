import statistics as st
from dataclasses import replace

import pytest

from poisonpill.experiments import closed_form
from poisonpill.model import ORDERS, STRATEGIES, Params, simulate

HAND = dict(n=100, arrivals=[0.0] * 100, poison_ids={55}, workers=1, batch=10, order="fifo")


def test_hand_case_nine_innocents_dead_lettered():
    r = simulate(Params(strategy="batch_fail", **HAND))
    assert r.healthy_dlq() == 9 and r.poison_dlq() == 1


def test_regression_batch_members_return_together():
    # Found by the model's own hand case: when the ten messages of a failed batch were requeued one
    # event at a time, they were handed out as batches of one and the neighbours escaped.
    r = simulate(Params(strategy="batch_fail", **HAND))
    assert [m.rc for m in r.msgs[50:60]] == [3] * 10


def test_partial_batch_response_saves_every_neighbour():
    r = simulate(Params(strategy="partial", **HAND))
    assert r.healthy_dlq() == 0 and r.poison_dlq() == 1
    assert sum(m.state == "deleted" for m in r.msgs) == 99


@pytest.mark.parametrize("strategy", STRATEGIES)
@pytest.mark.parametrize("order", ORDERS)
def test_every_message_is_resolved_and_poison_always_dead_letters(strategy, order):
    r = simulate(Params(n=1500, rate=30.0, window=2.0, strategy=strategy, order=order, max_receive=5, seed=3))
    assert all(m.state in ("deleted", "dlq") for m in r.msgs)
    assert r.poison_dlq() == sum(m.poison for m in r.msgs)
    assert all(m.rc <= 5 for m in r.msgs)            # never received more than maxReceiveCount times


def test_idle_queue_without_batching_window_hides_the_problem():
    r = simulate(Params(n=3000, rate=30.0, window=0.0, strategy="batch_fail"))
    assert r.healthy_dlq() == 0


def test_batching_window_exposes_it():
    r = simulate(Params(n=3000, rate=30.0, window=2.0, strategy="batch_fail"))
    assert r.healthy_dlq() > 100


def test_idempotency_removes_duplicate_effects_but_not_dead_letters():
    base = Params(n=3000, rate=30.0, window=2.0)
    plain = simulate(replace(base, strategy="batch_fail"))
    idem = simulate(replace(base, strategy="batch_fail_idem"))
    assert plain.extra_effects() > 0 and idem.extra_effects() == 0
    assert idem.healthy_dlq() == plain.healthy_dlq() > 0


def test_more_receives_multiply_side_effects_without_saving_anyone_in_fifo_order():
    base = Params(n=3000, rate=30.0, window=2.0, strategy="batch_fail", order="fifo")
    low, high = simulate(replace(base, max_receive=3)), simulate(replace(base, max_receive=10))
    assert high.healthy_dlq() == low.healthy_dlq()
    assert high.extra_effects() > 3 * low.extra_effects()


def test_back_of_queue_rule_needs_max_receive_above_three():
    base = Params(n=3000, rate=30.0, window=2.0, strategy="batch_fail", max_receive=3)
    a, b = simulate(replace(base, order="fifo")), simulate(replace(base, order="fifo_back3"))
    assert a.healthy_dlq() == b.healthy_dlq()


def test_deterministic_for_a_seed():
    a = simulate(Params(n=1000, seed=7, window=2.0)).summary()
    b = simulate(Params(n=1000, seed=7, window=2.0)).summary()
    assert a == b


def test_closed_form_matches_simulation():
    sims = [simulate(Params(n=20000, rate=100.0, window=2.0, batch=10, poison_rate=0.01,
                            strategy="batch_fail", order="fifo", seed=s)).summary()["healthy_dlq_pct"] for s in range(1, 9)]
    assert abs(st.mean(sims) - closed_form(10, 0.01)) < 1.0


def test_closed_form_edges():
    assert closed_form(1, 0.3) == 0.0
    assert closed_form(10, 0.0) == 0.0
    assert abs(closed_form(10, 0.01) - 8.65) < 0.01


def test_function_timeout_kills_the_invocation():
    r = simulate(Params(strategy="partial", func_timeout=0.05, **{**HAND, "poison_ids": set()}))
    assert r.healthy_dlq() > 0       # nothing can finish inside 50 ms, so everything is retried to death
