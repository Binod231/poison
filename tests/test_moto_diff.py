import pytest

pytest.importorskip("moto")
from poisonpill.moto_check import CASES, compare  # noqa: E402


@pytest.mark.parametrize("strategy", ["batch_fail", "partial"])
@pytest.mark.parametrize("n,poison,max_receive", CASES)
def test_model_agrees_with_motos_sqs_on_every_message(strategy, n, poison, max_receive):
    _, _, diff = compare(n, poison, max_receive, strategy)
    assert diff == []
