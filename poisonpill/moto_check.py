"""Differential test: drive a real boto3 SQS client against moto and compare with the model.

Scope of the claim: for a single sequential consumer on a standard queue in FIFO hand-out order,
the FINAL outcome of every message (deleted or dead-lettered, and how many times it was received)
must be the same in moto's SQS and in poisonpill.model. Timing is not compared: moto retries at
once (VisibilityTimeout=0) while the model waits out a realistic visibility timeout.

moto does not reproduce SQS's undocumented hand-out order or the 'back of the queue' rule, so the
shuffle and fifo_back3 orders cannot be checked this way.
"""
from __future__ import annotations

import json
import os

os.environ.setdefault("AWS_ACCESS_KEY_ID", "test")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")

import boto3
from moto import mock_aws

from .model import Params, simulate


def run_moto(n: int, poison: set[int], max_receive: int, strategy: str) -> dict[int, tuple[str, int]]:
    """Return {message id: (final state, receive count)} as observed through the SQS API."""
    with mock_aws():
        sqs = boto3.client("sqs")
        dlq_url = sqs.create_queue(QueueName="dlq")["QueueUrl"]
        dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        url = sqs.create_queue(QueueName="work", Attributes={
            "RedrivePolicy": json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": str(max_receive)}),
        })["QueueUrl"]
        for i in range(n):
            sqs.send_message(QueueUrl=url, MessageBody=str(i))

        receives: dict[int, int] = {}
        deleted: set[int] = set()
        while True:
            resp = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, VisibilityTimeout=0,
                                       WaitTimeSeconds=0, AttributeNames=["ApproximateReceiveCount"])
            batch = resp.get("Messages", [])
            if not batch:
                break
            for m in batch:
                i = int(m["Body"])
                receives[i] = max(receives.get(i, 0), int(m["Attributes"]["ApproximateReceiveCount"]))
            if strategy == "partial":
                to_delete = [m for m in batch if int(m["Body"]) not in poison]
            else:                                           # naive handler: raises at the first poison
                to_delete = [] if any(int(m["Body"]) in poison for m in batch) else batch
            for m in to_delete:
                sqs.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])
                deleted.add(int(m["Body"]))

        in_dlq: set[int] = set()
        while True:
            resp = sqs.receive_message(QueueUrl=dlq_url, MaxNumberOfMessages=10, VisibilityTimeout=0, WaitTimeSeconds=0)
            if not resp.get("Messages"):
                break
            in_dlq |= {int(m["Body"]) for m in resp["Messages"]}
            for m in resp["Messages"]:
                sqs.delete_message(QueueUrl=dlq_url, ReceiptHandle=m["ReceiptHandle"])

        out = {}
        for i in range(n):
            state = "deleted" if i in deleted else "dlq" if i in in_dlq else "stuck"
            out[i] = (state, receives.get(i, 0))
        return out


def run_model(n: int, poison: set[int], max_receive: int, strategy: str) -> dict[int, tuple[str, int]]:
    r = simulate(Params(n=n, arrivals=[0.0] * n, poison_ids=set(poison), workers=1, batch=10,
                        max_receive=max_receive, strategy=strategy, order="fifo"))
    return {m.id: (m.state, m.rc) for m in r.msgs}


def compare(n: int, poison: set[int], max_receive: int, strategy: str):
    a, b = run_moto(n, poison, max_receive, strategy), run_model(n, poison, max_receive, strategy)
    return a, b, [i for i in range(n) if a[i] != b[i]]


CASES = [(100, {55}, 3), (100, {5, 6}, 3), (100, {0}, 2), (100, {3, 45, 99}, 5), (100, {10, 19}, 3), (95, {94}, 4)]


def main() -> int:
    print(f"{'handler':11} {'poison ids':16} {'maxReceive':>10} {'healthy->DLQ moto':>18} {'model':>6} {'mismatches':>11}")
    bad = 0
    for strategy in ("batch_fail", "partial"):
        for n, poison, mr in CASES:
            moto, model, diff = compare(n, poison, mr, strategy)
            h = lambda d: sum(1 for i in range(n) if d[i][0] == "dlq" and i not in poison)
            print(f"{strategy:11} {str(sorted(poison)):16} {mr:>10} {h(moto):>18} {h(model):>6} {len(diff):>11}")
            bad += len(diff)
    print(f"\nmessages compared: {sum(c[0] for c in CASES) * 2}   total mismatches: {bad}")
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
