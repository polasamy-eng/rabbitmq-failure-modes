"""
Delayed retry without the delayed-message plugin: TTL + dead-lettering, and the
x-death header that tells you which attempt you are on.

Topology

    ex.work (direct)
        -> q.work                 main queue, dead-letters rejects to ex.retry
    ex.retry (direct), routing key "retry"
        -> q.retry.2s             holds the message for 2s, then dead-letters back to q.work

A consumer that fails a message calls basic_nack(requeue=False). The broker
dead-letters it to q.retry.2s with reason "rejected", the TTL expires, and the
message comes back to q.work with reason "expired" and count 1 in x-death.

The script gives up after 3 attempts and acks, so it terminates.
"""
import os
import time

import pika

AMQP_URL = os.environ.get("AMQP_URL", "amqp://devsaas:devsaas@localhost:5672/%2F")

WORK_QUEUE = "q.work"
RETRY_QUEUE = "q.retry.2s"
WORK_EXCHANGE = "ex.work"
RETRY_EXCHANGE = "ex.retry"
RETRY_TTL_MS = 2000
MAX_ATTEMPTS = 3


def declare_topology(ch) -> None:
    ch.exchange_declare(exchange=WORK_EXCHANGE, exchange_type="direct", durable=True)
    ch.exchange_declare(exchange=RETRY_EXCHANGE, exchange_type="direct", durable=True)

    ch.queue_declare(queue=WORK_QUEUE, durable=True, arguments={
        "x-dead-letter-exchange": RETRY_EXCHANGE,
        "x-dead-letter-routing-key": "retry",
    })
    ch.queue_bind(queue=WORK_QUEUE, exchange=WORK_EXCHANGE, routing_key="work")

    ch.queue_declare(queue=RETRY_QUEUE, durable=True, arguments={
        "x-message-ttl": RETRY_TTL_MS,
        "x-dead-letter-exchange": WORK_EXCHANGE,
        "x-dead-letter-routing-key": "work",
    })
    ch.queue_bind(queue=RETRY_QUEUE, exchange=RETRY_EXCHANGE, routing_key="retry")


def retries_so_far(props) -> int:
    """How many times this message already sat in the retry queue.

    x-death is an array, most recent event first, one entry per
    (queue, reason) pair, with a count for how many times it happened.
    """
    deaths = (props.headers or {}).get("x-death") or []
    return sum(int(entry["count"]) for entry in deaths
               if entry["queue"] == RETRY_QUEUE and entry["reason"] == "expired")


def main() -> None:
    conn = pika.BlockingConnection(pika.URLParameters(AMQP_URL))
    ch = conn.channel()
    declare_topology(ch)
    ch.queue_purge(queue=WORK_QUEUE)
    ch.queue_purge(queue=RETRY_QUEUE)

    ch.basic_publish(
        exchange=WORK_EXCHANGE,
        routing_key="work",
        body=b"order-4711",
        properties=pika.BasicProperties(delivery_mode=2),
    )
    print(f"published order-4711 to {WORK_EXCHANGE}, retry TTL {RETRY_TTL_MS} ms")

    delivered = 0
    started = time.monotonic()

    while True:
        method, props, body = ch.basic_get(queue=WORK_QUEUE, auto_ack=False)
        if method is None:
            time.sleep(0.2)
            continue
        delivered += 1
        deaths = (props.headers or {}).get("x-death") or []
        elapsed = time.monotonic() - started
        print(f"\n[{elapsed:5.1f}s] attempt {delivered} for {body.decode()} "
              f"(retries so far={retries_so_far(props)})")
        for entry in deaths:
            print(f"    x-death: queue={entry['queue']} reason={entry['reason']} count={entry['count']} "
                  f"routing-keys={entry['routing-keys']}")
        print(f"    x-first-death-queue={(props.headers or {}).get('x-first-death-queue')} "
              f"x-last-death-reason={(props.headers or {}).get('x-last-death-reason')}")

        if delivered >= MAX_ATTEMPTS:
            print(f"    giving up after {MAX_ATTEMPTS} attempts -> basic_ack")
            ch.basic_ack(delivery_tag=method.delivery_tag)
            break

        print("    simulated failure -> basic_nack(requeue=False), broker dead-letters to "
              f"{RETRY_EXCHANGE} -> {RETRY_QUEUE}")
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    conn.close()
    print("\nwork queue drained")


if __name__ == "__main__":
    main()
