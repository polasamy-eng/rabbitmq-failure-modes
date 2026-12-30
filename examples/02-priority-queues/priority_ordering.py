"""
x-max-priority is a classic-queue argument. A quorum queue rejects it outright,
because quorum queues have strict priorities (0-31) always on since RabbitMQ 4.3
and there is nothing to opt into.

The script pushes the same three messages into three queues:

    priority 1  "low"
    priority 9  "high"
    priority 5  "mid"

and drains them one at a time, printing the order that comes back:

    classic, x-max-priority=1   -> low, high, mid   (argument too small: priorities collapse, FIFO wins)
    classic, x-max-priority=10  -> high, mid, low   (priority works)
    quorum,  x-max-priority=1   -> PRECONDITION_FAILED, then priority order with the argument removed
"""
import os
import time

import pika

AMQP_URL = os.environ.get("AMQP_URL", "amqp://devsaas:devsaas@localhost:5672/%2F")

MESSAGES = [(1, "low"), (9, "high"), (5, "mid")]

QUEUES = [
    ("q.prio.classic.max1", {"x-max-priority": 1}),
    ("q.prio.classic.max10", {"x-max-priority": 10}),
    ("q.prio.quorum.max1", {"x-max-priority": 1, "x-queue-type": "quorum"}),
]


def main() -> None:
    conn = pika.BlockingConnection(pika.URLParameters(AMQP_URL))
    ch = conn.channel()

    for name, arguments in QUEUES:
        try:
            ch.queue_declare(queue=name, durable=True, arguments=arguments)
        except pika.exceptions.ChannelClosedByBroker as exc:
            print(f"{name}: {exc}")
            print("    the broker rejects x-max-priority on a quorum queue; "
                  "declaring it again without the argument")
            ch = conn.channel()
            ch.queue_declare(queue=name, durable=True,
                             arguments={"x-queue-type": "quorum"})
        ch.queue_purge(queue=name)
        for priority, label in MESSAGES:
            ch.basic_publish(
                exchange="",
                routing_key=name,
                body=label.encode(),
                properties=pika.BasicProperties(priority=priority, delivery_mode=2),
            )
        time.sleep(0.2)  # let the messages settle before draining

    print(f"published into each queue: " + ", ".join(f"{l}(priority={p})" for p, l in MESSAGES))
    print()

    for name, arguments in QUEUES:
        order = []
        while True:
            method, props, body = ch.basic_get(queue=name, auto_ack=True)
            if method is None:
                break
            order.append(f"{body.decode()}(priority={props.priority})")
        kind = "quorum" if "quorum" in name else "classic"
        arg = "rejected" if kind == "quorum" else str(arguments["x-max-priority"])
        print(f"{name:24s} type={kind:8s} x-max-priority={arg:8s} "
              f"drain order: {' -> '.join(order)}")

    conn.close()


if __name__ == "__main__":
    main()
