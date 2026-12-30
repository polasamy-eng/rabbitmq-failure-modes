"""
Classic vs quorum, measured instead of argued: what each queue type accepts, what
it rejects, and what the broker actually reports.

Every probe opens its own connection, because some rejections are connection-level
errors (541 INTERNAL_ERROR) and take the whole connection down with them. The
broker's own error text is printed as-is, so you can recognise these strings in a
log.

    python queue_type_probe.py
"""
import os

import pika

AMQP_URL = os.environ.get("AMQP_URL", "amqp://devsaas:devsaas@localhost:5672/%2F")


def probe(label, declare):
    print(f"\n--- {label}")
    conn = pika.BlockingConnection(pika.URLParameters(AMQP_URL))
    try:
        declare(conn.channel())
        print("    OK")
    except (pika.exceptions.ChannelClosedByBroker,
            pika.exceptions.ConnectionClosedByBroker,
            pika.exceptions.ChannelError) as exc:
        print(f"    {type(exc).__name__}: {exc}")
    finally:
        if conn.is_open:
            conn.close()


def main() -> None:
    probe("classic queue, durable=False (non-durable, non-exclusive)",
          lambda ch: ch.queue_declare(queue="q.probe.classic.transient", durable=False))

    probe("classic queue, durable=True, auto_delete=True",
          lambda ch: ch.queue_declare(queue="q.probe.classic.autodelete", durable=True,
                                      auto_delete=True))

    probe("quorum queue, durable=False (rejected before the queue type is considered)",
          lambda ch: ch.queue_declare(queue="q.probe.quorum.transient", durable=False,
                                      arguments={"x-queue-type": "quorum"}))

    probe("quorum queue, exclusive=True",
          lambda ch: ch.queue_declare(queue="q.probe.quorum.exclusive", durable=True,
                                      exclusive=True, arguments={"x-queue-type": "quorum"}))

    probe("quorum queue, auto_delete=True",
          lambda ch: ch.queue_declare(queue="q.probe.quorum.autodelete", durable=True,
                                      auto_delete=True, arguments={"x-queue-type": "quorum"}))

    probe("unknown x-queue-type",
          lambda ch: ch.queue_declare(queue="q.probe.bogus", durable=True,
                                      arguments={"x-queue-type": "classic-mirrored"}))

    probe("classic queue, durable=True (the normal case)",
          lambda ch: ch.queue_declare(queue="q.probe.classic", durable=True))

    probe("quorum queue, durable=True (the normal case)",
          lambda ch: ch.queue_declare(queue="q.probe.quorum", durable=True,
                                      arguments={"x-queue-type": "quorum"}))

    probe("redeclaring an existing classic queue as quorum (the migration mistake)",
          lambda ch: ch.queue_declare(queue="q.probe.classic", durable=True,
                                      arguments={"x-queue-type": "quorum"}))

    probe("redeclaring the same queue with different arguments (inequivalent arg)",
          lambda ch: ch.queue_declare(queue="q.probe.classic", durable=True,
                                      arguments={"x-max-priority": 5}))

    conn = pika.BlockingConnection(pika.URLParameters(AMQP_URL))
    ch = conn.channel()
    for queue in ("q.probe.classic", "q.probe.quorum"):
        ch.queue_purge(queue=queue)
        for i in range(3):
            ch.basic_publish(exchange="", routing_key=queue, body=f"m{i}".encode(),
                             properties=pika.BasicProperties(delivery_mode=2))
    conn.close()

    print("\nboth queues now hold the same three messages; compare them with:")
    print("    rabbitmqctl list_queues name type durable messages consumers members")


if __name__ == "__main__":
    main()
