"""
Failure mode: messages_unacknowledged climbs while consumers stays at 0.

basic_get() is not a consumer. Every message it returns stays unacknowledged on
the channel until you ack it, nack it, or the channel/connection closes. Poll a
queue with basic_get() and forget to ack, and the queue looks dead: consumers 0,
messages_unacknowledged 4, and a message count that never goes down.

Run against the broker from docker-compose.yml:
    python broken_poller.py            # holds the deliveries for 20s
    python broken_poller.py --hold 60  # keep them unacked for a minute

While it sleeps, snapshot the queue from another shell:
    docker compose exec rabbitmq rabbitmqctl list_queues name messages messages_ready messages_unacknowledged consumers
"""
import argparse
import os
import time

import pika

AMQP_URL = os.environ.get("AMQP_URL", "amqp://devsaas:devsaas@localhost:5672/%2F")
QUEUE = os.environ.get("QUEUE", "q.unacked.demo")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--hold", type=int, default=20,
                        help="seconds to keep the deliveries unacked (default 20)")
    parser.add_argument("--messages", type=int, default=10)
    parser.add_argument("--gets", type=int, default=4)
    args = parser.parse_args()

    conn = pika.BlockingConnection(pika.URLParameters(AMQP_URL))
    channel = conn.channel()
    channel.queue_declare(queue=QUEUE, durable=True)
    channel.queue_purge(queue=QUEUE)

    for i in range(1, args.messages + 1):
        channel.basic_publish(
            exchange="",
            routing_key=QUEUE,
            body=f"job-{i}".encode(),
            properties=pika.BasicProperties(delivery_mode=2),
        )
    print(f"published {args.messages} messages to {QUEUE}")

    held = 0
    for _ in range(args.gets):
        method, _props, body = channel.basic_get(queue=QUEUE, auto_ack=False)
        if method is None:
            break
        held += 1
        print(f"basic_get -> {body.decode()} (delivery_tag={method.delivery_tag}, acked=no)")

    print(f"holding {held} deliveries unacked on channel {channel.channel_number}")
    print(f"sleeping {args.hold}s - snapshot the queue now")
    time.sleep(args.hold)

    print("exiting without acking: the broker requeues the unacked deliveries")
    conn.close()


if __name__ == "__main__":
    main()
