"""
What happens when a consumer holds a delivery unacked for too long: the broker
takes the message back and stops the consumer.

Since RabbitMQ 4.3 this acknowledgement timeout is only supported by **quorum
queues** (docs: Consumers, "Delivery Acknowledgement Timeout"). The default is
30 minutes (consumer_timeout = 1800000 ms). To watch it in seconds, start the
broker with a short timeout:

    RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS="-rabbit consumer_timeout 5000" docker compose up -d
    python ack_timeout.py --hold 12
"""
import argparse
import os
import time

import pika

AMQP_URL = os.environ.get("AMQP_URL", "amqp://devsaas:devsaas@localhost:5672/%2F")
QUEUE = os.environ.get("QUEUE", "q.unacked.timeout")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--hold", type=int, default=12,
                        help="seconds to keep the delivery unacked (default 12)")
    args = parser.parse_args()

    conn = pika.BlockingConnection(pika.URLParameters(AMQP_URL))
    ch = conn.channel()
    # quorum queue: classic queues have not supported delivery timeouts since 4.3.
    # drop any classic queue left behind by an earlier run, the type cannot change in place.
    ch.queue_delete(queue=QUEUE)
    ch.queue_declare(queue=QUEUE, durable=True, arguments={"x-queue-type": "quorum"})
    ch.queue_purge(queue=QUEUE)
    ch.basic_publish(exchange="", routing_key=QUEUE, body=b"job-1",
                     properties=pika.BasicProperties(delivery_mode=2))

    state = {"cancelled": False}

    def never_acks(channel, method, _props, body):
        print(f"consumer received {body.decode()} (delivery_tag={method.delivery_tag}), "
              "acking nothing")

    def on_cancel(_frame):
        state["cancelled"] = True
        print("broker cancelled the consumer (consumer cancel notification)")

    ch.add_on_cancel_callback(on_cancel)
    ch.basic_consume(queue=QUEUE, on_message_callback=never_acks)
    print(f"holding the delivery unacked for up to {args.hold}s...")

    closed_by = None
    deadline = time.monotonic() + args.hold
    try:
        while time.monotonic() < deadline:
            conn.process_data_events(time_limit=0.5)
    except (pika.exceptions.ChannelClosedByBroker,
            pika.exceptions.ConnectionClosedByBroker) as exc:
        closed_by = exc

    if closed_by is not None:
        print(f"closed by broker: {closed_by}")
    elif state["cancelled"]:
        print("consumer cancelled by the broker; the channel itself stays open")
    else:
        print("nothing happened: the timeout did not fire within the wait")

    conn2 = pika.BlockingConnection(pika.URLParameters(AMQP_URL))
    ch2 = conn2.channel()
    after = ch2.queue_declare(queue=QUEUE, durable=True, passive=True).method
    print(f"after the wait: messages={after.message_count}, consumers={after.consumer_count}")
    conn2.close()


if __name__ == "__main__":
    main()
