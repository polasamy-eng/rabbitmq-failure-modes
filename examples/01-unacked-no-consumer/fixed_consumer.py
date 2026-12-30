"""
The fix for the poller in broken_poller.py: a real consumer, a prefetch limit and
explicit acks, so at most `--prefetch` messages are ever unacknowledged.

    python fixed_consumer.py --max-messages 10
"""
import argparse
import os
import time

import pika

AMQP_URL = os.environ.get("AMQP_URL", "amqp://devsaas:devsaas@localhost:5672/%2F")
QUEUE = os.environ.get("QUEUE", "q.unacked.demo")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--prefetch", type=int, default=2)
    parser.add_argument("--max-messages", type=int, default=0,
                        help="stop after N messages (0 = run until Ctrl-C)")
    parser.add_argument("--work-ms", type=int, default=200)
    args = parser.parse_args()

    conn = pika.BlockingConnection(pika.URLParameters(AMQP_URL))
    channel = conn.channel()
    channel.queue_declare(queue=QUEUE, durable=True)
    channel.basic_qos(prefetch_count=args.prefetch)

    seen = 0

    def handle(ch, method, _props, body):
        nonlocal seen
        seen += 1
        print(f"handled {body.decode()} (delivery_tag={method.delivery_tag}) "
              f"- unacked in flight never exceeds {args.prefetch}")
        time.sleep(args.work_ms / 1000)
        ch.basic_ack(delivery_tag=method.delivery_tag)
        if args.max_messages and seen >= args.max_messages:
            ch.stop_consuming()

    channel.basic_consume(queue=QUEUE, on_message_callback=handle)
    print(f"consuming {QUEUE} with prefetch_count={args.prefetch}")
    channel.start_consuming()
    conn.close()
    print(f"done, acked {seen} messages")


if __name__ == "__main__":
    main()
