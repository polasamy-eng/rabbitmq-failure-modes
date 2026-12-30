"""
The trap that bites people who use per-message TTL instead of a per-queue TTL:
messages in a queue are only checked for expiry at the head. A message with a
10s TTL published first blocks a message with a 1s TTL behind it.

    python ttl_head_of_line.py

Run it, wait ~3 seconds, then look at the queue:
    docker compose exec rabbitmq rabbitmqctl list_queues name messages
Both messages are still there, even though the second one expired after 1s.
"""
import os
import time

import pika

AMQP_URL = os.environ.get("AMQP_URL", "amqp://devsaas:devsaas@localhost:5672/%2F")
QUEUE = "q.ttl.hol"


def main() -> None:
    conn = pika.BlockingConnection(pika.URLParameters(AMQP_URL))
    ch = conn.channel()
    ch.queue_declare(queue=QUEUE, durable=True)
    ch.queue_purge(queue=QUEUE)

    ch.basic_publish(exchange="", routing_key=QUEUE, body=b"slow-expiry-10s",
                     properties=pika.BasicProperties(expiration="10000"))
    ch.basic_publish(exchange="", routing_key=QUEUE, body=b"fast-expiry-1s",
                     properties=pika.BasicProperties(expiration="1000"))
    print(f"published to {QUEUE}: slow-expiry-10s (TTL 10s) then fast-expiry-1s (TTL 1s)")

    for i in (3, 6, 11):
        time.sleep(i - (0 if i == 3 else 3))
        state = ch.queue_declare(queue=QUEUE, durable=True, passive=True).method
        print(f"[t={i:2d}s] messages={state.message_count}")
    print("the 1s message could not expire until the 10s message in front of it did")

    ch.queue_purge(queue=QUEUE)
    conn.close()


if __name__ == "__main__":
    main()
