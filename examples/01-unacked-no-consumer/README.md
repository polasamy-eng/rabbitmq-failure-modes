# 01 - Unacked messages with no consumers

**Symptom:** `messages_unacknowledged` keeps climbing, `consumers` is `0`, and the
queue never drains. `rabbitmqctl list_queues` shows messages sitting in the queue
that no consumer will ever receive.

**Cause:** `basic_get()` returns a message without acking it. The message stays
unacknowledged on that channel until you ack/nack it or the channel closes.
`basic_get()` also does not register a consumer, so the queue reports
`consumers 0` the whole time. A poller that crashes, or one that forgets
`basic_ack`, produces exactly this state.

```bash
docker compose up -d
pip install -r ../../requirements.txt

python broken_poller.py --hold 30        # in one shell
docker compose exec rabbitmq rabbitmqctl list_queues name messages messages_ready messages_unacknowledged consumers
```

Then stop the poller (Ctrl-C) and run the same `list_queues` again: the four
deliveries are requeued, `messages_unacknowledged` drops to 0 and
`messages_ready` goes back to 10. That difference is the whole diagnosis:

- unacked count drops when the process dies -> it was a live connection holding
  deliveries (a poller or a stuck consumer)
- unacked count stays with `consumers 0` -> the TCP connection is still open but
  the client is gone (half-open socket, no heartbeats), or the channel is still
  alive in another thread

**Fix:** consume with `basic_consume`, set `basic_qos(prefetch_count=N)` and ack
after the work is done. `fixed_consumer.py` is the same queue done properly.

## The other half: the acknowledgement timeout

A delivery that stays unacked past `consumer_timeout` does not sit there forever.
The broker takes the message back and stops the consumer:

```bash
RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS="-rabbit consumer_timeout 5000" docker compose up -d
python ack_timeout.py --hold 8
```

Since RabbitMQ 4.3 this timeout is **only supported by quorum queues** (Consumers
docs, "Delivery Acknowledgement Timeout"). On a classic queue nothing fires and
the delivery stays unacked indefinitely, which is one more reason a classic queue
can look permanently stuck. `ack_timeout.py` declares a quorum queue for that
reason and prints exactly what the broker did: in the capture below the broker
cancelled the consumer through a consumer cancel notification and the message went
back to the queue.

Full write-up: [RabbitMQ Unacked Messages With No Consumers](https://devsaas.dev/blog/rabbitmq-unacked-messages-no-consumers)
