# 03 - Delayed retry with TTL + DLX, and reading x-death

`rabbitmq_delayed_message_exchange` is listed as **no longer maintained** in the
RabbitMQ community plugins list, so the portable way to delay a retry is a retry
queue with a message TTL and a dead-letter exchange pointing back at the work
queue. `retry_with_xdeath.py` builds that topology and prints the `x-death`
header on every redelivery, which is how you count attempts and how you tell
"rejected" apart from "expired".

```bash
docker compose up -d
pip install -r ../../requirements.txt
python retry_with_xdeath.py
```

What the capture shows:

- attempt 1 arrives with no `x-death` at all
- attempt 2 arrives with one entry: `queue=q.retry.2s reason=expired count=1`,
  and the message came back ~2s later
- attempt 3 arrives with `count=2`, plus `x-first-death-queue` and
  `x-last-death-reason` telling you where the first failure happened

Two things that break this pattern in production:

1. **One retry queue means one delay for every message.** If you need 5s, 30s,
   5m, declare three retry queues with three TTLs and bind them to separate
   routing keys.
2. **Per-message TTL does not work the way people expect.** Expiry is only
   evaluated at the head of the queue. `ttl_head_of_line.py` demonstrates it:
   a 1s message sits behind a 10s message and expires late.

Full write-up: [RabbitMQ Delayed Retry Without Blocking Consumers](https://devsaas.dev/blog/rabbitmq-delayed-retry)
