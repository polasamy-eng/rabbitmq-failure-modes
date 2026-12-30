# 02 - Priority queues: x-max-priority is a classic-queue argument

**Symptom:** someone sets `x-max-priority: 1` (or `3`) on a quorum queue to "turn
priorities off" and expects FIFO. They get priority ordering anyway. Or the
opposite: they set `x-max-priority: 2` on a classic queue and the priority-10
messages arrive after everything else, because everything above 2 was clamped
into the same bucket.

**Why:** in RabbitMQ 4.3 and later, quorum queues always have strict priorities
with 32 levels (0-31). `x-max-priority` applies only to classic queues and is
ignored by quorum queues. Messages published without a priority property are
treated as priority 4 on a quorum queue and priority 0 on a classic queue.

```bash
docker compose up -d
pip install -r ../../requirements.txt
python priority_ordering.py
```

Expected shape of the output (real capture in `output.txt`):

```
q.prio.classic.max1    type=classic  x-max-priority=1   drain order: low(priority=1) -> high(priority=9) -> mid(priority=5)
q.prio.classic.max10   type=classic  x-max-priority=10  drain order: high(priority=9) -> mid(priority=5) -> low(priority=1)
q.prio.quorum.max1     type=quorum   x-max-priority=1   drain order: high(priority=9) -> mid(priority=5) -> low(priority=1)
```

Three things worth knowing before you pick a number:

- priorities above `x-max-priority` are clamped, they are not rejected
- priority ordering only applies while messages are queued; requeued messages
  (`nack`, `reject`, `modify`) are appended in the order they were returned and
  do not keep their original priority
- a priority queue is not a scheduling guarantee. If you need strict per-class
  ordering, separate queues with separate consumers are easier to reason about

Full write-up: [RabbitMQ Priority Queue vs Multiple Queues](https://devsaas.dev/blog/rabbitmq-priority-queue-pattern)
