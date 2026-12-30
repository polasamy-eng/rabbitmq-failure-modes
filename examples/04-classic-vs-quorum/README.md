# 04 - Classic vs quorum queues: what the broker actually accepts

The choice between classic and quorum queues is usually argued from blog posts
that were written before RabbitMQ 4.0 removed mirrored classic queues. This
example asks the broker instead. `queue_type_probe.py` runs the declarations that
people copy from old tutorials and prints the real error text when they fail.

```bash
docker compose up -d
pip install -r ../../requirements.txt
python queue_type_probe.py
docker compose exec rabbitmq rabbitmqctl list_queues name type durable messages consumers members
```

The probes cover:

- non-durable classic queues (removed as a default in RabbitMQ 4.3)
- auto-delete classic queues
- quorum queues declared non-durable, exclusive or auto-delete
- an unknown `x-queue-type` value
- the two normal cases side by side, with `rabbitmqctl` showing type, members and
  message counts

Short version of what comes back: quorum queues are always durable, never
exclusive, replicated to every member, and they are the default recommendation
when data safety matters. Classic queues are single-node and cheaper per message,
which is why they are still the right answer for transient work, high fan-out
queues and anything you can afford to lose on a node restart.

More RabbitMQ write-ups: [devsaas.dev/blog](https://devsaas.dev/blog)
