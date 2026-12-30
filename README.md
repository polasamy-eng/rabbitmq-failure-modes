# RabbitMQ failure modes, reproduced

Small, runnable reproductions of the RabbitMQ problems that are hardest to
diagnose from a dashboard: messages stuck unacknowledged with no consumers,
priorities that quietly collapse, retry loops that lose count, and queue
declarations the broker rejects with an error you have probably seen in a log
and never read.

Every example is a single Python file plus an `output.txt` captured from a real
RabbitMQ 4.4.2 node, so you can see what the broker actually says before you run
anything.

## Quickstart

```bash
docker compose up -d
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

Broker: `amqp://devsaas:devsaas@localhost:5672/`, management UI on
http://localhost:15672 (same credentials).

Then pick an example and read its README:

| # | Failure mode | What the capture shows |
| --- | --- | --- |
| [01](examples/01-unacked-no-consumer) | Unacked messages with no consumers | `basic_get` without ack leaves 4 messages unacknowledged and 6 ready, with `consumers 0`; the same queue drained by a real consumer with prefetch ends at zero |
| [02](examples/02-priority-queues) | Priority queues that do not prioritise | `x-max-priority: 1` collapses priorities into FIFO on a classic queue; a quorum queue rejects the argument outright and still delivers 9, 5, 1 |
| [03](examples/03-delayed-retry-xdeath) | Delayed retry with TTL + dead-lettering | the `x-death` array on attempt 2 and 3, `reason=expired` vs `reason=rejected`, and why a 1s TTL behind a 10s TTL expires late |
| [04](examples/04-classic-vs-quorum) | Classic vs quorum declarations | the broker's own errors: `transient_nonexcl_queues` is deprecated, quorum queues refuse `exclusive` and `auto-delete`, `ha-mode` is not a policy setting any more |

## Why the outputs are checked in

Most RabbitMQ posts show output from an older major version, and RabbitMQ 4.x
changed enough that the old answers are wrong. Every `output.txt` in this repo was
captured against `rabbitmq:4.4.2-management` on 2026-12-30, with the same
credentials and the same topology the `docker-compose.yml` here defines. If a
capture ever stops matching what you get, that is a version difference worth
knowing about: open an issue with the version you ran.

Things that changed in 4.x and that these examples demonstrate rather than
describe:

- classic mirrored queues are gone (RabbitMQ 4.0); `ha-mode` policies are
  rejected as unrecognised settings
- non-durable, non-exclusive classic queues are disabled by default (4.3)
- quorum queues have 32 strict priority levels (4.3) and reject `x-max-priority`
- the delivery acknowledgement timeout applies to quorum queues only (4.3)
- `rabbitmq_delayed_message_exchange` is archived and unmaintained; quorum queues
  support native delivery delay from 4.4

## Written up

The longer explanations, with the diagnosis paths, live on devsaas.dev:

- [RabbitMQ Unacked Messages With No Consumers](https://devsaas.dev/blog/rabbitmq-unacked-messages-no-consumers)
- [RabbitMQ Priority Queue vs Multiple Queues](https://devsaas.dev/blog/rabbitmq-priority-queue-pattern)
- [RabbitMQ Delayed Retry Without Blocking Consumers](https://devsaas.dev/blog/rabbitmq-delayed-retry)
- [Fix RabbitMQ PRECONDITION_FAILED: x-dead-letter-exchange](https://devsaas.dev/blog/fix-precondition-failed-dead-letter-exchange)

## Licence

MIT, see [LICENSE](LICENSE). Use it, copy it into your own runbooks, no
attribution needed beyond the licence text.
