# Case 8: bounded payment executor

## Test

- Account: `acc-9`
- Input rate: `100 requests/s`
- Test count: `5000`
- Payment deadline: `20000 ms`
- Provider average processing time: `500 ms`
- Provider rate limit: `120 requests/s`
- Provider parallel request limit: `50`

## Pool sizing

A worker blocks while a payment request is admitted and submitted. The required concurrency is estimated using Little's law:

```text
threads = input rate * average blocking time
threads = 100 requests/s * 0.5 s = 50
```

The executor therefore has 50 prestarted worker threads. Its queue is bounded at 2000 tasks, which equals the maximum number of requests arriving during one 20-second payment deadline:

```text
queue capacity = 100 requests/s * 20 s = 2000
```

When the queue is temporarily full, the submitting thread waits for up to one second instead of silently discarding the payment task.

## Error handling

Tasks are passed to `execute`, and the task body catches and logs exceptions explicitly. This avoids the `submit` behavior where an ignored `Future` can hide task exceptions.

## Metrics

- `payment_executor_active_threads`
- `payment_executor_pool_size`
- `payment_executor_queue_size`
- `payment_executor_queue_capacity`
- `payment_executor_completed_tasks_total`
- `payment_executor_rejections_total`
- `payment_executor_task_failures_total`

Grafana dashboard: `Case 8: payment executor thread pool`.

## Local result

- Success: `5000`
- Fail: `0`
- Error: `0`
- Income: `1998435`
- Expenses: `159480`
- Completed executor tasks: `5000`
- Queue-full events: `0`
- Task failures: `0`

During the load, all 50 workers were active and the observed queue size was 356 tasks. After the run, active workers and queued tasks returned to zero.
