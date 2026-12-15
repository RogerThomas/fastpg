# Connection

`fastpg.connect()` opens one connection.
Use it for a script or a job.
For an app that serves many requests at once, use a [pool](pool.md).

```python
async with await fastpg.connect(dsn) as conn:
    print(await conn.select_one("SELECT name FROM people WHERE id = $1", 42))  # ('person-42',)
```

A connection has the same query methods as a pool: see [Queries](queries.md).
`connect()` takes one option, `statement_cache_size`: the prepared statements it keeps
(256 by default, at least 1).

## Closing

`async with` closes the connection when the block ends.
Without it, call `await conn.close()`: queries already running finish first.

`conn.terminate()` closes it at once.
Queries still running fail with `ConnectionClosedError`.

`conn.closed` is `True` once the connection is closed or lost.

## Several tasks on one connection

Tasks can share a connection.
Each query is sent without waiting for the others' results, so a busy connection doesn't
hold a task up for a round trip:

```python
async with await fastpg.connect(dsn) as conn:
    rows = await asyncio.gather(
        conn.select_one("SELECT name FROM people WHERE id = $1", 1),
        conn.select_one("SELECT name FROM people WHERE id = $1", 2),
    )
    print(rows)  # [('person-1',), ('person-2',)]
```

* Queries sent at the same time may not run in the order you sent them.
* A [transaction](transactions.md) on a shared connection also takes in the other tasks'
  queries. Keep a connection with an open transaction to one task, or use
  `pool.transaction()`.

## Good to know

* A connection belongs to the event loop that opened it.
  Used from another loop, it raises `InterfaceError`.
* After `fork()`, open new connections in the child process.
* If the connection is lost, its queries fail with `ConnectionClosedError`.
  fastpg doesn't reconnect or retry: open a new connection.
* If you cancel a query, for example with `asyncio.timeout()`, fastpg also cancels it on
  the server when nothing else is running on the connection.
* Connecting gives up after 30 seconds with `ConnectError`.
  To change that, put `connect_timeout` (in seconds) in the DSN, e.g. `?connect_timeout=10`.
