# Getting started

## Install

```sh
uv add fastpg          # or: pip install fastpg
```

fastpg needs Python 3.13 or newer, on Linux, macOS or Windows, and PostgreSQL 15 to 18.
On Windows, run your code on a selector event loop:
`asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)`.
msgspec is installed with it.
For pydantic models, run `uv add 'fastpg[pydantic]'` instead.

## The example database

The examples in these docs query a `people` table with 100,000 rows.
Its columns include `id`, `name` (`'person-<id>'`), `age` and `email` (NULL on every 7th row).

## Your first query

```python
import asyncio

import msgspec

import fastpg


class Person(msgspec.Struct):
    name: str
    age: int
    email: str | None


async def main() -> None:
    dsn = "postgresql://fastpg:fastpg@127.0.0.1:55432/fastpg"
    async with await fastpg.connect(dsn) as conn:
        query = "SELECT name, age, email FROM people WHERE id = $1"
        person = await conn.select_one(query, 42, into=Person)
        print(person)  # Person(name='person-42', age=60, email=None)


asyncio.run(main())
```

`fastpg.connect()` opens one connection.
`async with` closes it when the block ends.
`into=Person` turns the row into a `Person`.
Without `into=`, you get a tuple.

## Settings from the environment

Settings not in the connection string come from the `PG*` environment variables, then `~/.pgpass` for the password, as with psql.
[Connecting](connecting.md) lists every setting and its default.

## One connection or a pool?

| You need | Use |
|---|---|
| to serve many requests at once, e.g. a web app | a [pool](pool.md) |
| transactions in several tasks at the same time | a pool: a connection runs one transaction at a time |
| to carry on after a lost connection | a pool: it opens new connections |
| slow queries not to hold up the others | a pool: it sends queries to idle connections |
| `SET`, temporary tables or advisory locks | a [connection](connection.md), or `pool.acquire()` |
| a script or a one-off job | either; a connection is simplest |

Both have the same query methods.

```python
async with await fastpg.create_pool(dsn) as pool:
    query = "SELECT name, age, email FROM people WHERE id = $1"
    person = await pool.select_one(query, 42, into=Person)
```

## Reading the other pages

The other pages show only the body of `main()`, and `dsn` is the DSN above.

Next: [Queries](queries.md).
