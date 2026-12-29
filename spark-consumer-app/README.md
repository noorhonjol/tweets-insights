# All-time tweet leaderboard

## Run the whole stack

Place the headerless Sentiment140 CSV at
`python-producer-app/training.1600000.processed.noemoticon.csv`.
Compose mounts it read-only. The producer streams the CSV one row at a time.
The dataset is excluded from Git and the Docker image. From the repository
root with Docker Compose v2.24 or newer, run

```sh
docker compose up -d --build
docker compose ps -a
docker compose logs -f producer spark-consumer web-backend
```

Open [the dashboard](http://localhost:8080). Nginx serves React and proxies
`/query` and `/socket.io/` to the Node backend, also available on port 3000.
The one-shot `project-init` service runs `project-init.js` after MongoDB and
Kafka are healthy. It ensures a unique index on `big-data.tweets.id` and creates
both Kafka topics. Spark and Node wait for exit code 0. Repeated runs preserve
existing data. If setup fails, inspect `docker compose logs project-init` and
resolve any duplicate IDs or conflicting indexes before retrying.

The Python importer waits for Spark's checkpoint metadata and the backend. It exits after the last batch.

The producer reads Latin-1 CSV, keeps the first occurrence of each ID
and records acknowledged IDs in SQLite on the producer volume. It sends up to
1,000 tweets every ten seconds. Use `docker compose stop producer` to pause and
`docker compose start producer` to resume. A forced kill between a Kafka write
and the SQLite commit can replay records. Avoid running a second producer.

Use `docker compose down` to stop the stack while preserving the named volumes.
Keep Kafka, MongoDB, Spark checkpoints and producer progress together.
For a **destructive reset of all local demo data**, `docker compose down -v`
removes all four volumes. The next startup imports from the beginning.

## Run Spark on the host

From the repo root, run `docker compose up -d kafka mongodb` followed by
`docker compose run --rm --build project-init`. Wait for successful completion.
Do not run a second Spark job against the same database. With JDK 11 and sbt,
run the following from `spark-consumer-app/` on a persistent filesystem.

```sh
sbt compile
sbt "runMain Main"
```

Kafka also accepts existing clients on host port `9092`.
The host defaults are Kafka at `localhost:9094` and MongoDB at
`mongodb://127.0.0.1:27017`. Override them with `KAFKA_BOOTSTRAP_SERVERS` and
`MONGODB_URI`. The default topics are `tweets-topic` and `top-users-tweets-topic`
(`TWEETS_TOPIC` and `TOP_USERS_TOPIC`). The database defaults to `big-data`
(`MONGO_DATABASE`). Use one consumer job per database and checkpoint pair.

## First start and recovery

On first start both queries read from the earliest retained Kafka offsets.
On restart each resumes from its own checkpoint. Spark derives all counts
from the input topic. Tweets stored only in MongoDB are excluded. Start with
an empty database or ensure the topic contains the entire history.

* `checkpoints/tweets-to-mongo` tracks raw writes. MongoDB replaces or inserts
  by tweet ID. Replaying a batch leaves one document per ID.
* `checkpoints/user-counts` tracks Kafka offsets and Spark's complete count
  table. Keep `spark.sql.shuffle.partitions` at 2 for this checkpoint's lifetime.
  Each batch ranks the complete counts by descending count then ascending
  username and publishes the first 20.
  A user below the cutoff can still climb. State scales with distinct users.

The producer must send each new tweet exactly once with a unique numeric ID.
There is no stream-side ID deduplication. Records without an ID are skipped.
Valid IDs with null users are stored but excluded from ranking. Each Kafka
message is one complete JSON array of `{user, count}` entries. Delivery is
at least once, so consumers should replace the displayed list on receipt.
The independent queries can temporarily be at different offsets. Compare Mongo
and Kafka after both have processed the same input.

## Loading the dashboard while publishing is paused

Before publishing each batch to Kafka, Spark atomically replaces one document
in `big-data.leaderboard` with `_id: "top20"`, `batchId`, and the ordered `users`
array. The Kafka key is the decimal batch ID and the value is the same JSON
array as before. A retry after a failure between writes replaces the same
document. The two writes are separate, so MongoDB can briefly be ahead.

On each Socket.IO connection the backend reads this document and sends
`dbUpdate` to that browser. Before the first snapshot it sends an empty array.
Kafka supplies subsequent updates. The backend ignores older and repeated
batch IDs per connection, including a slow initial read that arrives late.
The snapshot is for display only. Recovery still uses Spark checkpoints.

Batch IDs belong to the counts checkpoint. If intentionally rebuilding it
from scratch, start with a fresh output topic and snapshot, and reconnect
clients so the sequence can start again from zero.

## Future count verification

A separate read-only job could compare a snapshot of Spark's per-user counts
with MongoDB grouped by non-null user at the same Kafka offsets. Report missing
users and mismatched counts without modifying the running queries. The current
Kafka output contains only the top 20, so a full check would require exporting
a complete count snapshot and its offsets first.

## Replay

Keep both checkpoints across restarts. To replay raw writes, stop Spark and
move aside only the raw checkpoint. Upserts by ID make that replay safe.
Rebuilding the counts checkpoint requires the full input history in Kafka.
If records have expired, restore the checkpoint from backup or reimport
the complete dataset into a fresh stack.

## Tests

```sh
sbt "Test/runMain TopUsersTest"
sbt "set Test / run / fork := true" "Test/runMain LeaderboardIntegration"
```

The first test only needs local Spark. The second uses the Compose services
with topic auto-creation and one partition. Run it against disposable services.
It creates unique topics and a database, starts child JVMs in a temporary
directory, checks ordered Mongo aggregation results and unique IDs, forcibly
stops the job, restarts, and moves aside the raw checkpoint for replay.
