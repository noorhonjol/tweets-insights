# All-time tweet leaderboard

## Run the whole stack

Place the Sentiment140 ZIP at `python-producer-app/archive.zip` with
`training.1600000.processed.noemoticon.csv` at its root. The ZIP is mounted
read-only and excluded from the image. From the repository root with Docker
Compose v2.24 or newer, run

```sh
docker compose up -d --build
docker compose ps -a
docker compose logs -f producer spark-consumer web-backend
```

Open [the dashboard](http://localhost:8080). Nginx serves React and proxies
`/query` and `/socket.io/` to the Node backend, also available on port 3000.
The one-time `kafka-init` container should exit with status 0. It creates both
topics before the Node and Spark consumers start. The Python importer waits
for Spark's checkpoint metadata and the backend. It exits after the last batch.

The Docker importer reads Latin-1 CSV, keeps the first occurrence of each ID
and records acknowledged IDs in SQLite on the producer volume. It sends up to
1,000 tweets every ten seconds. Use `docker compose stop producer` to pause and
`docker compose start producer` to resume. A forced kill between a Kafka write
and the SQLite commit can replay records. Avoid running a second producer.

Use `docker compose down` to stop the stack while preserving the named volumes.
Keep Kafka, MongoDB, Spark checkpoints and producer progress together.
For a **destructive reset of all local demo data**, `docker compose down -v`
removes all four volumes. The next startup imports from the beginning.

## Run Spark on the host

From the repo root, run `docker compose up -d kafka mongodb kafka-init`.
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

Pause the producer for initial cutover. Ensure MongoDB's `tweets` already contains
all history through the current end of the input topic. For a fresh installation,
start with an empty topic. Resolve any duplicate IDs before startup or the unique
index on `id` will fail. Keep other writers off the collection.

Before starting either query, the job records the Kafka end offsets once and
groups historical tweets by non-null user. It writes the counts and one offsets
metadata document to a staging collection, then renames it atomically to
`user_counts_baseline`. The metadata also marks a completed empty snapshot.
Resume publishing once this collection exists. Both queries start from those
same offsets. Subsequent runs cache the saved counts and resume from each
query's own checkpoint. They never derive a new baseline from live tweets.

* `checkpoints/tweets-to-mongo` tracks raw writes. MongoDB replaces or inserts
  by tweet ID. Replaying a batch leaves one document per ID.
* `checkpoints/user-counts` tracks Kafka offsets and Spark's complete count
  table. Keep `spark.sql.shuffle.partitions` at 2 for this checkpoint's lifetime.
  Every batch joins all users to the baseline, adds counts with missing values
  treated as zero, and selects 20 by descending count then ascending username.
  A user below the cutoff can still climb. State scales with distinct users.

The producer must send each new tweet exactly once with a unique numeric ID.
There is no stream-side ID deduplication. Records without an ID are skipped.
Valid IDs with null users are stored but excluded from ranking. Each Kafka
message is one complete JSON array of `{user, count}` entries. Delivery is
at least once, so consumers should replace the displayed list on receipt.
The independent queries can temporarily be at different offsets. Compare Mongo
and Kafka after both have processed the same input.

## Reset

Pause publishing, let both queries catch up, then stop the job. **Delete both
checkpoint folders and the MongoDB collection `user_counts_baseline` together**.
Keep `tweets` and follow the first-start procedure again. Missing baseline with
existing checkpoints stops startup. Keep Kafka history long enough for recovery.
For an intentional raw replay only, the raw checkpoint can be moved aside while
stopped if Kafka still retains every offset from the baseline and the original
partitions. Leave the counts checkpoint and baseline intact.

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
