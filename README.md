# pgmq-jdbc-client
Java JDBC Client for the [PGMQ](https://github.com/pgmq/pgmq) PostgreSQL Extension

Works seamlessly with PGMQ's semantics: persistent queueing, acknowledgement, visibility timeout, archiving as supported by the extension.
This means that if you already have a PostgreSQL + PGMQ setup, you can plug in this library to your Java application and start producing and consuming messages via JDBC.

Version 2.x covers the public functions of PGMQ 1.13.2 and is tested against `ghcr.io/pgmq/pg17-pgmq:v1.13.2`.

## Features

- Lightweight/Minimal dependencies: the aim is to keep it light, framework-agnostic, compatible with plain Java applications (no Spring, no heavy container). The PostgreSQL JDBC driver is the only runtime dependency.
- Works on your connection: every operation is a single statement on the `java.sql.Connection` you pass, so it joins your transaction.
- Full PGMQ 1.13.2 surface: FIFO groups, topics, insert notifications, partitioned queues, batch visibility timeout, multi-message pop.

## Getting Started

Here's how you get started using the library in your project.

The library is published on Maven Central. If you are using Maven, in your pom.xml you might declare:

    <dependency>
      <groupId>io.github.roy20021</groupId>
      <artifactId>pgmq-jdbc-client</artifactId>
      <version>2.0.0</version>
    </dependency>

No extra repository is needed. The Java package is `org.andreaesposito.pgmq.jdbc.client`.

Then, instantiate the client with the _current_ connection and use it:
````java
Connection connection = ...;

PgmqJdbcClient client = new PgmqJdbcClient(connection);
// or, with a query timeout in seconds applied to every statement:
PgmqJdbcClient clientWithTimeout = new PgmqJdbcClient(connection, 5);

client.create("myQueue");

// Send
List<Long> ids = client.send("myQueue", new Json("{\"hello\":\"world\"}"));

// Read up to 10 messages, invisible to other consumers for 30 seconds
List<MessageRecord> read = client.read("myQueue", 30, 10);
for (MessageRecord message : read) {
    // process message.message().value(), then acknowledge it
    client.delete("myQueue", message.msgId());
}

// Long-poll: wait up to 5 seconds, checking every 100 ms
List<MessageRecord> polled = client.readWithPoll("myQueue", 30, 10, 5, 100);

// Filter on message content
List<MessageRecord> filtered = client.read("myQueue", 30, 10, new Json("{\"hello\":\"world\"}"));
````

## Connections and transactions

The client never opens, closes, commits or rolls back the connection you pass, and never changes its autocommit mode.
Each operation runs as one statement on that connection, so it takes part in whatever transaction you have open: a message sent in a transaction that rolls back never becomes visible to consumers.
You own the connection's lifecycle.

## Errors and retries

The client never retries a statement: every `SQLException` reaches you unchanged, including the first error raised inside an open transaction.
Decide yourself which failures are safe to retry (for example by SQLState) and retry the whole unit of work.
The `maxRetries` setting and its constructor were removed in 2.0.0.

## FIFO groups

Messages belong to a FIFO group through the `x-pgmq-group` header. Grouped reads keep the order within each group:
````java
client.createFifoIndex("myQueue");
client.send("myQueue", new Json("{\"step\":1}"), new Json("{\"x-pgmq-group\":\"order-42\"}"));

List<MessageRecord> sameGroup = client.readGrouped("myQueue", 30, 10);
List<MessageRecord> roundRobin = client.readGroupedRr("myQueue", 30, 10);
List<MessageRecord> groupHeads = client.readGroupedHead("myQueue", 30, 10);
````
Each mode also has a `...WithPoll` variant.

## Topics

Bind queues to routing-key patterns and send once to every matching queue:
````java
client.bindTopic("orders.*", "myQueue");
int delivered = client.sendTopic("orders.created", new Json("{\"id\":42}"));
List<RoutingMatch> matches = client.testRouting("orders.created");
````
See also `sendBatchTopic`, `unbindTopic` and `listTopicBindings`.

## Insert notifications

A consumer can wait for inserts instead of polling the table. Subscribe on a connection dedicated to listening and in autocommit, since PostgreSQL delivers notifications only between transactions:
````java
PgmqJdbcClient listener = new PgmqJdbcClient(listeningConnection);
listener.listen("myQueue");
Set<String> queuesWithWork = listener.pollInsertNotifications(5000);
````

To be called back as soon as a notification arrives, start a `PgmqInsertListener` on that connection. It listens to the given queues and hands each notified queue name to your consumer from a virtual thread:
````java
try (PgmqInsertListener listener = PgmqInsertListener.start(listeningConnection, List.of("myQueue"),
        queueName -> process(client.read(queueName, 30, 10)),
        error -> log.warn("insert listener", error))) {
    ...
}
````
While the listener runs, the connection belongs to it: any other statement on it waits for the listener to release it. A connection outside autocommit is rejected. An exception thrown by your consumer goes to the error handler and delivery goes on; an `SQLException` from the connection goes to the error handler and stops the listener, which does not reconnect. `close()` stops the listener, waits for the consumer to return and unlistens, handing the connection back. You can call it from the consumer itself. A notification only says that a queue has work: notifications can be throttled or coalesced, so read until the queue is empty rather than expecting one message per notification.

Notifications can be emitted in two ways:

- `client.enableNotifyInsert("myQueue")` (optionally with a throttle in ms) installs PGMQ's trigger, so every insert notifies automatically. The trigger locks a throttle row until the producer commits, which serializes the producers of that queue.
- `client.notifyInsert("myQueue")` issues `pg_notify` on PGMQ's channel through your connection, after your `send`. PostgreSQL delivers it only at commit, so listeners are never woken for a rolled-back send, and producers are not serialized. You have to call it yourself.

## Partitioned queues

Partitioned queues require pg_partman:
````java
client.createPartitioned("bigQueue", "10000", "100000");
````
See also `convertArchivePartitioned`.
