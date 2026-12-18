package org.andreaesposito.pgmq.jdbc.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.postgresql.PGConnection;
import org.postgresql.ds.PGSimpleDataSource;
import org.postgresql.util.PSQLState;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import io.github.roy20021.Json;
import io.github.roy20021.MessageRecord;
import io.github.roy20021.MetricResult;
import io.github.roy20021.NotifyInsertThrottle;
import io.github.roy20021.PgmqInsertListener;
import io.github.roy20021.PgmqJdbcClient;
import io.github.roy20021.QueueRecord;
import io.github.roy20021.RoutingMatch;
import io.github.roy20021.TopicBinding;
import io.github.roy20021.TopicMessageId;

@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class PgMqJdbcClientTest {

	@SuppressWarnings("resource")
	@Container
	public static GenericContainer<?> database = new GenericContainer<>(DockerImageName.parse("ghcr.io/pgmq/pg17-pgmq:v1.13.2")).withEnv("POSTGRES_PASSWORD", "postgres").withExposedPorts(5432);

	private static PGSimpleDataSource dataSource;
	private static PgmqJdbcClient client;
	private static final String QUEUE = "test_queue";
	private static final String OTHER_QUEUE = "other_queue";
	private static final String PARTITIONED_QUEUE = "partitioned_queue";
	private static final Consumer<Exception> IGNORE_ERRORS = error -> {
	};

	@BeforeAll
	static void setUpAll() throws SQLException {
		dataSource = new PGSimpleDataSource();
		dataSource.setServerNames(new String[] { database.getHost() });
		dataSource.setUser("postgres");
		dataSource.setPassword("postgres");
		dataSource.setPortNumbers(new int[] { database.getFirstMappedPort() });

		try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
			statement.execute("CREATE EXTENSION IF NOT EXISTS pgmq");
			statement.execute("CREATE EXTENSION IF NOT EXISTS pg_partman");
		}

		client = new PgmqJdbcClient(dataSource.getConnection());
	}

	@BeforeEach
	void tearUp() throws SQLException {
		client.create(QUEUE);
	}

	@AfterEach
	void tearDownAll() throws SQLException {
		client.drop(QUEUE);
	}

	@Test
	@Order(1)
	void testSendAndRead() throws SQLException {
		Json msg = new Json("{\"hello\":\"world\"}");
		List<Long> ids = client.send(QUEUE, msg);
		assertEquals(1, ids.size());

		List<MessageRecord> read = client.read(QUEUE, 10, 1, null);
		assertEquals(1, read.size());
		assertEquals(ids.get(0), read.get(0).msgId());
	}

	@Test
	@Order(2)
	void testSendWithDelay() throws SQLException {
		Json msg = new Json("{\"delayed\":\"yes\"}");
		List<Long> ids = client.send(QUEUE, msg, 5);
		assertEquals(1, ids.size());
	}

	@Test
	@Order(3)
	void testSendWithHeaders() throws SQLException {
		Json msg = new Json("{\"foo\":\"bar\"}");
		Json headers = new Json("{\"hdr\":\"val\"}");
		List<Long> ids = client.send(QUEUE, msg, headers);
		assertEquals(1, ids.size());
	}

	@Test
	@Order(4)
	void testSendBatchAndHeaders() throws SQLException {
		Json[] msgs = { new Json("{\"m1\":1}"), new Json("{\"m2\":2}") };
		Json[] headers = { new Json("{\"h1\":1}"), new Json("{\"h2\":2}") };
		List<Long> ids = client.sendBatch(QUEUE, msgs, headers);
		assertEquals(2, ids.size());
	}

	@Test
	@Order(5)
	void testSendBatchMismatchedHeadersThrows() {
		Json[] msgs = { new Json("{\"m1\":1}") };
		Json[] headers = { new Json("{\"h1\":1}"), new Json("{\"h2\":2}") };
		assertThrows(IllegalArgumentException.class, () -> client.sendBatch(QUEUE, msgs, headers));
		assertThrows(IllegalArgumentException.class, () -> client.sendBatch(QUEUE, msgs, headers, 0));
		assertThrows(IllegalArgumentException.class, () -> client.sendBatch(QUEUE, msgs, headers, OffsetDateTime.now()));
	}

	@Test
	@Order(6)
	void testPop() throws SQLException {
		Json msg = new Json("{\"pop\":\"me\"}");
		Long id = client.send(QUEUE, msg).getFirst();

		Optional<MessageRecord> popped = client.pop(QUEUE);
		assertTrue(popped.isPresent());
		assertEquals(id, popped.get().msgId());
	}

	@Test
	@Order(7)
	void testDeleteBatch() throws SQLException {
		Json msg = new Json("{\"del\":\"multi\"}");
		List<Long> ids = client.sendBatch(QUEUE, new Json[] { msg, msg });
		List<Long> deleted = client.delete(QUEUE, ids.stream().mapToLong(Long::longValue).toArray());
		assertEquals(ids.size(), deleted.size());
	}

	@Test
	@Order(8)
	void testArchiveAndPurge() throws SQLException {
		Long id = client.send(QUEUE, new Json("{\"arch\":\"me\"}")).getFirst();
		boolean archived = client.archive(QUEUE, id);
		assertTrue(archived);

		Long purged = client.purge(QUEUE);
		assertEquals(0, purged);
	}

	@Test
	@Order(9)
	void testQueueManagement() throws SQLException {
		String tempQueue = "temp_queue";
		client.createUnlogged(tempQueue);
		assertTrue(client.drop(tempQueue));
	}

	@Test
	@Order(10)
	void testListQueuesAndMetrics() throws SQLException {
		List<QueueRecord> queues = client.listQueues();
		assertFalse(queues.isEmpty());

		MetricResult m = client.metrics(QUEUE);
		assertNotNull(m);

		List<MetricResult> all = client.metricsAll();
		assertFalse(all.isEmpty());
	}

	@Test
	@Order(11)
	void testSetVisibilityTimeout() throws SQLException {
		Long id = client.send(QUEUE, new Json("{\"vt\":\"test\"}")).getFirst();
		Optional<MessageRecord> rec = client.setVisibilityTimeout(QUEUE, id, 30);
		assertTrue(rec.isPresent());
		assertEquals(id, rec.get().msgId());
	}

	@Test
	@Order(12)
	void testReadWithPoll() throws SQLException {
		Long id = client.send(QUEUE, new Json("{\"poll\":\"test\"}"), 2).getFirst();
		List<MessageRecord> recs = client.readWithPoll(QUEUE, 10, 4, null);
		assertFalse(recs.isEmpty());
		assertEquals(id, recs.get(0).msgId());
	}

	@Test
	@Order(13)
	void testReadWithPollAdvanced() throws SQLException {
		Long id = client.send(QUEUE, new Json("{\"poll2\":\"test\"}"), 1).getFirst();
		List<MessageRecord> recs = client.readWithPoll(QUEUE, 10, 1, 4, 100, null);
		assertFalse(recs.isEmpty());
		assertEquals(id, recs.get(0).msgId());
	}

	@Test
	void sendBatchWithDelayInSecondsHidesMessagesUntilTheDelayElapses() throws SQLException {
		Json[] msgs = { new Json("{\"m1\":1}"), new Json("{\"m2\":2}") };

		List<Long> ids = client.sendBatch(QUEUE, msgs, 60);

		assertEquals(2, ids.size());
		assertTrue(client.read(QUEUE, 10, 10).isEmpty());
	}

	@Test
	void sendWithTimestampDelayHidesTheMessageUntilThatTime() throws SQLException {
		List<Long> ids = client.send(QUEUE, new Json("{\"delayed\":\"until\"}"), OffsetDateTime.now().plusHours(1));

		assertEquals(1, ids.size());
		assertTrue(client.read(QUEUE, 10, 10).isEmpty());
	}

	@Test
	void sendWithHeadersAndTimestampDelayHidesTheMessageAndKeepsItsHeaders() throws SQLException {
		List<Long> ids = client.send(QUEUE, new Json("{\"delayed\":\"until\"}"), new Json("{\"hdr\":\"val\"}"), OffsetDateTime.now().plusHours(1));

		assertTrue(client.read(QUEUE, 10, 10).isEmpty());
		assertEquals(List.of("{\"hdr\": \"val\"}"), headersOnceVisible(ids));
	}

	@Test
	void sendBatchWithTimestampDelayHidesMessagesUntilThatTime() throws SQLException {
		Json[] msgs = { new Json("{\"m1\":1}"), new Json("{\"m2\":2}") };

		List<Long> ids = client.sendBatch(QUEUE, msgs, OffsetDateTime.now().plusHours(1));

		assertEquals(2, ids.size());
		assertTrue(client.read(QUEUE, 10, 10).isEmpty());
	}

	@Test
	void sendBatchWithHeadersAndDelayInSecondsHidesMessagesAndKeepsTheirHeaders() throws SQLException {
		Json[] msgs = { new Json("{\"m1\":1}"), new Json("{\"m2\":2}") };
		Json[] headers = { new Json("{\"h1\":1}"), new Json("{\"h2\":2}") };

		List<Long> ids = client.sendBatch(QUEUE, msgs, headers, 60);

		assertTrue(client.read(QUEUE, 10, 10).isEmpty());
		assertEquals(List.of("{\"h1\": 1}", "{\"h2\": 2}"), headersOnceVisible(ids));
	}

	@Test
	void sendBatchWithHeadersAndTimestampDelayHidesMessagesAndKeepsTheirHeaders() throws SQLException {
		Json[] msgs = { new Json("{\"m1\":1}"), new Json("{\"m2\":2}") };
		Json[] headers = { new Json("{\"h1\":1}"), new Json("{\"h2\":2}") };

		List<Long> ids = client.sendBatch(QUEUE, msgs, headers, OffsetDateTime.now().plusHours(1));

		assertTrue(client.read(QUEUE, 10, 10).isEmpty());
		assertEquals(List.of("{\"h1\": 1}", "{\"h2\": 2}"), headersOnceVisible(ids));
	}

	@Test
	void readWithoutFilterReturnsVisibleMessages() throws SQLException {
		Long id = client.send(QUEUE, new Json("{\"any\":\"message\"}")).getFirst();

		List<MessageRecord> read = client.read(QUEUE, 10, 1);

		assertEquals(List.of(id), msgIds(read));
	}

	@Test
	void readWithPollWithoutFilterWaitsForDelayedMessages() throws SQLException {
		Long id = client.send(QUEUE, new Json("{\"poll\":\"unfiltered\"}"), 1).getFirst();

		List<MessageRecord> read = client.readWithPoll(QUEUE, 10, 1);

		assertEquals(List.of(id), msgIds(read));
	}

	@Test
	void readWithPollWithoutFilterGivesUpAfterMaxPollSeconds() throws SQLException {
		client.send(QUEUE, new Json("{\"poll\":\"too-late\"}"), 3);

		List<MessageRecord> read = client.readWithPoll(QUEUE, 10, 1, 1, 100);

		assertTrue(read.isEmpty());
	}

	@Test
	void filteredReadReturnsOnlyMatchingMessages() throws SQLException {
		client.send(QUEUE, new Json("{\"kind\":\"other\"}"));
		Long wanted = client.send(QUEUE, new Json("{\"kind\":\"wanted\"}")).getFirst();

		List<MessageRecord> read = client.read(QUEUE, 10, 10, new Json("{\"kind\":\"wanted\"}"));

		assertEquals(List.of(wanted), msgIds(read));
	}

	@Test
	void filteredReadWithPollReturnsOnlyMatchingMessages() throws SQLException {
		client.send(QUEUE, new Json("{\"kind\":\"other\"}"));
		Long wanted = client.send(QUEUE, new Json("{\"kind\":\"wanted\"}")).getFirst();

		List<MessageRecord> read = client.readWithPoll(QUEUE, 10, 10, new Json("{\"kind\":\"wanted\"}"));

		assertEquals(List.of(wanted), msgIds(read));
	}

	@Test
	void filteredReadWithPollAndTimingReturnsOnlyMatchingMessages() throws SQLException {
		client.send(QUEUE, new Json("{\"kind\":\"other\"}"));
		Long wanted = client.send(QUEUE, new Json("{\"kind\":\"wanted\"}")).getFirst();

		List<MessageRecord> read = client.readWithPoll(QUEUE, 10, 10, 1, 100, new Json("{\"kind\":\"wanted\"}"));

		assertEquals(List.of(wanted), msgIds(read));
	}

	@Test
	void messageSentInRolledBackTransactionIsNeverReadable() throws SQLException {
		try (Connection connection = dataSource.getConnection()) {
			connection.setAutoCommit(false);
			new PgmqJdbcClient(connection).send(QUEUE, new Json("{\"rolled\":\"back\"}"));
			connection.rollback();
		}

		assertTrue(client.read(QUEUE, 10, 10).isEmpty());
	}

	@Test
	void queryTimeoutInsideOpenTransactionSurfacesTheCancellationNotTheAbortedTransaction() throws SQLException {
		try (Connection connection = dataSource.getConnection()) {
			connection.setAutoCommit(false);
			PgmqJdbcClient transactionalClient = new PgmqJdbcClient(connection, 1);

			SQLException thrown = assertThrows(SQLException.class, () -> transactionalClient.readWithPoll(QUEUE, 10, 1, 5, 100));

			assertEquals(PSQLState.QUERY_CANCELED.getState(), thrown.getSQLState());

			connection.rollback();
		}
	}

	@Test
	void queryTimeoutInAutocommitCancelsTheLongRunningStatement() throws SQLException {
		try (Connection connection = dataSource.getConnection()) {
			PgmqJdbcClient autocommitClient = new PgmqJdbcClient(connection, 1);

			SQLException thrown = assertThrows(SQLException.class, () -> autocommitClient.readWithPoll(QUEUE, 10, 1, 5, 100));

			assertEquals(PSQLState.QUERY_CANCELED.getState(), thrown.getSQLState());
		}
	}

	@Test
	void readMessageCarriesLastReadAt() throws SQLException {
		client.send(QUEUE, new Json("{\"read\":\"me\"}"));

		MessageRecord read = client.read(QUEUE, 10, 1).getFirst();

		assertNotNull(read.lastReadAt());
	}

	@Test
	void neverReadMessageHasNoLastReadAt() throws SQLException {
		client.send(QUEUE, new Json("{\"pop\":\"unread\"}"));

		MessageRecord popped = client.pop(QUEUE).orElseThrow();

		assertNull(popped.lastReadAt());
	}

	@Test
	void popWithQuantityRemovesUpToThatManyMessagesInOrder() throws SQLException {
		List<Long> ids = client.sendBatch(QUEUE, new Json[] { new Json("{\"n\":1}"), new Json("{\"n\":2}"), new Json("{\"n\":3}") });

		List<MessageRecord> popped = client.pop(QUEUE, 2);

		assertEquals(ids.subList(0, 2), msgIds(popped));
		assertEquals(List.of(ids.get(2)), msgIds(client.read(QUEUE, 10, 10)));
	}

	@Test
	void visibilityTimeoutInSecondsMakesAnInFlightMessageReadableAgain() throws SQLException {
		Long id = client.send(QUEUE, new Json("{\"vt\":\"seconds\"}")).getFirst();
		client.read(QUEUE, 60, 1);

		client.setVisibilityTimeout(QUEUE, id, 0);

		assertEquals(List.of(id), msgIds(client.read(QUEUE, 10, 10)));
	}

	@Test
	void visibilityTimeoutAsTimestampMakesAnInFlightMessageReadableAgain() throws SQLException {
		Long id = client.send(QUEUE, new Json("{\"vt\":\"timestamp\"}")).getFirst();
		client.read(QUEUE, 60, 1);

		Optional<MessageRecord> updated = client.setVisibilityTimeout(QUEUE, id, OffsetDateTime.now().minusMinutes(1));

		assertEquals(Optional.of(id), updated.map(MessageRecord::msgId));
		assertEquals(List.of(id), msgIds(client.read(QUEUE, 10, 10)));
	}

	@Test
	void batchVisibilityTimeoutInSecondsMakesInFlightMessagesReadableAgain() throws SQLException {
		List<Long> ids = client.sendBatch(QUEUE, new Json[] { new Json("{\"n\":1}"), new Json("{\"n\":2}") });
		client.read(QUEUE, 60, 2);

		List<MessageRecord> updated = client.setVisibilityTimeout(QUEUE, toArray(ids), 0);

		assertEquals(ids, sorted(msgIds(updated)));
		assertEquals(ids, msgIds(client.read(QUEUE, 10, 10)));
	}

	@Test
	void batchVisibilityTimeoutAsTimestampHidesMessagesUntilThatTime() throws SQLException {
		List<Long> ids = client.sendBatch(QUEUE, new Json[] { new Json("{\"n\":1}"), new Json("{\"n\":2}") });

		List<MessageRecord> updated = client.setVisibilityTimeout(QUEUE, toArray(ids), OffsetDateTime.now().plusHours(1));

		assertEquals(ids, sorted(msgIds(updated)));
		assertTrue(client.read(QUEUE, 10, 10).isEmpty());
	}

	@Test
	void readGroupedFillsTheBatchFromTheOldestGroupFirst() throws SQLException {
		List<Long> ids = sendToGroups("A", "B", "A", "A");

		List<MessageRecord> read = client.readGrouped(QUEUE, 10, 3);

		assertEquals(List.of(ids.get(0), ids.get(2), ids.get(3)), sorted(msgIds(read)));
	}

	@Test
	void readGroupedNeverSkipsAheadOfAnInFlightMessageOfTheSameGroup() throws SQLException {
		List<Long> ids = sendToGroups("A", "A", "B");
		client.readGrouped(QUEUE, 60, 1);

		List<MessageRecord> read = client.readGrouped(QUEUE, 10, 10);

		assertEquals(List.of(ids.get(2)), msgIds(read));
	}

	@Test
	void readGroupedWithPollWaitsForDelayedMessagesOfTheOldestGroup() throws SQLException {
		List<Long> ids = sendToGroupsWithDelay(1, "A", "B", "A");

		List<MessageRecord> read = client.readGroupedWithPoll(QUEUE, 10, 2);

		assertEquals(List.of(ids.get(0), ids.get(2)), sorted(msgIds(read)));
	}

	@Test
	void readGroupedWithPollAndTimingWaitsForDelayedMessagesOfTheOldestGroup() throws SQLException {
		List<Long> ids = sendToGroupsWithDelay(1, "A", "B", "A");

		List<MessageRecord> read = client.readGroupedWithPoll(QUEUE, 10, 2, 4, 100);

		assertEquals(List.of(ids.get(0), ids.get(2)), sorted(msgIds(read)));
	}

	@Test
	void readGroupedRrInterleavesGroupsKeepingOrderWithinEachGroup() throws SQLException {
		List<Long> ids = sendToGroups("A", "A", "B", "B");

		List<MessageRecord> read = client.readGroupedRr(QUEUE, 10, 4);

		assertEquals(List.of(ids.get(0), ids.get(2), ids.get(1), ids.get(3)), msgIds(read));
	}

	@Test
	void readGroupedRrWithPollInterleavesDelayedGroups() throws SQLException {
		List<Long> ids = sendToGroupsWithDelay(1, "A", "A", "B");

		List<MessageRecord> read = client.readGroupedRrWithPoll(QUEUE, 10, 3);

		assertEquals(List.of(ids.get(0), ids.get(2), ids.get(1)), msgIds(read));
	}

	@Test
	void readGroupedRrWithPollAndTimingInterleavesDelayedGroups() throws SQLException {
		List<Long> ids = sendToGroupsWithDelay(1, "A", "A", "B");

		List<MessageRecord> read = client.readGroupedRrWithPoll(QUEUE, 10, 3, 4, 100);

		assertEquals(List.of(ids.get(0), ids.get(2), ids.get(1)), msgIds(read));
	}

	@Test
	void readGroupedHeadReturnsAtMostTheHeadMessageOfEachGroup() throws SQLException {
		List<Long> ids = sendToGroups("A", "A", "B", "B");

		List<MessageRecord> read = client.readGroupedHead(QUEUE, 10, 10);

		assertEquals(List.of(ids.get(0), ids.get(2)), sorted(msgIds(read)));
	}

	@Test
	void readGroupedHeadWithPollReturnsTheHeadOfEachDelayedGroup() throws SQLException {
		List<Long> ids = sendToGroupsWithDelay(1, "A", "A", "B");

		List<MessageRecord> read = client.readGroupedHeadWithPoll(QUEUE, 10, 10);

		assertEquals(List.of(ids.get(0), ids.get(2)), sorted(msgIds(read)));
	}

	@Test
	void readGroupedHeadWithPollAndTimingReturnsTheHeadOfEachDelayedGroup() throws SQLException {
		List<Long> ids = sendToGroupsWithDelay(1, "A", "A", "B");

		List<MessageRecord> read = client.readGroupedHeadWithPoll(QUEUE, 10, 10, 4, 100);

		assertEquals(List.of(ids.get(0), ids.get(2)), sorted(msgIds(read)));
	}

	@Test
	void fifoIndexCanBeCreatedRepeatedlyOnAnExistingQueue() throws SQLException {
		List<Long> ids = sendToGroups("A");

		client.createFifoIndex(QUEUE);
		client.createFifoIndex(QUEUE);

		assertEquals(ids, msgIds(client.readGrouped(QUEUE, 10, 10)));
	}

	@Test
	void fifoIndexesCanBeCreatedOnAllExistingQueues() throws SQLException {
		List<Long> ids = sendToGroups("A");

		client.createFifoIndexesAll();

		assertEquals(ids, msgIds(client.readGrouped(QUEUE, 10, 10)));
	}

	@Test
	void boundTopicIsListedGloballyAndForItsQueue() throws SQLException {
		client.bindTopic("orders.*", QUEUE);

		List<TopicBinding> all = client.listTopicBindings();
		List<TopicBinding> forQueue = client.listTopicBindings(QUEUE);

		assertEquals(List.of("orders.*"), all.stream().map(TopicBinding::pattern).toList());
		assertEquals(QUEUE, forQueue.getFirst().queueName());
		assertNotNull(forQueue.getFirst().boundAt());
		assertNotNull(forQueue.getFirst().compiledRegex());
	}

	@Test
	void unboundTopicIsNoLongerListed() throws SQLException {
		client.bindTopic("orders.*", QUEUE);

		assertTrue(client.unbindTopic("orders.*", QUEUE));

		assertTrue(client.listTopicBindings(QUEUE).isEmpty());
		assertFalse(client.unbindTopic("orders.*", QUEUE));
	}

	@Test
	void sendTopicReachesEveryBoundQueue() throws SQLException {
		withQueue(OTHER_QUEUE, () -> {
			client.bindTopic("orders.*", QUEUE);
			client.bindTopic("orders.#", OTHER_QUEUE);

			int reached = client.sendTopic("orders.created", new Json("{\"id\":1}"));

			assertEquals(2, reached);
			assertEquals(1, client.read(QUEUE, 10, 10).size());
			assertEquals(1, client.read(OTHER_QUEUE, 10, 10).size());
		});
	}

	@Test
	void sendTopicWithDelayHidesTheMessageUntilTheDelayElapses() throws SQLException {
		client.bindTopic("orders.*", QUEUE);

		int reached = client.sendTopic("orders.created", new Json("{\"id\":1}"), 60);

		assertEquals(1, reached);
		assertTrue(client.read(QUEUE, 10, 10).isEmpty());
	}

	@Test
	void sendTopicWithHeadersAndDelayHidesTheMessageThenDeliversItsHeaders() throws SQLException {
		client.bindTopic("orders.*", QUEUE);

		client.sendTopic("orders.created", new Json("{\"id\":1}"), new Json("{\"source\":\"test\"}"), 2);

		assertTrue(client.read(QUEUE, 10, 10).isEmpty());
		assertEquals("{\"source\": \"test\"}", client.readWithPoll(QUEUE, 10, 1, 5, 100).getFirst().headers().value());
	}

	@Test
	void sendTopicWithoutMatchingBindingReachesNoQueue() throws SQLException {
		client.bindTopic("orders.*", QUEUE);

		assertEquals(0, client.sendTopic("invoices.created", new Json("{\"id\":1}")));
	}

	@Test
	void sendBatchTopicReturnsEveryEnqueuedCopy() throws SQLException {
		withQueue(OTHER_QUEUE, () -> {
			client.bindTopic("orders.*", QUEUE);
			client.bindTopic("orders.*", OTHER_QUEUE);

			List<TopicMessageId> sent = client.sendBatchTopic("orders.created", new Json[] { new Json("{\"id\":1}"), new Json("{\"id\":2}") });

			assertEquals(4, sent.size());
			assertEquals(msgIds(client.read(QUEUE, 10, 10)), sorted(sentIdsTo(QUEUE, sent)));
			assertEquals(msgIds(client.read(OTHER_QUEUE, 10, 10)), sorted(sentIdsTo(OTHER_QUEUE, sent)));
		});
	}

	@Test
	void sendBatchTopicWithHeadersDeliversThem() throws SQLException {
		client.bindTopic("orders.*", QUEUE);

		client.sendBatchTopic("orders.created", new Json[] { new Json("{\"id\":1}") }, new Json[] { new Json("{\"source\":\"test\"}") });

		assertEquals("{\"source\": \"test\"}", client.read(QUEUE, 10, 1).getFirst().headers().value());
	}

	@Test
	void sendBatchTopicWithMismatchedHeadersThrows() {
		Json[] msgs = { new Json("{\"id\":1}") };
		Json[] headers = { new Json("{\"h\":1}"), new Json("{\"h\":2}") };

		assertThrows(IllegalArgumentException.class, () -> client.sendBatchTopic("orders.created", msgs, headers));
		assertThrows(IllegalArgumentException.class, () -> client.sendBatchTopic("orders.created", msgs, headers, 0));
		assertThrows(IllegalArgumentException.class, () -> client.sendBatchTopic("orders.created", msgs, headers, OffsetDateTime.now()));
	}

	@Test
	void sendBatchTopicWithDelayHidesMessagesUntilTheDelayElapses() throws SQLException {
		client.bindTopic("orders.*", QUEUE);
		Json[] msgs = { new Json("{\"id\":1}") };
		Json[] headers = { new Json("{\"h\":1}") };
		OffsetDateTime inOneMinute = OffsetDateTime.now().plusMinutes(1);

		client.sendBatchTopic("orders.created", msgs, 60);
		client.sendBatchTopic("orders.created", msgs, inOneMinute);
		client.sendBatchTopic("orders.created", msgs, headers, 60);
		List<TopicMessageId> sent = client.sendBatchTopic("orders.created", msgs, headers, inOneMinute);

		assertEquals(1, sent.size());
		assertTrue(client.read(QUEUE, 10, 10).isEmpty());
	}

	@Test
	void testRoutingReturnsMatchingBindingsWithoutSending() throws SQLException {
		client.bindTopic("orders.*", QUEUE);
		client.bindTopic("invoices.*", QUEUE);

		List<RoutingMatch> matches = client.testRouting("orders.created");

		assertEquals(List.of("orders.*"), matches.stream().map(RoutingMatch::pattern).toList());
		assertEquals(QUEUE, matches.getFirst().queueName());
		assertNotNull(matches.getFirst().compiledRegex());
		assertTrue(client.read(QUEUE, 10, 10).isEmpty());
	}

	@Test
	void validRoutingKeyIsAcceptedAndInvalidOneRejected() throws SQLException {
		client.validateRoutingKey("orders.created");

		assertThrows(SQLException.class, () -> client.validateRoutingKey("orders.*"));
	}

	@Test
	void validTopicPatternIsAcceptedAndInvalidOneRejected() throws SQLException {
		client.validateTopicPattern("orders.#");

		assertThrows(SQLException.class, () -> client.validateTopicPattern("orders..created"));
	}

	@Test
	void enabledNotifyInsertIsListedWithDefaultThrottle() throws SQLException {
		client.enableNotifyInsert(QUEUE);

		List<NotifyInsertThrottle> throttles = client.listNotifyInsertThrottles();

		assertEquals(List.of(QUEUE), throttles.stream().map(NotifyInsertThrottle::queueName).toList());
		assertEquals(250, throttles.getFirst().throttleIntervalMs());
		assertNotNull(throttles.getFirst().lastNotifiedAt());
	}

	@Test
	void notifyInsertThrottleCanBeSetUpdatedAndDisabled() throws SQLException {
		client.enableNotifyInsert(QUEUE, 1000);
		assertEquals(1000, client.listNotifyInsertThrottles().getFirst().throttleIntervalMs());

		client.updateNotifyInsert(QUEUE, 50);
		assertEquals(50, client.listNotifyInsertThrottles().getFirst().throttleIntervalMs());

		client.disableNotifyInsert(QUEUE);
		assertTrue(client.listNotifyInsertThrottles().isEmpty());
	}

	@Test
	void listenerReceivesQueueNameWhenNotifyInsertIsCommitted() throws SQLException {
		try (Connection listening = dataSource.getConnection(); Connection producing = dataSource.getConnection()) {
			PgmqJdbcClient listener = new PgmqJdbcClient(listening);
			listener.listen(QUEUE);

			producing.setAutoCommit(false);
			new PgmqJdbcClient(producing).notifyInsert(QUEUE);
			producing.commit();

			assertEquals(Set.of(QUEUE), listener.pollInsertNotifications(5000));
		}
	}

	@Test
	void listenerReceivesNothingWhenNotifyInsertIsRolledBack() throws SQLException {
		try (Connection listening = dataSource.getConnection(); Connection producing = dataSource.getConnection()) {
			PgmqJdbcClient listener = new PgmqJdbcClient(listening);
			listener.listen(QUEUE);

			producing.setAutoCommit(false);
			new PgmqJdbcClient(producing).notifyInsert(QUEUE);
			producing.rollback();

			assertTrue(listener.pollInsertNotifications(500).isEmpty());
		}
	}

	@Test
	void listeningWorksOnQueueNamesThatNeedQuotingWithoutAlteringTheStatement() throws SQLException {
		String quotedName = "Mixed Case.\"queue\"";
		String injection = "x\"; SELECT pgmq.drop_queue('" + QUEUE + "'); --";
		try (Connection listening = dataSource.getConnection()) {
			PgmqJdbcClient listener = new PgmqJdbcClient(listening);
			listener.listen(quotedName);
			listener.listen(injection);

			client.notifyInsert(quotedName);
			client.notifyInsert(injection);

			assertEquals(Set.of(quotedName, injection), listener.pollInsertNotifications(5000));
			assertFalse(listedQueuesNamed(QUEUE).isEmpty());
		}
	}

	@Test
	void unlistenedQueueIsNoLongerDelivered() throws SQLException {
		try (Connection listening = dataSource.getConnection()) {
			PgmqJdbcClient listener = new PgmqJdbcClient(listening);
			listener.listen(QUEUE);

			listener.unlisten(QUEUE);
			client.notifyInsert(QUEUE);

			assertTrue(listener.pollInsertNotifications(500).isEmpty());
		}
	}

	@Test
	void insertListenerHandsTheQueueNameToTheConsumerWhenNotifyInsertIsCommitted() throws Exception {
		BlockingQueue<String> notifiedQueues = new LinkedBlockingQueue<>();
		try (Connection listening = dataSource.getConnection();
				PgmqInsertListener listener = PgmqInsertListener.start(listening, List.of(QUEUE), notifiedQueues::add, IGNORE_ERRORS)) {
			client.notifyInsert(QUEUE);

			assertEquals(QUEUE, notifiedQueues.poll(5, TimeUnit.SECONDS));
		}
	}

	@Test
	void insertListenerReportsAFailingConsumerAndKeepsDelivering() throws Exception {
		RuntimeException consumerFailure = new IllegalStateException("consumer failed");
		BlockingQueue<String> notifiedQueues = new LinkedBlockingQueue<>();
		BlockingQueue<Exception> errors = new LinkedBlockingQueue<>();
		AtomicBoolean firstNotification = new AtomicBoolean(true);
		Consumer<String> failingOnFirstNotification = queueName -> {
			if (firstNotification.getAndSet(false))
				throw consumerFailure;
			notifiedQueues.add(queueName);
		};
		try (Connection listening = dataSource.getConnection();
				PgmqInsertListener listener = PgmqInsertListener.start(listening, List.of(QUEUE), failingOnFirstNotification, errors::add)) {
			client.notifyInsert(QUEUE);
			assertEquals(consumerFailure, errors.poll(5, TimeUnit.SECONDS));

			client.notifyInsert(QUEUE);
			assertEquals(QUEUE, notifiedQueues.poll(5, TimeUnit.SECONDS));
		}
	}

	@Test
	void insertListenerReportsALostConnectionAndClosesQuietly() throws Exception {
		BlockingQueue<Exception> errors = new LinkedBlockingQueue<>();
		try (Connection listening = dataSource.getConnection();
				PgmqInsertListener listener = PgmqInsertListener.start(listening, List.of(QUEUE), queueName -> {
				}, errors::add)) {
			terminateBackendOf(listening);

			assertInstanceOf(SQLException.class, errors.poll(5, TimeUnit.SECONDS));
		}
	}

	@Test
	void closedInsertListenerStopsDeliveringAndHandsTheConnectionBack() throws Exception {
		BlockingQueue<String> notifiedQueues = new LinkedBlockingQueue<>();
		try (Connection listening = dataSource.getConnection()) {
			PgmqInsertListener.start(listening, List.of(QUEUE), notifiedQueues::add, IGNORE_ERRORS).close();

			client.notifyInsert(QUEUE);

			assertTrue(new PgmqJdbcClient(listening).pollInsertNotifications(500).isEmpty());
			assertTrue(notifiedQueues.isEmpty());
		}
	}

	@Test
	void insertListenerCanBeClosedFromItsOwnConsumer() throws Exception {
		AtomicReference<PgmqInsertListener> listener = new AtomicReference<>();
		CountDownLatch closed = new CountDownLatch(1);
		Consumer<String> closingListener = queueName -> {
			try {
				listener.get().close();
				closed.countDown();
			} catch (SQLException e) {
				throw new IllegalStateException(e);
			}
		};
		try (Connection listening = dataSource.getConnection()) {
			listener.set(PgmqInsertListener.start(listening, List.of(QUEUE), closingListener, IGNORE_ERRORS));

			client.notifyInsert(QUEUE);

			assertTrue(closed.await(5, TimeUnit.SECONDS));
		}
	}

	@Test
	void insertListenerRejectsAConnectionOutsideAutocommit() throws SQLException {
		try (Connection listening = dataSource.getConnection()) {
			listening.setAutoCommit(false);

			assertThrows(IllegalArgumentException.class, () -> PgmqInsertListener.start(listening, List.of(QUEUE), queueName -> {
			}, IGNORE_ERRORS));
		}
	}

	@Test
	void partitionedQueueWithDefaultsCanSendReadAndDrop() throws SQLException {
		client.createPartitioned(PARTITIONED_QUEUE);
		droppingAfterwards(PARTITIONED_QUEUE, () -> {
			Long id = client.send(PARTITIONED_QUEUE, new Json("{\"partitioned\":true}")).getFirst();

			assertEquals(List.of(id), msgIds(client.read(PARTITIONED_QUEUE, 10, 10)));
			assertTrue(listedQueuesNamed(PARTITIONED_QUEUE).stream().allMatch(QueueRecord::isPartitioned));
		});
		assertTrue(listedQueuesNamed(PARTITIONED_QUEUE).isEmpty());
	}

	@Test
	void partitionedQueueWithExplicitIntervalsCanSendAndRead() throws SQLException {
		client.createPartitioned(PARTITIONED_QUEUE, "1 day", "7 days");
		droppingAfterwards(PARTITIONED_QUEUE, () -> {
			Long id = client.send(PARTITIONED_QUEUE, new Json("{\"partitioned\":true}")).getFirst();

			assertEquals(List.of(id), msgIds(client.read(PARTITIONED_QUEUE, 10, 10)));
		});
	}

	@Test
	void partitionedQueueWithPremakeCanSendAndRead() throws SQLException {
		client.createPartitioned(PARTITIONED_QUEUE, "100", "1000", 2);
		droppingAfterwards(PARTITIONED_QUEUE, () -> {
			Long id = client.send(PARTITIONED_QUEUE, new Json("{\"partitioned\":true}")).getFirst();

			assertEquals(List.of(id), msgIds(client.read(PARTITIONED_QUEUE, 10, 10)));
		});
	}

	@Test
	void archiveConvertedToPartitionedWithDefaultsKeepsArchiving() throws SQLException {
		withQueue("convert_default_queue", () -> {
			client.convertArchivePartitioned("convert_default_queue");

			assertArchivesSentMessage("convert_default_queue");
		});
	}

	@Test
	void archiveConvertedToPartitionedWithExplicitIntervalsKeepsArchiving() throws SQLException {
		withQueue("convert_explicit_queue", () -> {
			client.convertArchivePartitioned("convert_explicit_queue", "1 day", "7 days");

			assertArchivesSentMessage("convert_explicit_queue");
		});
	}

	@Test
	void archiveConvertedToPartitionedWithLeadingPartitionKeepsArchiving() throws SQLException {
		withQueue("convert_leading_queue", () -> {
			client.convertArchivePartitioned("convert_leading_queue", "100", "1000", 2);

			assertArchivesSentMessage("convert_leading_queue");
		});
	}

	@Test
	void queueNameLongerThan47CharactersIsRejected() throws SQLException {
		client.validateQueueName("q".repeat(47));

		assertThrows(SQLException.class, () -> client.validateQueueName("q".repeat(48)));
	}

	@Test
	void metricsOfPartitionedQueueExposeDefaultPartitionLength() throws SQLException {
		client.createPartitioned(PARTITIONED_QUEUE);
		droppingAfterwards(PARTITIONED_QUEUE, () -> assertEquals(0L, client.metrics(PARTITIONED_QUEUE).defaultPartitionLength()));
	}

	@Test
	void metricsOfNonPartitionedQueueHaveNoDefaultPartitionLength() throws SQLException {
		assertNull(client.metrics(QUEUE).defaultPartitionLength());
	}

	@Test
	void queueLengthCountsWaitingAndInFlightMessages() throws SQLException {
		client.sendBatch(QUEUE, new Json[] { new Json("{\"m\":1}"), new Json("{\"m\":2}") });
		client.read(QUEUE, 60, 1);

		MetricResult metrics = client.metrics(QUEUE);

		assertEquals(2, metrics.queueLength());
		assertEquals(1, metrics.queueVisibleLength());
	}

	private List<Long> sendToGroups(String... groups) throws SQLException {
		return client.sendBatch(QUEUE, messagesFor(groups), groupHeaders(groups));
	}

	private List<Long> sendToGroupsWithDelay(int delaySeconds, String... groups) throws SQLException {
		return client.sendBatch(QUEUE, messagesFor(groups), groupHeaders(groups), delaySeconds);
	}

	private static Json[] messagesFor(String... groups) {
		return Arrays.stream(groups).map(group -> new Json("{\"group\":\"" + group + "\"}")).toArray(Json[]::new);
	}

	private static Json[] groupHeaders(String... groups) {
		return Arrays.stream(groups).map(group -> new Json("{\"x-pgmq-group\":\"" + group + "\"}")).toArray(Json[]::new);
	}

	private static long[] toArray(List<Long> ids) {
		return ids.stream().mapToLong(Long::longValue).toArray();
	}

	private static List<Long> sorted(List<Long> ids) {
		return ids.stream().sorted().toList();
	}

	private static List<String> headersOnceVisible(List<Long> ids) throws SQLException {
		client.setVisibilityTimeout(QUEUE, toArray(ids), OffsetDateTime.now().minusMinutes(1));
		return client.read(QUEUE, 10, 10).stream().map(record -> record.headers().value()).toList();
	}

	private static List<QueueRecord> listedQueuesNamed(String queueName) throws SQLException {
		return client.listQueues().stream().filter(queue -> queue.queueName().equals(queueName)).toList();
	}

	private static void assertArchivesSentMessage(String queueName) throws SQLException {
		Long id = client.send(queueName, new Json("{\"archive\":\"me\"}")).getFirst();
		assertTrue(client.archive(queueName, id));
	}

	private static List<Long> sentIdsTo(String queueName, List<TopicMessageId> sent) {
		return sent.stream().filter(id -> id.queueName().equals(queueName)).map(TopicMessageId::msgId).toList();
	}

	private interface SqlAction {
		void run() throws SQLException;
	}

	private static void withQueue(String queueName, SqlAction action) throws SQLException {
		client.create(queueName);
		droppingAfterwards(queueName, action);
	}

	private static void droppingAfterwards(String queueName, SqlAction action) throws SQLException {
		try {
			action.run();
		} finally {
			client.drop(queueName);
		}
	}

	private static List<Long> msgIds(List<MessageRecord> records) {
		return records.stream().map(MessageRecord::msgId).toList();
	}

	private static void terminateBackendOf(Connection connection) throws SQLException {
		int backendPid = connection.unwrap(PGConnection.class).getBackendPID();
		try (Connection admin = dataSource.getConnection(); Statement statement = admin.createStatement()) {
			statement.execute("SELECT pg_terminate_backend(" + backendPid + ")");
		}
	}
}
