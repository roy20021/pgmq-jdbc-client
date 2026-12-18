package org.andreaesposito.pgmq.jdbc.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.postgresql.ds.PGSimpleDataSource;
import org.postgresql.util.PSQLState;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class PgMqJdbcClientTest {

	@SuppressWarnings("resource")
	@Container
	public static GenericContainer<?> database = new GenericContainer<>(DockerImageName.parse("ghcr.io/pgmq/pg17-pgmq:v1.13.2")).withEnv("POSTGRES_PASSWORD", "postgres").withExposedPorts(5432);

	private static PGSimpleDataSource dataSource;
	private static PgmqJdbcClient client;
	private static final String QUEUE = "test_queue";

	@BeforeAll
	static void setUpAll() throws SQLException {
		dataSource = new PGSimpleDataSource();
		dataSource.setServerNames(new String[] { database.getHost() });
		dataSource.setUser("postgres");
		dataSource.setPassword("postgres");
		dataSource.setPortNumbers(new int[] { database.getFirstMappedPort() });

		dataSource.getConnection().createStatement().execute("CREATE EXTENSION IF NOT EXISTS pgmq");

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

	private static List<Long> msgIds(List<MessageRecord> records) {
		return records.stream().map(MessageRecord::msgId).toList();
	}
}
