package org.andreaesposito.pgmq.jdbc.client;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;

public record NotifyInsertThrottle(String queueName, int throttleIntervalMs, OffsetDateTime lastNotifiedAt) {

	public static List<NotifyInsertThrottle> extract(ResultSet rs) throws SQLException {
		List<NotifyInsertThrottle> results = new ArrayList<>();
		while (rs.next()) {
			results.add(new NotifyInsertThrottle(rs.getString("queue_name"), rs.getInt("throttle_interval_ms"), rs.getObject("last_notified_at", OffsetDateTime.class)));
		}
		return results;
	}
}
