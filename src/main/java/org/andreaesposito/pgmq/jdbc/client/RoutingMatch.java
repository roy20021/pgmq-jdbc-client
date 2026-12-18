package org.andreaesposito.pgmq.jdbc.client;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

public record RoutingMatch(String pattern, String queueName, String compiledRegex) {

	public static List<RoutingMatch> extract(ResultSet rs) throws SQLException {
		List<RoutingMatch> results = new ArrayList<>();
		while (rs.next()) {
			results.add(new RoutingMatch(rs.getString("pattern"), rs.getString("queue_name"), rs.getString("compiled_regex")));
		}
		return results;
	}
}
