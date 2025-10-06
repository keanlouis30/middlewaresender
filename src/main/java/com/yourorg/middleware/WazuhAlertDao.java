package com.yourorg.middleware;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import org.json.JSONObject;

public class WazuhAlertDao {
    private static final String DB_URL = "jdbc:postgresql://192.168.86.28:5432/wazuhdb";
    private static final String DB_USER = "postgres";  
    private static final String DB_PASSWORD = "postgres";  

    public List<JSONObject> findBySeverity(String severity) throws Exception {
        List<JSONObject> alerts = new ArrayList<>();
        
        // Load PostgreSQL driver
        Class.forName("org.postgresql.Driver");
        
        try (Connection conn = DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD)) {
            String sql = "SELECT * FROM wazuh_alerts WHERE severity = ? ORDER BY timestamp DESC";
            
            try (PreparedStatement stmt = conn.prepareStatement(sql)) {
                stmt.setString(1, severity);
                
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        JSONObject alert = new JSONObject();
                        alert.put("id", rs.getLong("id"));
                        alert.put("timestamp", rs.getTimestamp("timestamp").toString());
                        alert.put("agent_id", rs.getString("agent_id"));
                        alert.put("agent_name", rs.getString("agent_name"));
                        alert.put("rule_id", rs.getString("rule_id"));
                        alert.put("rule_description", rs.getString("rule_description"));
                        alert.put("severity", rs.getString("severity"));
                        alert.put("source_ip", rs.getString("source_ip"));
                        
                        // ✅ Match correct column name (jsonb)
                        alert.put("full_alert", rs.getString("full_alert"));
                        
                        alerts.add(alert);
                    }
                }
            }
        }
        
        return alerts;
    }

    public void insertAlert(JSONObject alert) throws Exception {
        // Load PostgreSQL driver
        Class.forName("org.postgresql.Driver");
        
        try (Connection conn = DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD)) {
            // ✅ Match your actual table column names
            String sql = "INSERT INTO wazuh_alerts (timestamp, agent_id, agent_name, rule_id, " +
                        "rule_description, severity, source_ip, full_alert) VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
            
            try (PreparedStatement stmt = conn.prepareStatement(sql)) {
                // Parse timestamp - handle different formats
                String timestampStr = alert.optString("timestamp", "");
                Timestamp timestamp;
                if (timestampStr.isEmpty()) {
                    timestamp = new Timestamp(System.currentTimeMillis());
                } else {
                    try {
                        timestamp = Timestamp.valueOf(timestampStr.replace("T", " ").substring(0, 19));
                    } catch (Exception e) {
                        timestamp = new Timestamp(System.currentTimeMillis());
                    }
                }
                
                stmt.setTimestamp(1, timestamp);
                stmt.setString(2, alert.optString("agent_id", "unknown"));
                stmt.setString(3, alert.optString("agent_name", "unknown"));
                stmt.setString(4, alert.optString("rule_id", "unknown"));
                stmt.setString(5, alert.optString("rule_description", ""));
                stmt.setString(6, alert.optString("severity", "low"));
                stmt.setString(7, alert.optString("source_ip", ""));
                
                // ✅ Correct JSONB handling
                stmt.setObject(8, alert.optJSONObject("full_alert") != null ?
                        alert.getJSONObject("full_alert").toString() : "{}", java.sql.Types.OTHER);
                
                stmt.executeUpdate();
            }
        }
    }
}
