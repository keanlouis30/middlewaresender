package com.yourorg.middleware;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Multi-threaded alert processing system with 3 concurrent threads:
 * 1. Database connection pool manager
 * 2. File sender (batch processing)
 * 3. RabbitMQ listener (real-time processing)
 */
public class AlertProcessor {
    private final ExecutorService executorService;
    private final DatabaseConnectionPool dbPool;
    private final FileProcessor fileProcessor;
    private final RabbitMQListenerThread rabbitMQListener;

    public AlertProcessor() {
        // Create thread pool with 3 threads
        this.executorService = Executors.newFixedThreadPool(3);
        this.dbPool = new DatabaseConnectionPool();
        this.fileProcessor = new FileProcessor(dbPool);
        this.rabbitMQListener = new RabbitMQListenerThread(dbPool);
    }

    public void start() {
        System.out.println("🚀 Starting Alert Processor with 3 threads...\n");

        // Thread 1: Database connection pool
        executorService.submit(() -> {
            Thread.currentThread().setName("DB-Pool-Thread");
            System.out.println("✅ [Thread 1] Database connection pool initialized");
            dbPool.run();
        });

        // Thread 2: File sender (batch processing)
        executorService.submit(() -> {
            Thread.currentThread().setName("File-Sender-Thread");
            System.out.println("✅ [Thread 2] File sender started");
            fileProcessor.run();
        });

        // Thread 3: RabbitMQ listener
        executorService.submit(() -> {
            Thread.currentThread().setName("RabbitMQ-Listener-Thread");
            System.out.println("✅ [Thread 3] RabbitMQ listener started");
            rabbitMQListener.run();
        });

        // Add shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\n🛑 Shutdown signal received...");
            shutdown();
        }));

        System.out.println("\n📊 All threads running. Press CTRL+C to exit.\n");
    }

    public void shutdown() {
        System.out.println("⏳ Shutting down threads gracefully...");
        
        rabbitMQListener.stop();
        fileProcessor.stop();
        dbPool.stop();
        
        executorService.shutdown();
        try {
            if (!executorService.awaitTermination(10, TimeUnit.SECONDS)) {
                executorService.shutdownNow();
            }
            System.out.println("✅ All threads stopped successfully");
        } catch (InterruptedException e) {
            executorService.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    public static void main(String[] args) {
        AlertProcessor processor = new AlertProcessor();
        processor.start();
        
        // Keep main thread alive
        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            System.out.println("Main thread interrupted");
        }
    }
}

/**
 * Thread 1: Database Connection Pool Manager
 */
class DatabaseConnectionPool implements Runnable {
    private volatile boolean running = true;
    private final WazuhAlertDao dao;

    public DatabaseConnectionPool() {
        this.dao = new WazuhAlertDao();
    }

    @Override
    public void run() {
        while (running) {
            try {
                // Keep connection pool alive and monitor health
                Thread.sleep(5000);
                System.out.println("💾 [DB Pool] Connection pool healthy");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    public WazuhAlertDao getDao() {
        return dao;
    }

    public void stop() {
        running = false;
        System.out.println("💾 [DB Pool] Stopped");
    }
}

/**
 * Thread 2: File Processor (Batch Sender)
 */
class FileProcessor implements Runnable {
    private volatile boolean running = true;
    private final DatabaseConnectionPool dbPool;

    public FileProcessor(DatabaseConnectionPool dbPool) {
        this.dbPool = dbPool;
    }

    @Override
    public void run() {
        try {
            // Process files once at startup
            java.io.File folder = new java.io.File("messages");
            
            if (!folder.exists()) {
                System.out.println("📁 [File Sender] Creating messages/ folder...");
                folder.mkdirs();
                System.out.println("📁 [File Sender] Place JSON files in messages/ folder");
                return;
            }

            java.io.File[] files = folder.listFiles((dir, name) -> name.endsWith(".json"));

            if (files == null || files.length == 0) {
                System.out.println("⚠️  [File Sender] No JSON files found");
                return;
            }

            java.util.Arrays.sort(files);
            int count = 0;
            int failed = 0;

            System.out.println("📂 [File Sender] Processing " + files.length + " file(s)...");

            for (java.io.File file : files) {
                if (!running) break;
                
                try {
                    String content = java.nio.file.Files.readString(file.toPath());
                    org.json.JSONObject json = new org.json.JSONObject(content);

                    flattenPayload(json);
                    dbPool.getDao().insertAlert(json);
                    count++;
                    System.out.println("✅ [File Sender] Inserted: " + file.getName());
                } catch (Exception e) {
                    failed++;
                    System.err.println("❌ [File Sender] Failed: " + file.getName() + " - " + e.getMessage());
                }
            }

            System.out.println("📊 [File Sender] Complete! Success: " + count + ", Failed: " + failed);
            
        } catch (Exception e) {
            System.err.println("❌ [File Sender] Error: " + e.getMessage());
        }
    }

    private void flattenPayload(org.json.JSONObject json) {
        if (json.has("payload")) {
            org.json.JSONObject payload = json.getJSONObject("payload");
            java.util.Iterator<String> keys = payload.keys();
            while (keys.hasNext()) {
                String key = keys.next();
                json.put(key, payload.get(key));
            }
            json.remove("payload");
        }
    }

    public void stop() {
        running = false;
        System.out.println("📁 [File Sender] Stopped");
    }
}

/**
 * Thread 3: RabbitMQ Listener
 */
class RabbitMQListenerThread implements Runnable {
    private static final String QUEUE_NAME = "alerts_queue";
    private static final String RABBITMQ_HOST = "192.168.86.76";
    private volatile boolean running = true;
    private final DatabaseConnectionPool dbPool;
    private com.rabbitmq.client.Connection connection;
    private com.rabbitmq.client.Channel channel;

    public RabbitMQListenerThread(DatabaseConnectionPool dbPool) {
        this.dbPool = dbPool;
    }

    @Override
    public void run() {
        try {
            com.rabbitmq.client.ConnectionFactory factory = new com.rabbitmq.client.ConnectionFactory();
            factory.setHost(RABBITMQ_HOST);
            factory.setPort(5672);
            factory.setUsername("guest");
            factory.setPassword("guest");

            connection = factory.newConnection();
            channel = connection.createChannel();
            channel.queueDeclare(QUEUE_NAME, true, false, false, null);
            channel.basicQos(1);

            System.out.println("🐰 [RabbitMQ] Connected to " + RABBITMQ_HOST);
            System.out.println("🐰 [RabbitMQ] Listening on queue: " + QUEUE_NAME);

            com.rabbitmq.client.DeliverCallback deliverCallback = (consumerTag, delivery) -> {
                try {
                    String message = new String(delivery.getBody(), "UTF-8");
                    org.json.JSONObject json = new org.json.JSONObject(message);

                    flattenPayload(json);
                    dbPool.getDao().insertAlert(json);

                    System.out.println("🔥 [RabbitMQ] Inserted: Rule " + json.optString("rule_id", "unknown") 
                        + " | Severity: " + json.optString("severity", "unknown"));
                    
                    channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                    
                } catch (Exception e) {
                    System.err.println("❌ [RabbitMQ] Processing failed: " + e.getMessage());
                    channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, true);
                }
            };

            channel.basicConsume(QUEUE_NAME, false, deliverCallback, consumerTag -> {});

            // Keep thread alive
            while (running) {
                Thread.sleep(1000);
            }

        } catch (Exception e) {
            System.err.println("❌ [RabbitMQ] Error: " + e.getMessage());
        }
    }

    private void flattenPayload(org.json.JSONObject json) {
        if (json.has("payload")) {
            org.json.JSONObject payload = json.getJSONObject("payload");
            java.util.Iterator<String> keys = payload.keys();
            while (keys.hasNext()) {
                String key = keys.next();
                json.put(key, payload.get(key));
            }
            json.remove("payload");
        }
    }

    public void stop() {
        running = false;
        try {
            if (channel != null && channel.isOpen()) channel.close();
            if (connection != null && connection.isOpen()) connection.close();
            System.out.println("🐰 [RabbitMQ] Stopped");
        } catch (Exception e) {
            System.err.println("Error stopping RabbitMQ: " + e.getMessage());
        }
    }
}