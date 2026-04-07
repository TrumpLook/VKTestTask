package org.example;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import org.example.TarantoolClient.TarantoolClientManager;
import org.example.grpc.KeyValueServiceImpl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Main {
    private static final Logger log = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) {
        try {

            Server server = ServerBuilder.forPort(8081)
                    .addService(new KeyValueServiceImpl(new TarantoolClientManager(), "kv"))
                    .build();

            server.start();

            log.info("Server started on port 8081");
            log.info("Waiting for requests");

            server.awaitTermination();
        } catch (Exception e) {
            log.error("Failed to start server", e);
        }
    }
}
