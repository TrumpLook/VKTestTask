package org.example.TarantoolClient;

import io.tarantool.client.TarantoolClient;
import io.tarantool.client.box.TarantoolBoxClient;
import io.tarantool.client.factory.TarantoolFactory;


public class TarantoolClientManager {
    public TarantoolClientManager() {
    }

    public TarantoolBoxClient creatClient() throws Exception {
        return TarantoolFactory.box()
                .withHost("127.0.0.1")
                .withPort(3301)
                .withUser("guest")
                .build();
    }
}
