package org.example.repositories;

import io.tarantool.client.box.TarantoolBoxClient;
import io.tarantool.client.box.TarantoolBoxSpace;
import io.tarantool.client.box.options.SelectOptions;
import io.tarantool.core.protocol.BoxIterator;
import org.example.models.DBRecord;
import org.example.models.RangeBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutionException;

public class KvRepository {
    private static final Logger log = LoggerFactory.getLogger(KvRepository.class);
    private final TarantoolBoxClient boxClient;
    private final String spaceName;
    private final TarantoolBoxSpace space;

    public KvRepository(TarantoolBoxClient boxClient, String spaceName) {
        this.boxClient = boxClient;
        this.spaceName = spaceName;
        this.space = boxClient.space(spaceName);
    }

    public void put(String key, byte[] value) throws ExecutionException, InterruptedException {
        log.info("Saving record for key={}", key);
        space.replace(Arrays.asList(key, value)).get();
    }

    public Optional<DBRecord> get(String key) throws ExecutionException, InterruptedException {
        log.info("Getting record for key={}", key);
        var response = space.select(List.of(key)).get();
        var tuples = response.get();
        if (tuples.isEmpty()){
            log.info("Record not found for key={}", key);
            return Optional.empty();
        }
        else {
            DBRecord record = new DBRecord((String) tuples.get(0).get().get(0), (byte[]) tuples.get(0).get().get(1));
            return Optional.of(record);
        }
    }

    public boolean delete(String key) throws ExecutionException, InterruptedException {
        log.info("Deleting record for key={}", key);
        var tuple = space.delete(List.of(key)).get();
        return tuple != null;
    }


    public RangeBuffer rangeBuffer(String startKey, String keyTo, int bufferSize)
            throws ExecutionException, InterruptedException {
        log.info("Loading range buffer: start={}, finish={}, size={}", startKey, keyTo, bufferSize);

        var options = SelectOptions.builder()
                .withIterator(BoxIterator.GE)
                .withLimit(bufferSize)
                .build();

        var response = space.select(List.of(startKey), options).get();
        var tuples = response.get();

        List<DBRecord> records = new ArrayList<>();
        String nextKey = null;

        for (var tuple : tuples) {
            var fields = tuple.get();

            String key = (String) fields.get(0);
            if (key.compareTo(keyTo) >= 0) {
                break;
            }

            byte[] value = (byte[]) fields.get(1);
            records.add(new DBRecord(key, value));
            nextKey = key;
        }

        if (records.isEmpty() || records.size() < bufferSize) {
            nextKey = null;
        }

        return new RangeBuffer(records, nextKey);
    }

    public long count() throws ExecutionException, InterruptedException {
        log.info("Counting records in space={}", spaceName);
        var response = boxClient.eval("return box.space." + spaceName + ":len()").get();
        var values = response.get();
        return ((Number) values.get(0)).longValue();
    }
}
