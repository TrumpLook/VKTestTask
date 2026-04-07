package org.example.grpc;

import com.example.grpc.KeyValueServiceGrpc;
import com.example.grpc.Kv;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.tarantool.client.box.TarantoolBoxClient;
import io.tarantool.client.box.TarantoolBoxSpace;
import io.tarantool.client.factory.TarantoolFactory;
import org.example.TarantoolClient.TarantoolClientManager;
import org.example.models.DBRecord;
import org.example.repositories.KvRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;
import java.util.concurrent.ExecutionException;

public class KeyValueServiceImpl extends KeyValueServiceGrpc.KeyValueServiceImplBase {
    private static final Logger log = LoggerFactory.getLogger(KeyValueServiceImpl.class);

    TarantoolBoxClient BoxClient;

    TarantoolBoxSpace space;

    KvRepository kvRepository;

    public KeyValueServiceImpl(TarantoolClientManager TarantoolClientManager, String spaceName) throws Exception {
        this.BoxClient = TarantoolClientManager.creatClient();
        this.space = BoxClient.space(spaceName);
        this.kvRepository = new KvRepository(BoxClient, spaceName);
    }


    @Override
    public void put(Kv.PutRequest request, StreamObserver<Kv.PutResponse> responseObserver){
        try {
            log.info("Put request for key={}", request.getKey());
            byte[] value;

            if (request.getValue().getIsNull()) {
                value = null;
            } else {
                value = request.getValue().getValue().toByteArray();
            }

            kvRepository.put(request.getKey(), value);

            Kv.PutResponse response = Kv.PutResponse.newBuilder()
                    .setResult(true)
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("Put failed for key={}", request.getKey(), e);
            responseObserver.onError(
                    io.grpc.Status.INTERNAL
                            .withDescription("failed to put value")
                            .withCause(e)
                            .asRuntimeException()
            );
        }
    }

    @Override
    public void get(Kv.GetRequest request, StreamObserver<Kv.GetResponse> responseObserver){
        try {
            log.info("Get request for key={}", request.getKey());
            Optional<DBRecord> optionalRecord = kvRepository.get(request.getKey());

            if (optionalRecord.isEmpty()){
                log.info("Key not found: {}", request.getKey());
                Kv.GetResponse response = Kv.GetResponse.newBuilder()
                        .setIsFound(false)
                        .build();

                responseObserver.onNext(response);
                responseObserver.onCompleted();
            }
            else{
                DBRecord record = optionalRecord.get();
                if (record.getValue() == null){
                    Kv.NullableBytes nullableBytes = Kv.NullableBytes.newBuilder()
                            .setIsNull(true)
                            .build();

                    Kv.GetResponse response = Kv.GetResponse.newBuilder()
                            .setIsFound(true)
                            .setValue(nullableBytes)
                            .build();

                    responseObserver.onNext(response);
                    responseObserver.onCompleted();
                }
                else {
                    Kv.NullableBytes nullableBytes = Kv.NullableBytes.newBuilder()
                            .setIsNull(false)
                            .setValue(ByteString.copyFrom(record.getValue()))
                            .build();
                    Kv.GetResponse response = Kv.GetResponse.newBuilder()
                            .setIsFound(true)
                            .setValue(nullableBytes)
                            .build();

                    responseObserver.onNext(response);
                    responseObserver.onCompleted();
                }
            }



        } catch (Exception e) {
            log.error("Get failed for key={}", request.getKey(), e);
            responseObserver.onError(
                    Status.INTERNAL
                            .withDescription("failed to get value")
                            .withCause(e)
                            .asRuntimeException()
            );
        }
    }

    @Override
    public void delete(Kv.DeleteRequest request, StreamObserver<Kv.DeleteResponse> responseObserver){
        try {
            log.info("Delete request for key={}", request.getKey());
            boolean isDelete = kvRepository.delete(request.getKey());
            Kv.DeleteResponse response = Kv.DeleteResponse.newBuilder()
                    .setResult(isDelete)
                    .build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();

        } catch (Exception e) {
            log.error("Delete failed for key={}", request.getKey(), e);
            responseObserver.onError(
                    Status.INTERNAL
                            .withDescription("failed to delete value")
                            .withCause(e)
                            .asRuntimeException()
            );
        }
    }

    @Override
    public void range(Kv.RangeRequest request, StreamObserver<Kv.RangeResponse> responseObserver) {
        try {
            log.info("Range request for start={}, finish={}", request.getKeyStart(), request.getKeyFinish());
            String currentKey = request.getKeyStart();
            String finishKey = request.getKeyFinish();
            String previousLastKey = null;
            int bufferSize = 1000;

            while (currentKey != null) {
                var buffer = kvRepository.rangeBuffer(currentKey, finishKey, bufferSize);
                var records = buffer.getRecords();

                if (records.isEmpty()) {
                    break;
                }

                String lastSentKey = null;

                for (DBRecord record : records) {
                    if (previousLastKey != null && previousLastKey.equals(record.getKey())) {
                        continue;
                    }

                    Kv.NullableBytes.Builder valueBuilder = Kv.NullableBytes.newBuilder();
                    if (record.getValue() == null) {
                        valueBuilder.setIsNull(true);
                    } else {
                        valueBuilder.setIsNull(false);
                        valueBuilder.setValue(ByteString.copyFrom(record.getValue()));
                    }

                    Kv.RangeResponse response = Kv.RangeResponse.newBuilder()
                            .setKey(record.getKey())
                            .setValue(valueBuilder.build())
                            .build();

                    responseObserver.onNext(response);
                    lastSentKey = record.getKey();
                }

                if (lastSentKey == null || buffer.getNextKey() == null) {
                    break;
                }

                previousLastKey = lastSentKey;
                currentKey = buffer.getNextKey();
            }

            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("Range failed for start={}, finish={}", request.getKeyStart(), request.getKeyFinish(), e);
            responseObserver.onError(
                    Status.INTERNAL
                            .withDescription("failed to range values")
                            .withCause(e)
                            .asRuntimeException()
            );
        }
    }

    @Override
    public void count(Kv.CountRequest request, StreamObserver<Kv.CountResponse> responseObserver){
        try {
            log.info("Count request");
            long counter = kvRepository.count();

            Kv.CountResponse response = Kv.CountResponse.newBuilder()
                    .setValue(counter)
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
        }catch (Exception e) {
            log.error("Count failed", e);
            responseObserver.onError(
                    Status.INTERNAL
                            .withDescription("failed to count")
                            .withCause(e)
                            .asRuntimeException()
            );
        }
    }
}
