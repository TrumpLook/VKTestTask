package org.example.models;

import java.util.List;

public class RangeBuffer {
    List<DBRecord> records;
    String nextKey;

    public RangeBuffer(List<DBRecord> records, String nextKey) {
        this.records = records;
        this.nextKey = nextKey;
    }

    public void setRecords(List<DBRecord> records) {
        this.records = records;
    }

    public void setNextKey(String nextKey) {
        this.nextKey = nextKey;
    }

    public List<DBRecord> getRecords() {
        return records;
    }

    public String getNextKey() {
        return nextKey;
    }
}
