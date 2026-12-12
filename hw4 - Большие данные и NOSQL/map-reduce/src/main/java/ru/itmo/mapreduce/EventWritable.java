package ru.itmo.mapreduce;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import org.apache.hadoop.io.Writable;

public class EventWritable implements Writable {
    private long count;
    private long amount;

    public EventWritable() {
    }

    public void setCount(long count) {
        this.count = count;
    }

    public void setAmount(long amount) {
        this.amount = amount;
    }

    public long getCount() {
        return count;
    }

    public long getAmount() {
        return amount;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(count);
        out.writeLong(amount);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        count = in.readLong();
        amount = in.readLong();
    }

    @Override
    public String toString() {
        return count + "\t" + amount;
    }
}
