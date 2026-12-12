package ru.itmo.mapreduce;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;

public class TypeCounter {

    public static class TokenizerMapper extends Mapper<LongWritable, Text, Text, EventWritable> {

        private final Text type = new Text();
        private final EventWritable amount = new EventWritable();

        public enum MissCounters {
            BAD_ROWS
        }

        @Override
        protected void map(LongWritable key, Text value, Mapper<LongWritable, Text, Text, EventWritable>.Context context) throws IOException, InterruptedException {
            String[] vals = value.toString().split(",");
            if (vals.length != 5) {
                context.getCounter(MissCounters.BAD_ROWS).increment(1);
                return;
            }
            try {
                amount.setAmount(Long.parseLong(vals[4]));
            } catch (NumberFormatException e) {
                context.getCounter(MissCounters.BAD_ROWS).increment(1);
                return;
            }
            amount.setCount(1);
            type.set(vals[2]);
            context.write(type, amount);
        }
    }

    public static class SumReducer extends Reducer<Text, EventWritable, Text, EventWritable> {
        private final EventWritable amount = new EventWritable();

        @Override
        protected void reduce(Text key, Iterable<EventWritable> values, Reducer<Text, EventWritable, Text, EventWritable>.Context context) throws IOException, InterruptedException {
            long sum = 0;
            long count = 0;
            for (EventWritable val : values) {
                count += val.getCount();
                sum += val.getAmount();
            }
            amount.setAmount(sum);
            amount.setCount(count);
            context.write(key, amount);
        }
    }

    public static void main(String[] args) throws IOException, InterruptedException, ClassNotFoundException {
        Configuration conf = new Configuration();
        String[] otherArgs = new GenericOptionsParser(conf, args).getRemainingArgs();
        if (otherArgs.length < 2) {
            System.err.println("Usage: TypeCounter <in> <out>");
            System.exit(2);
        }
        Job job = Job.getInstance(conf, "Event type aggregator");

        job.setJarByClass(TypeCounter.class);

        job.setMapperClass(TokenizerMapper.class);
        job.setReducerClass(SumReducer.class);

        if (args.length >= 3 && "combiner".equalsIgnoreCase(args[2])) {
            job.setCombinerClass(SumReducer.class);
        }

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(EventWritable.class);

        FileInputFormat.addInputPath(job, new Path(otherArgs[0]));
        FileOutputFormat.setOutputPath(job, new Path(otherArgs[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
