package org.mihara.bdp;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.IOException;

public class PrecipitationAnalysis {

    // Mapper: emits (locationId) as key and (date,precipitation) as value
    public static class PrecipitationMapper extends Mapper<LongWritable, Text, Text, Text> {
        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString();
            if (line.startsWith("location_id")) return; // skip header

            String[] fields = line.split(",");
            if (fields.length < 12) return; // skip malformed rows

            try {
                String locationId = fields[0];
                String date = fields[1];
                double precipitation = Double.parseDouble(fields[11]);

                context.write(new Text(locationId), new Text(date + "," + precipitation));
            } catch (Exception e) {
                // ignore bad records
            }
        }
    }

    // Reducer: finds the maximum precipitation and its date per locationId
    public static class PrecipitationReducer extends Reducer<Text, Text, Text, Text> {
        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            double maxPrecip = Double.MIN_VALUE;
            String maxDate = "";

            for (Text val : values) {
                String[] parts = val.toString().split(",");
                if (parts.length != 2) continue;

                String date = parts[0];
                double precip = Double.parseDouble(parts[1]);

                if (precip > maxPrecip) {
                    maxPrecip = precip;
                    maxDate = date;
                }
            }

            if (!maxDate.isEmpty()) {
                context.write(key, new Text(maxDate + "," + maxPrecip));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: PrecipitationAnalysis <input path> <output path>");
            System.exit(-1);
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Precipitation Analysis");
        job.setJarByClass(PrecipitationAnalysis.class);
        job.setMapperClass(PrecipitationMapper.class);
        job.setReducerClass(PrecipitationReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}

