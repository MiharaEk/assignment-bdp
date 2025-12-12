package org.example;

import java.io.IOException;
import java.text.DateFormat;
import java.text.SimpleDateFormat;
import java.util.Calendar;
import java.util.Date;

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
import java.text.DateFormat;
import java.text.SimpleDateFormat;
import java.util.Calendar;
import java.util.Date;

public class WeatherAnalysis {

    // Mapper: emits (locationId,Month) as key and (tempMean,precipitation) as value
    public static class WeatherMapper extends Mapper<LongWritable, Text, Text, Text> {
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
                double tempMean = Double.parseDouble(fields[5]);
                double precipitation = Double.parseDouble(fields[11]);

                DateFormat formatter = new SimpleDateFormat("dd/MM/yyyy");
                Date dateC = formatter.parse(date);
                Calendar cal = Calendar.getInstance();
                cal.setTime(dateC);

                String month = new SimpleDateFormat("MMMM").format(dateC);
                String outKey = locationId + "," + month;
                String outVal = tempMean + "," + precipitation;

                context.write(new Text(outKey), new Text(outVal));
            } catch (Exception e) {
                // ignore bad records
            }
        }
    }

    // Reducer: computes average temperature and total precipitation per (locationId,Month)
    public static class WeatherReducer extends Reducer<Text, Text, Text, Text> {
        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            double totalTemp = 0;
            double totalPrecip = 0;
            int count = 0;

            for (Text val : values) {
                String[] parts = val.toString().split(",");
                if (parts.length != 2) continue;
                totalTemp += Double.parseDouble(parts[0]);
                totalPrecip += Double.parseDouble(parts[1]);
                count++;
            }

            if (count > 0) {
                double avgTemp = totalTemp / count;
                String output = totalPrecip + "," + avgTemp;
                context.write(key, new Text(output));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: WeatherAnalysis <input path> <output path>");
            System.exit(-1);
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Weather Analysis");
        job.setJarByClass(WeatherAnalysis.class);
        job.setMapperClass(WeatherMapper.class);
        job.setReducerClass(WeatherReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}

