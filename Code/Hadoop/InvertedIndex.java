package it.unipi.hadoop;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.StringTokenizer;
import java.util.Set;
import java.util.HashSet;
import java.util.Arrays;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.JobContext;
import org.apache.hadoop.mapreduce.lib.input.CombineFileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.CombineFileSplit;
import org.apache.hadoop.mapreduce.lib.input.CombineFileRecordReader;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.LineRecordReader;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;

/**
 * Inverted Index Implementation for MapReduce
 *
 * Supported variants:
 * - in_mapper_combining
 * - standard_with_combiner
 * - standard_no_combiner
 *
 * Usage: Configure the variant using -D invertedindex.variant=<variant_name>
 */
public class InvertedIndex {
    /*
     * ===============================
     * CUSTOM INPUT FORMAT CLASSES
     * ===============================
     */

    /**
     * Custom input format that combines multiple small files into larger splits.
     * This reduces the overhead of processing many small files separately.
     */
    public static class CombineInput extends CombineFileInputFormat<Text, Text> {
        
        @Override
        public RecordReader<Text, Text> createRecordReader(InputSplit split, TaskAttemptContext context)
                throws IOException {
            return new CombineFileRecordReader<>(
                (CombineFileSplit) split,
                context,
                CombineFileLineReader.class
            );
        }
    }

    /**
     * Custom record reader that reads lines from combined file splits.
     * Associates each line with its source filename for proper indexing.
     */
    public static class CombineFileLineReader extends RecordReader<Text, Text> {
        private final LineRecordReader lineReader = new LineRecordReader();
        private final Text key = new Text();
        private Text currentValue;
        private final String filename;

        public CombineFileLineReader(CombineFileSplit split, TaskAttemptContext context, Integer index)
                throws IOException {
            this.filename = split.getPath(index).getName();
            FileSplit fileSplit = new FileSplit(
                split.getPath(index),
                split.getOffset(index),
                split.getLength(index),
                split.getLocations()
            );
            lineReader.initialize(fileSplit, context);
        }

        @Override
        public void initialize(InputSplit split, TaskAttemptContext context) {
            // Empty implementation - initialization handled in constructor 
        }

        @Override
        public boolean nextKeyValue() throws IOException {
            while (lineReader.nextKeyValue()) {
                String line = lineReader.getCurrentValue().toString();
                if (line != null && !line.trim().isEmpty()) {
                    key.set(filename);
                    currentValue = new Text(lineReader.getCurrentValue());
                    return true;
                }
            }
            return false;
        }

        @Override
        public Text getCurrentKey() {
            return key;
        }

        @Override
        public Text getCurrentValue() {
            return currentValue;
        }

        @Override
        public float getProgress() throws IOException {
            return lineReader.getProgress();
        }

        @Override
        public void close() throws IOException {
            lineReader.close();
        }
    }

    /*
     * ===============================
     * MAPPER IMPLEMENTATIONS
     * ===============================
     */

    /**
     * Standard mapper implementation for inverted index.
     * Processes text files and emits (word, filename:1) pairs.
     * Works with CombineFileInputFormat for efficient file processing.
     */
    public static class InvertedIndexMapper extends Mapper<Text, Text, Text, Text> {
        private final Text word = new Text();
        private final Text fileAndOne = new Text();

        @Override
        public void map(Text key, Text value, Context context) throws IOException, InterruptedException {

            String filename = key.toString();
            String line = value.toString().toLowerCase().replaceAll("[^a-z0-9 ]", " ");
            line = line.replaceAll("\\s+", " ").trim();

            StringTokenizer tokenizer = new StringTokenizer(line);
            while (tokenizer.hasMoreTokens()) {
                String w = tokenizer.nextToken().trim();
                
                // Discard short words, tokens that are only digits or empty strings
                if (!w.isEmpty() && w.length() > 2 && !w.matches("\\d+")) {
                    word.set(w);
                    fileAndOne.set(filename + ":1");
                    context.write(word, fileAndOne);
                }
            }
        }

    }

    /**
     * In-mapper combining pattern with memory control.
     * Aggregates word counts within each mapper before emitting.
     */

    public static class InvertedIndexInMapperCombiner extends Mapper<Text, Text, Text, Text> {
        private final Map<String, Integer> counts = new HashMap<>();

        @Override
        protected void map(Text key, Text value, Context context) throws IOException, InterruptedException {
            String filename = key.toString();

            String line = value.toString().toLowerCase().replaceAll("[^a-z0-9 ]", " ");
            line = line.replaceAll("\\s+", " ").trim();

            StringTokenizer tokenizer = new StringTokenizer(line);
            while (tokenizer.hasMoreTokens()) {
                String word = tokenizer.nextToken().trim();

                if (!word.isEmpty() && word.length() > 2 && !word.matches("\\d+")) { // filter out short words, numbers and empty strings
                    String compositeKey = word + "@" + filename;
                    counts.put(compositeKey, counts.getOrDefault(compositeKey, 0) + 1);
                }
            }
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            Text wordKey = new Text();
            Text fileCount = new Text();

            for (Map.Entry<String, Integer> entry : counts.entrySet()) {
                String[] parts = entry.getKey().split("@");
                wordKey.set(parts[0]);
                fileCount.set(parts[1] + ":" + entry.getValue());
                context.write(wordKey, fileCount);
            }
        }
    }

    /*
     * ===============================
     * COMBINER IMPLEMENTATIONS
     * ===============================
     */

    /**
     * Standard combiner implementation for aggregating word counts.
     * Reduces network traffic by pre-aggregating mapper outputs
     * before sending data to reducers.
     */
    public static class InvertedIndexCombiner extends Reducer<Text, Text, Text, Text> {
        private final Text result = new Text();

        @Override
        public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            Map<String, Integer> fileCounts = new HashMap<>();
            
            for (Text val : values) {
                String valueStr = val.toString();
                
                String[] parts = valueStr.split(":");
                if (parts.length == 2) {
                    String file = parts[0];
                    int count = Integer.parseInt(parts[1]);
                    fileCounts.put(file, fileCounts.getOrDefault(file, 0) + count);
                }
            }

            // Emit aggregated counts for each file
            for (Map.Entry<String, Integer> entry : fileCounts.entrySet()) {
                result.set(entry.getKey() + ":" + entry.getValue());
                context.write(key, result);
            }
        }
    }

    /*
     * ===============================
     * REDUCER IMPLEMENTATIONS
     * ===============================
     */

    /**
     * Standard reducer implementation for the inverted index.
     * Aggregates all "filename:count" pairs for each word and produces
     * the final inverted index output in tab-separated format.
     * For each word, emits a line with all filenames and their counts, e.g.:
     * word    file1:count1    file2:count2    ...
     */
    public static class InvertedIndexReducer extends Reducer<Text, Text, Text, Text> {
        private final Text result = new Text();
        private final StringBuilder sb = new StringBuilder();

        @Override
        public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            Map<String, Integer> fileCounts = new HashMap<>(); 

            for (Text val : values) {
                String valueStr = val.toString();
                String[] parts = valueStr.split(":");
                if (parts.length == 2) {
                    String file = parts[0];
                    int count = Integer.parseInt(parts[1]);
                    fileCounts.put(file, fileCounts.getOrDefault(file, 0) + count);
                }
            }

            sb.setLength(0); // Clear the StringBuilder
            for (Map.Entry<String, Integer> entry : fileCounts.entrySet()) {
                if (sb.length() > 0) {
                    sb.append(" "); // Add space between entries
                }
                sb.append(entry.getKey()).append(":").append(entry.getValue());
            }

            result.set(sb.toString()); // Prepare the result string in the format: word file1:count1 file2:count2 ...
            context.write(key, result);
        }
    }

    /*
     * ===============================
     * MAIN METHOD
     * ===============================
     */

    /**
     * Main method to configure and run the inverted index MapReduce job.
     * Supports multiple variants configured via command line parameters.
     * 
     * @param args Command line arguments: [input_path] [output_path]
     * @throws Exception if job configuration or execution fails
     */
    public static void main(String[] args) throws Exception {
        // Use GenericOptionsParser to support -D options from command line
        Configuration conf = new Configuration();
        GenericOptionsParser optionParser = new GenericOptionsParser(conf, args);
        String[] remainingArgs = optionParser.getRemainingArgs();

        // Validate command line arguments
        if (remainingArgs.length != 2) {
            System.err.println("Usage: InvertedIndex <input_path> <output_path>");
            System.err.println("Variants can be specified with: -D invertedindex.variant=<variant_name>");
            System.err.println("Available variants:");
            System.err.println("  - in_mapper_combining");
            System.err.println("  - standard_with_combiner");
            System.err.println("  - standard_no_combiner");
            System.exit(-1);
        }

        // Get the variant from configuration, default to "standard_with_combiner"
        String variant = conf.get("invertedindex.variant", "standard_with_combiner");
        System.out.println("Using variant: " + variant);

        Job job = Job.getInstance(conf, "Inverted Index - Variant: " + variant);
        job.setJarByClass(InvertedIndex.class);

        // Configure job based on selected variant
        switch (variant) {
            case "in_mapper_combining":
                // In-mapper combining pattern - aggregation happens within mapper
                job.setInputFormatClass(CombineInput.class);
                job.setMapperClass(InvertedIndexInMapperCombiner.class);
                job.setReducerClass(InvertedIndexReducer.class);
                break;
            case "standard_no_combiner":
                // Standard MapReduce without combiner - baseline performance
                job.setInputFormatClass(CombineInput.class);
                job.setMapperClass(InvertedIndexMapper.class);
                job.setReducerClass(InvertedIndexReducer.class);
                break;
            case "standard_with_combiner":
            default:
                // Default configuration: standard MapReduce with combiner
                job.setInputFormatClass(CombineInput.class);
                job.setMapperClass(InvertedIndexMapper.class);
                job.setCombinerClass(InvertedIndexCombiner.class);
                job.setReducerClass(InvertedIndexReducer.class);
                break;
        }

        // Configure the number of reduce tasks
        int numReducers = conf.getInt("mapreduce.job.reduces", 1);
        job.setNumReduceTasks(numReducers);
        
        // Configure split size for CombineFileInputFormat
        long splitSize = conf.getLong(
            "mapreduce.input.fileinputformat.split.maxsize",
            64L * 1024 * 1024
        );
        CombineFileInputFormat.setMaxInputSplitSize(job, splitSize);
        CombineFileInputFormat.setMinInputSplitSize(job, 1L);

        conf.setLong("mapreduce.input.fileinputformat.split.maxsize", splitSize);
        conf.setLong("mapreduce.input.fileinputformat.split.minsize", 1L);
                
        // Optimize memory usage
        String mapMemory = conf.get("mapreduce.map.memory.mb");
        String reduceMemory = conf.get("mapreduce.reduce.memory.mb");

        if (mapMemory == null) {
            conf.set("mapreduce.map.memory.mb", "2048");
            mapMemory = "2048";
        }
        if (reduceMemory == null) {
            conf.set("mapreduce.reduce.memory.mb", "2560");
            reduceMemory = "2560";
        }

        // Set sort and spill parameters for map phase
        if (conf.get("mapreduce.task.io.sort.mb") == null) {
            conf.set("mapreduce.task.io.sort.mb", "256");
        }
        if (conf.get("mapreduce.map.sort.spill.percent") == null) {
            conf.set("mapreduce.map.sort.spill.percent", "0.8");
        }
        if (conf.get("mapreduce.task.io.sort.factor") == null) {
            conf.set("mapreduce.task.io.sort.factor", "10");
        }

        // Set compression for intermediate data
        conf.setBoolean("mapreduce.map.output.compress", true);
        conf.set("mapreduce.map.output.compress.codec", "org.apache.hadoop.io.compress.SnappyCodec");

        // Set data types for map and reduce phases
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // Set input and output paths
        FileInputFormat.addInputPath(job, new Path(remainingArgs[0]));
        FileOutputFormat.setOutputPath(job, new Path(remainingArgs[1]));

        System.out.println("Input path: " + remainingArgs[0]);
        System.out.println("Output path: " + remainingArgs[1]);
        System.out.println("Number of reducers: " + numReducers);
        System.out.println("Max split size: " + splitSize + " bytes");
        System.out.println("Starting job execution...");

        // Execute job and return appropriate exit code
        boolean success = job.waitForCompletion(true);
        
        if (success) {
            System.out.println("Job completed successfully!");
        } else {
            System.err.println("Job failed!");
        }
        
        System.exit(success ? 0 : 1);
    }
}