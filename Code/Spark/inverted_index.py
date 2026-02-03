from pyspark.sql import SparkSession  # Main entry point for Spark SQL and DataFrame operations
from collections import Counter
from pyspark.sql.functions import input_file_name  # Function to get the source file name for each row
from pyspark.rdd import RDD
import sys
import re
import time
import argparse
import os


# HDFS Path Configuration
HDFS_INPUT_BASE = "/user/hadoop/project/input"
HDFS_OUTPUT_BASE = "/user/hadoop/project-spark/output"


class InvertedIndexBuilder:
    """
    Spark Inverted Index Builder with advanced optimization techniques.
    
    This class implements an efficient inverted index construction algorithm using Apache Spark.
    An inverted index is a data structure that maps each unique word to a list of documents
    containing that word, along with frequency information. This is commonly used in
    search engines and information retrieval systems.
    
    The implementation uses advanced Spark optimization techniques including:
    - mapPartitions for partition-level processing
    - Local combining with Counter for reduced network overhead
    - Configurable input splitting for optimal parallelization
    - Adaptive query execution for better performance
    """

    def __init__(self, spark_session: SparkSession):
        """
        Initialize the builder with SparkSession.
        
        Args:
            spark_session: The active SparkSession for distributed computing
        """
        self.spark = spark_session  # Main Spark SQL context for DataFrame operations
        self.sc = spark_session.sparkContext  # Lower-level Spark context for RDD operations
        self.stats = {}  # Dictionary to store performance statistics

    @staticmethod
    def normalize_text(text: str):
        """
        Extract and normalize words from text for indexing.
        
        This method performs text preprocessing to extract meaningful words:
        - Converts text to lowercase for case-insensitive matching
        - Uses regex to extract only alphabetic words (no numbers or special chars)
        - Filters words to minimum 3 characters to avoid common stop words
        - Returns a list of clean, normalized words ready for indexing
        
        Args:
            text: Raw text string to process
            
        Returns:
            List of normalized words (lowercase, 3+ characters, alphabetic only)
        """
        if not text:
            return []
        # Simple regex to extract words (3+ letters, no numbers)
        # \b = word boundary, [a-z]{3,} = 3 or more lowercase letters, \b = word boundary
        return re.findall(r'\b[a-z]{3,}\b', text.lower())

    @staticmethod
    def extract_filename(filepath: str) -> str:
        """
        Extract filename from full path for document identification.
        
        This utility method extracts just the filename from a full file path,
        which is used to identify documents in the inverted index.
        
        Args:
            filepath: Full path to the file
            
        Returns:
            Just the filename without directory path
        """
        return os.path.basename(filepath)

    def build_index(self, input_path: str, maxsize: int = None, minsize: int = None) -> RDD:
        """
        Build inverted index using advanced technique with mapPartitions and local combining.
        
        This method implements the core inverted index construction algorithm with several
        optimization techniques:
        
        1. Configurable Input Splitting: Controls how large files are split across partitions
           to balance parallelism and overhead
        2. mapPartitions Processing: Processes entire partitions at once rather than
           individual rows, reducing function call overhead
        3. Local Combining: Uses Counter within each partition to reduce intermediate
           data before shuffling across the network
        4. Efficient Aggregation: Uses aggregateByKey for optimal key-based grouping
        
        Args:
            input_path: HDFS path to directory containing text files to index
            maxsize: Maximum size in bytes for input file splits (default: 128MB)
            minsize: Minimum size in bytes for input file splits (default: 16MB)
            
        Returns:
            RDD containing the inverted index as (word, "file1:count1\tfile2:count2\t...")
        """
        print("Building inverted index with advanced optimization...")
        
        # Configure optimal splitting for mixed file sizes
        maxsize_bytes = maxsize if maxsize else 128 * 1024 * 1024  # Default 128MB
        minsize_bytes = minsize if minsize else 16 * 1024 * 1024   # Default 16MB
        
        print(f"Split configuration: maxsize={maxsize_bytes // (1024 * 1024)}MB, minsize={minsize_bytes // (1024 * 1024)}MB")
        
        self.sc._jsc.hadoopConfiguration().set("mapreduce.input.fileinputformat.split.maxsize", str(maxsize_bytes))
        self.sc._jsc.hadoopConfiguration().set("mapreduce.input.fileinputformat.split.minsize", str(minsize_bytes))
        
        # Read text files and include filename in each row using Spark SQL
        # input_file_name() adds the source filename to each text line
        df = self.spark.read.text(input_path).withColumn("filename", input_file_name())
        
        def process_rows(iterator):
            """
            Process an entire partition of rows using local combining.
            
            This function runs on each partition and implements local combining:
            - Uses Counter to efficiently count word occurrences within the partition
            - Processes all rows in the partition before emitting results
            - Reduces the amount of data shuffled across the network
            
            Args:
                iterator: Iterator over Row objects in this partition
                
            Yields:
                Tuples of (word, "filename:count") for each unique word-file combination
            """
            # iterator of Row objects with 'value' and 'filename'
            local = Counter()  # Local counter for this partition
            for row in iterator:
                fn = os.path.basename(row.filename)  # Extract just the filename
                # Process each word in the current line
                for w in InvertedIndexBuilder.normalize_text(row.value):
                    local[(w, fn)] += 1  # Count word occurrences per file
            # emit (word, "file:count") - format for easy aggregation
            for (w, fn), cnt in local.items():
                yield w, f"{fn}:{cnt}"

        # Apply the partition processing function to convert DataFrame to RDD
        word_file_postings = df.rdd.mapPartitions(process_rows)

        # Group by word and aggregate across partitions using aggregateByKey
        # This is a two-stage operation: local combining + global aggregation
        def seq_op(acc, posting):
            """
            Sequential operation: add posting to accumulator within a partition.
            
            Args:
                acc: Current accumulator (list of postings)
                posting: New posting to add ("filename:count")
                
            Returns:
                Updated accumulator with new posting added
            """
            acc.append(posting)
            return acc
        
        def comb_op(acc1, acc2):
            """
            Combine operation: merge accumulators from different partitions.
            
            Args:
                acc1: First accumulator (list of postings)
                acc2: Second accumulator (list of postings)
                
            Returns:
                Combined accumulator with all postings
            """
            return acc1 + acc2
        
        # Time the core aggregation operation for performance measurement
        start = time.time()
        inverted_index = word_file_postings.aggregateByKey(
            [],  # Initial value: empty list for each word
            seq_op,  # Function to add postings within partitions
            comb_op  # Function to combine results across partitions
        ).mapValues(lambda postings: "\t".join(sorted(postings))).sortByKey().cache()
        # mapValues: join all postings for each word with tabs, sort for consistency
        # sortByKey: sort words alphabetically for easier reading
        
        end = time.time()

        # Store performance statistics for analysis
        self.stats = {
            "computation_time": end - start,  # Time for core aggregation
            "partitions": inverted_index.getNumPartitions()  # Number of output partitions
        }
        
        return inverted_index

    def save_index(self, index_rdd: RDD, output_path: str, coalesce_partitions: int = None):
        """
        Save the inverted index to HDFS in a formatted text format.
        
        This method converts the inverted index RDD to a human-readable format
        and saves it to HDFS. Each line in the output contains:
        word<TAB>file1:count1<TAB>file2:count2<TAB>...
        
        Args:
            index_rdd: The inverted index RDD to save
            output_path: HDFS path where to save the index
            coalesce_partitions: Optional number to reduce output partitions
                                (useful to avoid many small files)
        """
        # Format each (word, postings) pair as "word\tpostings"
        formatted = index_rdd.map(lambda kv: f"{kv[0]}\t{kv[1]}")
        
        # Optionally reduce the number of output partitions to avoid many small files
        # coalesce is more efficient than repartition as it avoids full shuffle
        if coalesce_partitions:
            formatted = formatted.coalesce(coalesce_partitions)
        
        # Save as text files to HDFS - Spark will create part-* files
        formatted.saveAsTextFile(output_path)

    def print_stats(self):
        """
        Print execution statistics for performance analysis.
        
        Displays comprehensive statistics about the inverted index construction
        including computation time and partition information. This is useful
        for performance tuning and comparing different configurations.
        """
        if not self.stats:
            return
        print("\n" + "=" * 50)
        print("EXECUTION STATISTICS")
        print("=" * 50)
        print(f"Algorithm: Advanced optimization with mapPartitions")
        print(f"Computation time: {self.stats['computation_time']:.4f} seconds")
        print(f"Output partitions: {self.stats['partitions']}")
        print("=" * 50)


def create_spark_session(app_name: str = "Inverted Index") -> SparkSession:
    """
    Create and configure SparkSession with essential optimizations.
    
    This function sets up a Spark session with performance optimizations:
    - Adaptive Query Execution (AQE): Automatically optimizes queries at runtime
    - Kryo Serialization: Faster and more compact serialization than Java default
    
    Args:
        app_name: Name for the Spark application (visible in Spark UI)
        
    Returns:
        Configured SparkSession ready for distributed computing
    """
    return SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .getOrCreate()


def main():
    """
    Main function to run the inverted index builder.
    
    This function handles:
    - Command-line argument parsing for flexible execution
    - HDFS path construction and validation
    - Spark session management and cleanup
    - End-to-end execution timing
    - Error handling and proper resource cleanup
    """
    # Set up command-line argument parser with comprehensive help
    parser = argparse.ArgumentParser(
        description="Spark Inverted Index Builder - Advanced Optimization",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
    Algorithm:
    Advanced technique with mapPartitions and local combining for optimal performance.
    """
    )
    parser.add_argument("input_path", help="Input directory or full HDFS path")
    parser.add_argument("output_path", help="Output directory or full HDFS path")
    parser.add_argument("--partitions", type=int, help="Number of output partitions")
    parser.add_argument("--maxsize", type=int, help="Maximum split size in bytes")
    parser.add_argument("--minsize", type=int, help="Minimum split size in bytes")
    args = parser.parse_args()

    # Construct full HDFS paths if relative paths are provided
    # This allows users to specify either relative paths (e.g., "documents") 
    # or absolute HDFS paths (e.g., "/user/hadoop/custom/path")
    input_hdfs = args.input_path if args.input_path.startswith('/') else f"{HDFS_INPUT_BASE}/{args.input_path.strip('/')}"
    output_hdfs = args.output_path if args.output_path.startswith('/') else f"{HDFS_OUTPUT_BASE}/{args.output_path.strip('/')}"

    print(f"Input: {input_hdfs}")
    print(f"Output: {output_hdfs}")

    # Create Spark session with optimized configuration
    spark = create_spark_session()
    try:
        # Execute the complete inverted index construction pipeline
        builder = InvertedIndexBuilder(spark)
        start_all = time.time()  # Start timing the entire process
        
        # Build the inverted index with specified parameters
        idx = builder.build_index(input_hdfs, args.maxsize, args.minsize)
        
        # Save the index to HDFS with optional partition control
        builder.save_index(idx, output_hdfs, args.partitions)
        
        total = time.time() - start_all  # Calculate total execution time
        
        # Display performance statistics and total execution time
        builder.print_stats()
        print(f"Total execution time: {total:.4f} seconds")
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()