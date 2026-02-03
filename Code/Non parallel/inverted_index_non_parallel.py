import os
import re
import time
import argparse
import sys
import tempfile
import shutil
from collections import defaultdict, Counter
from typing import Dict, List, Tuple


class InvertedIndexBuilder:
    """
    Non-parallel Inverted Index Builder using bucket-merge strategy.
    
    This implementation uses a disk-based approach to handle large datasets efficiently:
    1. Creates temporary bucket files on disk (one per starting letter)
    2. Processes each input file and writes word counts to appropriate buckets
    3. Merges all buckets into final inverted index
    
    This approach prevents memory overflow when processing large document collections.
    """

    def __init__(self, variant: str = "bucket_merge"):
        """
        Initialize the builder with specified variant.
        
        Args:
            variant: Algorithm variant to use. Only 'bucket_merge' is supported.
                    This variant uses disk-based buckets to handle large datasets.
        """
        if variant != "bucket_merge":
            raise ValueError("Only 'bucket_merge' variant is supported.")
        self.variant = variant
        self.stats = {}  # Will store execution statistics

    @staticmethod
    def extract_filename(filepath: str) -> str:
        """
        Extract filename from full path for cleaner output.
        
        This ensures the inverted index uses only filenames (not full paths)
        making the output more readable and portable.
        """
        return os.path.basename(filepath)

    def read_files(self, input_path: str) -> List[Tuple[str, str]]:
        """
        Read all text files from input directory (used for statistics only).
        
        This method scans the input path to count total files processed.
        Content is not loaded here to save memory - only file paths are collected.
        
        Args:
            input_path: Directory path or single file path
            
        Returns:
            List of (filepath, empty_content) tuples for statistics
        """
        files = []
        if os.path.isfile(input_path):
            # Single file input
            if input_path.endswith('.txt'):
                files.append((input_path, ""))  # content unused here
        else:
            # Directory input - recursively find all .txt files
            for root, _, filenames in os.walk(input_path):
                for fn in filenames:
                    if fn.endswith('.txt'):
                        files.append((os.path.join(root, fn), ""))
        return files

    def build_index_bucket_merge(self, input_path: str, bucket_dir: str = None) -> Dict[str, str]:
        """
        Build inverted index using bucket-merge strategy for memory efficiency.
        
        Algorithm:
        1. Create temporary bucket files on disk (one per starting letter a-z)
        2. For each input file:
           - Count word frequencies using regex pattern
           - Write each word's count to its corresponding bucket file
        3. Merge all bucket files into final inverted index
        4. Clean up temporary files
        
        This approach handles large datasets without memory overflow by using disk storage.
        
        Args:
            input_path: Directory or file containing text documents
            bucket_dir: Optional custom directory for temporary buckets
            
        Returns:
            Dictionary mapping words to their posting lists (word -> "file1:count1\tfile2:count2")
        """
        print("Using BUCKET_MERGE variant...")

        # Create temporary directory for bucket files (one bucket per starting letter)
        if bucket_dir is None:
            bucket_dir = tempfile.mkdtemp(prefix="buckets_")
        else:
            os.makedirs(bucket_dir, exist_ok=True)

        # Determine all .txt file paths to process
        filepaths = []
        if os.path.isfile(input_path):
            if input_path.endswith('.txt'):
                filepaths = [input_path]
        else:
            # Recursively find all .txt files in directory
            for root, _, files in os.walk(input_path):
                for file in files:
                    if file.endswith('.txt'):
                        filepaths.append(os.path.join(root, file))

        # Regex pattern for words: 3+ lowercase letters only
        # This filters out numbers, short words, and special characters
        pattern = re.compile(r'\b[a-z]{3,}\b')

        # Helper function to determine bucket file based on word's first character
        def bucket_name(word: str) -> str:
            return os.path.join(bucket_dir, f"bucket_{word[0]}.txt")

        # Phase 1: Process each file and write word counts to appropriate bucket files
        for filepath in filepaths:
            filename = self.extract_filename(filepath)
            perfile = Counter()  # Count words in this specific file
            
            try:
                # Read file content and extract words
                with open(filepath, 'r', encoding='utf-8', errors='ignore') as f:
                    for line in f:
                        # Convert to lowercase and find all valid words (3+ letters)
                        for m in pattern.finditer(line.lower()):
                            perfile[m.group()] += 1
            except Exception as e:
                print(f"Warning: Could not read file {filepath}: {e}", file=sys.stderr)
                continue

            # Write each word's count to its corresponding bucket file
            # Words starting with 'a' go to bucket_a.txt, 'b' to bucket_b.txt, etc.
            for word, cnt in perfile.items():
                bn = bucket_name(word)
                with open(bn, 'a', encoding='utf-8') as b:
                    b.write(f"{word}\t{filename}:{cnt}\n")

        # Phase 2: External merge - aggregate each bucket into the final inverted index
        inverted_index: Dict[str, str] = {}
        
        # Process each bucket file created in Phase 1
        for bucket_file in os.listdir(bucket_dir):
            path = os.path.join(bucket_dir, bucket_file)
            bucket_data = defaultdict(list)  # Group postings by word
            
            # Read all entries from this bucket file
            with open(path, 'r', encoding='utf-8') as b:
                for row in b:
                    # Each row format: "word\tfilename:count"
                    w, posting = row.rstrip().split('\t', 1)
                    bucket_data[w].append(posting)
            
            # Merge postings for each word and sort them
            for w, posts in bucket_data.items():
                inverted_index[w] = "\t".join(sorted(posts))

        # Clean up temporary bucket files to save disk space
        shutil.rmtree(bucket_dir)
        return inverted_index

    def build_index(self, input_path: str) -> Dict[str, str]:
        """
        Main entry point to build the inverted index with timing and statistics.
        
        This method wraps the bucket-merge algorithm with performance monitoring
        and collects statistics about the indexing process.
        
        Args:
            input_path: Path to input directory or file
            
        Returns:
            Complete inverted index dictionary
        """
        start = time.time()
        index = self.build_index_bucket_merge(input_path)
        end = time.time()

        # Record execution statistics for performance analysis
        files = self.read_files(input_path)
        self.stats = {
            "variant": self.variant,
            "computation_time": end - start,
            "unique_words": len(index),
            "files_processed": len(files)
        }
        return index

    def save_index(self, index: Dict[str, str], output_path: str):
        """
        Save the inverted index to a file in tab-separated format.
        
        Output format: Each line contains "word\tfile1:count1\tfile2:count2\t..."
        Words are sorted alphabetically for consistent output.
        
        Args:
            index: The inverted index dictionary to save
            output_path: File path where to save the index
        """
        # Create output directory if it doesn't exist
        output_dir = os.path.dirname(output_path)
        if output_dir and not os.path.exists(output_dir):
            os.makedirs(output_dir)
            
        # Write index in sorted order for consistent output
        with open(output_path, 'w', encoding='utf-8') as f:
            for word in sorted(index.keys()):
                f.write(f"{word}\t{index[word]}\n")

    def print_stats(self):
        """
        Print execution statistics in a formatted table.
        
        Displays performance metrics including computation time,
        number of unique words indexed, and files processed.
        """
        if not self.stats:
            return
        print("\n" + "=" * 50)
        print("EXECUTION STATISTICS")
        print("=" * 50)
        print(f"Variant: {self.stats['variant']}")
        print(f"Computation time: {self.stats['computation_time']:.4f} seconds")
        print(f"Unique words: {self.stats['unique_words']:,}")
        print(f"Files processed: {self.stats['files_processed']}")
        print("=" * 50)


def main():
    """
    Main function to run the inverted index builder with command-line interface.
    
    Parses command-line arguments, builds the inverted index, saves results,
    and displays execution statistics.
    """
    parser = argparse.ArgumentParser(
        description="Non-Parallel Inverted Index Builder (bucket-merge variant)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
    Available variant:
    bucket_merge  - Bucket files on disk + external merge

    Example:
    python inverted_index_non_parallel.py input_dir output.txt --variant bucket_merge
    """
    )
    parser.add_argument("input_path", help="Input directory or file path")
    parser.add_argument("output_path", help="Output file path")
    parser.add_argument("--variant", default="bucket_merge",
                        choices=["bucket_merge"],
                        help="Optimization variant to use")
    
    args = parser.parse_args()

    print(f"Input: {args.input_path}")
    print(f"Output: {args.output_path}")
    print(f"Variant: {args.variant}")

    try:
        # Initialize the builder with specified algorithm variant
        builder = InvertedIndexBuilder(args.variant)
        start_all = time.time()
        
        # Build the inverted index from input files
        index = builder.build_index(args.input_path)
        
        # Save the index to the specified output file
        builder.save_index(index, args.output_path)
        
        # Calculate total execution time and display results
        total = time.time() - start_all
        builder.print_stats()
        print(f"Total execution time: {total:.4f} seconds")
        print(f"Results saved to: {args.output_path}")
        
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
