import sys
import re
import os
import subprocess  # for HDFS fetch operations
import shutil      # for directory cleanup operations

def clean_text(text):
    """
    Normalize text by removing punctuation and converting to lowercase.
    
    This ensures query terms match the same preprocessing used during indexing.
    
    Args:
        text: Input text to clean
        
    Returns:
        Cleaned text with only alphanumeric characters and spaces, in lowercase
    """
    return re.sub(r'[^\w\s]', '', text).lower()

def load_index(path):
    """
    Load an inverted index from a single file and parse it into a searchable format.
    
    Handles different index formats (Hadoop MapReduce, Spark, non-parallel) by:
    1. Parsing tab-separated lines: "word\tfile1:count1\tfile2:count2..."
    2. Extracting filename:count pairs for each word
    
    Args:
        path: File path to the inverted index
        
    Returns:
        Dictionary structure: {word: {filename: total_count, ...}, ...}
    """
    index = {}
    try:
        with open(path, 'r', encoding='utf-8') as f:
            for line_num, line in enumerate(f, 1):
                line = line.strip()
                if not line:
                    continue  # Skip empty lines
                    
                # Split line into word and document postings
                parts = line.split('\t')
                if not parts or not parts[0]:
                    continue  # Skip malformed lines
                    
                term = parts[0]
                index.setdefault(term, {})
                
                # Handle different posting formats (space or tab separated)
                doc_infos = parts[1].split(' ') if len(parts) == 2 else parts[1:]
                
                # Process each document posting: "filename:count"
                for doc_info in doc_infos:
                    doc_info = doc_info.strip()
                    if not doc_info:
                        continue
                    try:
                        # Split from right to handle filenames with colons
                        filename, count_str = doc_info.rsplit(':', 1)
                        count = int(count_str)
                        # Accumulate counts if filename appears multiple times
                        index[term][filename] = index[term].get(filename, 0) + count
                    except ValueError:
                        # Skip malformed document entries
                        print(f"Warning: Malformed '{doc_info}' in {path}:{line_num}, skipping.", file=sys.stderr)
                        continue
        return index
    except Exception as e:
        print(f"Error loading index from '{path}': {e}", file=sys.stderr)
        sys.exit(1)

def fetch_from_hdfs(hdfs_path, local_path):
    """
    Download a file or directory from HDFS to local filesystem.
    
    Uses Hadoop command-line tools to transfer data from distributed storage
    to local disk for processing. This enables searching indexes stored in HDFS.
    
    Args:
        hdfs_path: Path to file/directory in HDFS
        local_path: Local destination path
        
    Raises:
        SystemExit: If HDFS operation fails
    """
    try:
        # Use hadoop fs -get command with force overwrite (-f)
        subprocess.run(
            ['hadoop', 'fs', '-get', '-f', hdfs_path, local_path],
            check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )
    except subprocess.CalledProcessError as e:
        print(f"Error fetching from HDFS: {e.stderr.decode().strip()}", file=sys.stderr)
        sys.exit(1)

def merge_indices_from_dir(dir_path):
    """
    Load and merge multiple index files from a directory into a single index.
    
    This handles cases where the inverted index is split across multiple files
    (common in distributed computing outputs like Hadoop MapReduce).
    
    Algorithm:
    1. Load each file in the directory as a separate index
    2. For each word, merge posting lists from all files
    
    Args:
        dir_path: Directory containing multiple index files
        
    Returns:
        Merged index dictionary: {word: {filename: total_count, ...}, ...}
    """
    merged = {}
    
    # Process each file in the directory
    for entry in os.listdir(dir_path):
        full = os.path.join(dir_path, entry)
        if os.path.isfile(full):
            # Load this partial index
            part = load_index(full)
            
            # Merge into the combined index
            for term, postings in part.items():
                if term not in merged:
                    merged[term] = {}
                # Accumulate counts for each filename
                for fn, cnt in postings.items():
                    merged[term][fn] = merged[term].get(fn, 0) + cnt
    return merged

def search(index, query_terms):
    """
    Perform boolean AND search across the inverted index.
    
    Returns documents that contain ALL query terms (intersection).
    This implements the classic boolean retrieval model.
    
    Algorithm:
    1. Clean each query term (lowercase, remove punctuation)
    2. For each term, get the set of documents containing it
    3. Return intersection of all document sets
    4. If any term is not found, return empty set (no matches)
    
    Args:
        index: Inverted index dictionary {word: {filename: count, ...}, ...}
        query_terms: List of search terms
        
    Returns:
        Set of filenames containing all query terms
    """
    # Normalize query terms to match index preprocessing
    terms = [clean_text(t) for t in query_terms]
    sets = []
    
    # Get document sets for each term
    for t in terms:
        if t in index:
            # Create set of all documents containing this term
            sets.append(set(index[t].keys()))
        else:
            # Term not found in index - no possible matches
            return set()
    
    # Return intersection of all sets (documents containing ALL terms)
    return set.intersection(*sets) if sets else set()

def main():
    """
    Main function providing command-line interface for searching inverted indexes.
    
    Supports two modes:
    1. Local mode: Search index files on local filesystem
    2. HDFS mode: Download index from HDFS, search locally, then cleanup
    
    Usage examples:
    - Local: python search_query_system.py index.txt word1 word2
    - HDFS: python search_query_system.py -hdfs /path/in/hdfs word1 word2
    """
    # Parse command line arguments to determine mode
    use_hdfs = len(sys.argv) > 1 and sys.argv[1] == '-hdfs'

    if use_hdfs:
        # HDFS mode: download index first, then search
        if len(sys.argv) < 4:
            print("Usage: python search_query_system.py -hdfs <hdfs_index_path> <term1> [<term2> ...]", file=sys.stderr)
            sys.exit(1)
        hdfs_index = sys.argv[2]
        # Create local path based on HDFS filename
        local_index = os.path.join('/tmp', os.path.basename(hdfs_index))
        fetch_from_hdfs(hdfs_index, local_index)
        index_path = local_index
        query_terms = sys.argv[3:]
    else:
        # Local mode: search index directly from filesystem
        if len(sys.argv) < 3:
            print("Usage: python search_query_system.py <index_file_or_dir> <term1> [<term2> ...]", file=sys.stderr)
            sys.exit(1)
        index_path = sys.argv[1]
        query_terms = sys.argv[2:]

    # Validate that index path exists
    if not os.path.exists(index_path):
        print(f"Error: '{index_path}' does not exist.", file=sys.stderr)
        sys.exit(1)

    # Load index: handle both single files and directories of index parts
    if os.path.isdir(index_path):
        # Directory mode: merge multiple index files (e.g., Hadoop output)
        index = merge_indices_from_dir(index_path)
    else:
        # Single file mode: load one index file
        index = load_index(index_path)

    # Perform boolean AND search for all query terms
    results = search(index, query_terms)
    
    # Display search results
    if not results:
        print("No matches found for the query terms.")
    else:
        # Sort results for consistent output
        for fn in sorted(results):
            print(fn)

    # Cleanup: remove temporary files downloaded from HDFS
    if use_hdfs:
        try:
            if os.path.isdir(index_path):
                shutil.rmtree(index_path)  # Remove temporary directory
            else:
                os.remove(index_path)      # Remove temporary file
        except OSError:
            pass  # Ignore cleanup errors

if __name__ == "__main__":
    main()
