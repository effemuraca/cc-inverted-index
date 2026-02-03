import os
import sys
import time
import csv
import argparse
import subprocess
from datetime import datetime
from zoneinfo import ZoneInfo
from typing import List, Dict, Tuple, Optional
from pathlib import Path


class NonParallelInvertedIndexTester:
    """Test suite for the non-parallel implementation of the inverted index."""

    def __init__(self):
        print("Non-Parallel Inverted Index - Test Suite")
        print("=========================================")
        print("Focus: Dataset size scaling, Local performance baseline")
        
        # Environment configuration
        self.hadoop_home = os.environ.get('HADOOP_HOME', '/opt/hadoop')
        
        # Project paths
        current_dir = Path(__file__).parent
        self.main_script = "inverted_index_non_parallel.py"
        
        # HDFS Configuration
        self.input_base = "/user/hadoop/project/input"
        
        # Local test data configuration
        self.output_base = current_dir / "results"
        self.input_base_local = current_dir / "input_data"  # Fixed input directories
        
        # Test configuration
        self.variant = "bucket_merge"  # Only supported variant

        # Dataset size increments
        self.size_increments = [32, 64, 128, 200, 256, 512, 1024, 2048]
        
        # Test tracking
        self.test_id = 1
        rome_tz = ZoneInfo("Europe/Rome")
        self.timestamp = datetime.now(rome_tz).strftime("%Y%m%d_%H%M%S")
        self.results_file = f"nonparallel_results_{self.timestamp}.csv"

        # Environment validation
        self._validate_environment()
        
    def _validate_environment(self):
        """Validate that required files and directories exist."""
        if not os.path.exists(self.main_script):
            print(f"Main script not found: {self.main_script}")
            sys.exit(1)
        
        # Check HDFS connectivity
        try:
            result = subprocess.run([
                f"{self.hadoop_home}/bin/hdfs", "dfs", "-ls", self.input_base
            ], capture_output=True, text=True, timeout=30)
            
            if result.returncode != 0:
                print(f"ERROR: Cannot access HDFS input directory {self.input_base}")
                print("Please ensure HDFS is running and input directories exist")
                sys.exit(1)
        except Exception as e:
            print(f"ERROR: Cannot connect to HDFS: {e}")
            sys.exit(1)
        
        # Create output and input directories if they do not exist
        self.output_base.mkdir(exist_ok=True)
        self.input_base_local.mkdir(exist_ok=True)
        
        print("Environment validation complete")
    
    def initialize_input_directories(self, dataset_stats: Dict) -> Dict[int, str]:
        """Initialize all input directories at startup."""
        print("Initializing input directories...")
        
        size_to_dir = dataset_stats.get('size_to_dir', {})
        available_dirs = {}
        
        for target_size_mb, hdfs_dir_name in size_to_dir.items():
            local_dir = self.input_base_local / f"data_{target_size_mb}MB"
            hdfs_input_path = f"{self.input_base}/{hdfs_dir_name}"
            
            # If the directory already exists and is populated, use it
            if local_dir.exists() and any(local_dir.iterdir()):
                existing_files = [f for f in local_dir.iterdir() if f.is_file()]
                actual_size = sum(f.stat().st_size for f in existing_files) / (1024 * 1024)
                print(f"  {target_size_mb}MB: Using existing directory ({len(existing_files)} files, {actual_size:.2f}MB)")
                available_dirs[target_size_mb] = str(local_dir)
            else:
                # Create the directory if necessary
                local_dir.mkdir(exist_ok=True)
                
                try:
                    print(f"  {target_size_mb}MB: Downloading from HDFS {hdfs_dir_name}...")
                    result = subprocess.run([
                        f"{self.hadoop_home}/bin/hdfs", "dfs", "-get", 
                        f"{hdfs_input_path}/*", str(local_dir)
                    ], capture_output=True, text=True, timeout=300)
                    
                    if result.returncode == 0:
                        downloaded_files = [f for f in local_dir.iterdir() if f.is_file()]
                        actual_size = sum(f.stat().st_size for f in downloaded_files) / (1024 * 1024)
                        print(f"  {target_size_mb}MB: Downloaded {len(downloaded_files)} files, {actual_size:.2f}MB")
                        available_dirs[target_size_mb] = str(local_dir)
                    else:
                        print(f"  {target_size_mb}MB: Failed to download from HDFS: {result.stderr}")
                        
                except Exception as e:
                    print(f"  {target_size_mb}MB: Error during download: {e}")
        
        print(f"Input directories ready: {list(available_dirs.keys())}")
        return available_dirs
    
    def analyze_dataset(self) -> Tuple[int, Dict]:
        """Analyze available dataset directories in HDFS."""
        print("Analyzing available dataset directories in HDFS...")
        
        try:
            # Get the list of directories from HDFS
            result = subprocess.run([
                f"{self.hadoop_home}/bin/hdfs", "dfs", "-ls", self.input_base
            ], capture_output=True, text=True, timeout=30)
            
            if result.returncode != 0:
                print("ERROR: No input directories found in HDFS")
                print("Please run validate_setup.sh first to upload files")
                return 0, {}
            
            # Extract directory information
            available_dirs = []
            lines = result.stdout.strip().split('\n')
            
            for line in lines:
                line = line.strip()
                if line and line.startswith('d'):  # Directory entries
                    parts = line.split()
                    if len(parts) >= 8:
                        dir_name = parts[7].split('/')[-1]  # Get just the directory name
                        if '_testing' in dir_name:
                            available_dirs.append(dir_name)
            
            if not available_dirs:
                print("ERROR: No testing directories found in HDFS")
                return 0, {}
            
            # Create the size-directory mapping
            size_to_dir = {}
            for dir_name in available_dirs:
                if dir_name.startswith('64MB_'):
                    size_to_dir[64] = dir_name
                elif dir_name.startswith('128MB_'):
                    size_to_dir[128] = dir_name
                elif dir_name.startswith('256MB_'):
                    size_to_dir[256] = dir_name
                elif dir_name.startswith('512MB_'):
                    size_to_dir[512] = dir_name
                elif dir_name.startswith('1024MB_'):
                    size_to_dir[1024] = dir_name
                elif dir_name.startswith('2048MB_'):
                    size_to_dir[2048] = dir_name
                elif 'kb_files' in dir_name:
                    size_to_dir[32] = dir_name    # Map to 32MB for KB files
                elif 'mixed_sizes' in dir_name:
                    size_to_dir[200] = dir_name   # Map to 200MB for mixed sizes
            
            dataset_stats = {
                'available_dirs': available_dirs,
                'size_to_dir': size_to_dir,
                'dir_count': len(available_dirs)
            }
            
            print(f"Dataset analysis complete:")
            print(f"  Available directories: {len(available_dirs)}")
            print(f"  Directories found: {available_dirs}")
            print(f"  Size mappings: {size_to_dir}")
            
            return len(available_dirs), dataset_stats
            
        except Exception as e:
            print(f"ERROR analyzing dataset: {e}")
            return 0, {}
    
    def get_test_dataset(self, target_size_mb: int, available_dirs: Dict[int, str]) -> Tuple[str, float, int]:
        """Return the local dataset directory for the requested size."""
        print(f"    Using local dataset for target size: {target_size_mb}MB")
        
        if target_size_mb not in available_dirs:
            print(f"    No local directory available for size {target_size_mb}MB")
            return "", 0.0, 0
        
        local_dir = Path(available_dirs[target_size_mb])
        
        if not local_dir.exists():
            print(f"    Local directory not found: {local_dir}")
            return "", 0.0, 0
        
        # Count files and calculate size
        existing_files = [f for f in local_dir.iterdir() if f.is_file()]
        actual_size = sum(f.stat().st_size for f in existing_files) / (1024 * 1024)  # MB
        
        print(f"    Using directory: {local_dir}")
        print(f"    Files: {len(existing_files)}, Size: {actual_size:.2f}MB")
        
        return str(local_dir), actual_size, len(existing_files)
    
    def initialize_results_file(self):
        """Initialize the results CSV file with headers."""
        headers = [
            "exec_timestamp", "test_id", "variant", "target_size_mb",
            "actual_size_mb", "num_files", "computation_time_s", "total_time_s",
            "unique_words", "output_path", "status"
        ]
        results_path = self.output_base / self.results_file
        with open(results_path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(headers)
    
    def run_nonparallel_test(self, target_size_mb: float, actual_size_mb: float, 
                            input_path: str, file_count: int) -> Dict:
        """Run a single non-parallel test with the specified parameters."""
        
        if not input_path:
            print(f"    Skipping test - no input path available for target size {target_size_mb:.1f}MB")
            return {'status': 'SKIPPED'}

        start_time = time.time()
        rome_tz = ZoneInfo("Europe/Rome")
        timestamp = datetime.now(rome_tz).strftime("%Y%m%d_%H%M%S")
        test_id = f"NP{self.test_id}"
        
        output_file = self.output_base / f"test_{test_id}_{target_size_mb:.0f}MB_{timestamp}.txt"
        
        try:
            # Build the Python command
            python_command = [
                sys.executable,
                str(self.main_script),
                input_path,
                str(output_file),
                "--variant", self.variant
            ]
            
            print(f"Running non-parallel job...")
            print(f"   Command: {' '.join(python_command)}")
            print(f"   Variant: {self.variant}")
            print(f"   Input: {input_path} ({file_count} files)")
            print(f"   [DEBUG] Test ID: {test_id}")
            
            # Run the Python script
            process = subprocess.run(
                python_command,
                capture_output=True,
                text=True,
                timeout=1800  # 30-minute timeout
            )
            
            total_time = time.time() - start_time
            
            if process.returncode != 0:
                print(f"ERROR: Non-parallel job failed for test {test_id}")
                print(f"   Return code: {process.returncode}")
                print(f"   STDERR: {process.stderr[-500:]}")
                
                self.write_result(
                    timestamp, test_id, self.variant, target_size_mb,
                    actual_size_mb, file_count, 0, total_time,
                    0, str(output_file), "ERROR"
                )
                return {'status': 'ERROR', 'duration': total_time}
            
            print(f"Non-parallel job completed successfully in {total_time:.2f}s")
            
            # Extract computation time and unique word count from output
            computation_time = 0
            unique_words = 0
            
            # Look for statistics in stdout
            for line in process.stdout.split('\n'):
                if "Computation time:" in line:
                    try:
                        computation_time = float(line.split(':')[1].strip().split()[0])
                    except:
                        pass
                elif "Unique words:" in line:
                    try:
                        unique_words = int(line.split(':')[1].strip().replace(',', ''))
                    except:
                        pass
            
            # Write the result
            exec_timestamp = datetime.now(rome_tz).strftime("%Y%m%d_%H%M%S")
            self.write_result(
                exec_timestamp, test_id, self.variant, target_size_mb,
                actual_size_mb, file_count, computation_time, total_time,
                unique_words, str(output_file), "SUCCESS"
            )
            
            self.test_id += 1
            return {
                'status': 'SUCCESS',
                'duration': total_time,
                'computation_time': computation_time,
                'unique_words': unique_words
            }
            
        except Exception as e:
            total_time = time.time() - start_time
            print(f"ERROR during job execution: {e}")
            return {'status': 'ERROR', 'duration': total_time}
    
    def write_result(self, exec_timestamp: str, test_id: str, variant: str, 
                    target_size_mb: float, actual_size_mb: float, num_files: int,
                    computation_time: float, total_time: float, unique_words: int,
                    output_path: str, status: str):
        """Write the test result to the CSV file."""
        row = [
            exec_timestamp, test_id, variant, target_size_mb,
            actual_size_mb, num_files, computation_time, total_time,
            unique_words, output_path, status
        ]
        results_path = self.output_base / self.results_file
        with open(results_path, 'a', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(row)
    
    def cleanup_test_directories(self):
        """No cleanup needed: persistent directories are used."""
        print("Using persistent input directories - no cleanup needed")
    
    def count_files_in_directory(self, hdfs_path: str) -> int:
        """Count the number of files in an HDFS directory."""
        try:
            result = subprocess.run([
                f"{self.hadoop_home}/bin/hdfs", "dfs", "-ls", hdfs_path
            ], capture_output=True, text=True, timeout=30)
            
            if result.returncode != 0:
                print(f"    HDFS ls failed for {hdfs_path}: {result.stderr}")
                return 0
            
            file_count = 0
            lines = result.stdout.strip().split('\n')
            
            for line in lines:
                line = line.strip()
                if line and not line.startswith('d') and not line.startswith('Found'):
                    parts = line.split()
                    if len(parts) >= 8:
                        filename = parts[7]
            # Count every file that is not a directory or hidden
                        if not filename.startswith('.'):
                            file_count += 1
            
            return file_count
            
        except Exception as e:
            print(f"Error counting files in {hdfs_path}: {e}")
            return 0
    
    def run_tests(self) -> bool:
        """Main test execution method."""
        # Analyze HDFS dataset directories
        dir_count, dataset_stats = self.analyze_dataset()
        if dir_count == 0:
            return False
        
        # Initialize all input directories at startup
        available_dirs = self.initialize_input_directories(dataset_stats)
        if not available_dirs:
            print("ERROR: No input directories could be initialized")
            return False
        
        # Initialize results file
        self.initialize_results_file()
        
        available_sizes = list(available_dirs.keys())
        
        print(f"\nDataset configuration:")
        print(f"  Available HDFS directories: {dir_count}")
        print(f"  Initialized local directories: {len(available_dirs)}")
        print(f"  Available sizes: {sorted(available_sizes)}")
        print(f"  Local input base: {self.input_base_local}")
        
        # Filter size increments to only include available ones
        valid_sizes = [size for size in self.size_increments if size in available_sizes]
        
        # Calculate total tests
        total_tests = len(valid_sizes)
        print(f"Total planned tests: {total_tests}")
        print(f"Results will be saved to: {self.output_base / self.results_file}")
        
        print("\nExecuting test sequence...")
        
        # Main testing loop - use the initialized local directories
        test_count = 0
        for target_size_mb in sorted(valid_sizes):
            test_count += 1
            print(f"\n--- Test {test_count}/{total_tests} ---")
            print(f"Variant: {self.variant}")
            print(f"Target Size: {target_size_mb}MB")
            
            # Get local dataset directory for the current size
            input_path, actual_size_mb, file_count = self.get_test_dataset(
                target_size_mb, available_dirs
            )
            
            # Run the test
            result = self.run_nonparallel_test(
                target_size_mb, actual_size_mb, input_path, file_count
            )
            
            if result['status'] == 'ERROR':
                print(f"Test failed, continuing with next test...")
        
        # Cleanup (no-op now)
        self.cleanup_test_directories()
        
        print(f"\nTest suite completed! Results saved to: {self.output_base / self.results_file}")
        print(f"Input directories remain at: {self.input_base_local}")
        return True


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(description="Non-Parallel Test Suite for Inverted Index")
    
    args = parser.parse_args()
    
    tester = NonParallelInvertedIndexTester()
    success = tester.run_tests()
    
    if success:
        print("\nAll tests completed successfully!")
    else:
        print("\nTest suite failed!")
        sys.exit(1)


if __name__ == "__main__":
    main()
