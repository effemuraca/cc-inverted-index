import os
import sys
import subprocess
import time
import csv
import re
import argparse
from datetime import datetime
from zoneinfo import ZoneInfo
from typing import List, Dict, Tuple, Optional
from pathlib import Path
import json, urllib.request



class SparkInvertedIndexTester:
    """Test suite for Spark inverted index implementations."""

    def __init__(self):
        print("Spark Inverted Index - Test Suite")
        print("=====================================")
        print("Focus: Variant comparison, Executor scaling, Dataset sizes")
        
        # Environment configuration
        self.spark_home = os.environ.get('SPARK_HOME', '/opt/spark')
        self.hadoop_home = os.environ.get('HADOOP_HOME', '/opt/hadoop')
        
        # Project paths
        current_dir = Path(__file__).parent
        self.code_dir = current_dir
        self.main_script = self.code_dir / "inverted_index.py"
        
        # HDFS configuration
        self.input_base = "/user/hadoop/project/input"
        self.output_base = "/user/hadoop/project-spark/output"
        
        # Cluster configuration
        self.n_nodes = 2  # 2 datanode
        self.cores_per_node = 4
        self.total_cores = self.n_nodes * self.cores_per_node
        self.ram_per_node_gb = 6
        
        print(f"Cluster: {self.n_nodes} datanodes, {self.cores_per_node} cores per node, {self.ram_per_node_gb}GB RAM per node")
        print(f"Total cluster resources: {self.total_cores} cores, {self.n_nodes * self.ram_per_node_gb}GB RAM")
        
        # Test focus: advanced Spark optimization with different executor configurations
        self.algorithm_name = "advanced_optimization"  # Single optimized algorithm
        
        print(f"Test focus: {self.algorithm_name} algorithm with executor scaling and dataset sizes")
        
        # Executor configurations optimized for 2 datanodes (6GB, 4vcore each)
        # Format: (num_executors, executor_memory, executor_cores)
        self.executor_configs = [
            (2, "5g", 4),  # 2 executors x 5GB x 4 cores = 10GB total, max cores per executor
            (4, "3g", 2),  # 4 executors x 3GB x 2 cores = 12GB total, balanced approach
            (6, "2g", 1)   # 6 executors x 2GB x 1 core = 12GB total, max parallelization
        ]
        print(f"Executor configurations:")
        for i, (num_exec, mem, cores) in enumerate(self.executor_configs, 1):
            total_mem = int(mem.rstrip('g')) * num_exec
            total_cores_used = cores * num_exec
            print(f"  Config {i}: {num_exec} executors x {mem} x {cores} cores = {total_mem}GB, {total_cores_used} cores")
        
        # Dataset size increments
        self.size_increments = [32, 64, 128, 200, 256, 512, 1024, 2048]  # MB (includes all directory mappings)
        # Test tracking
        self.test_id = 1
        rome_tz = ZoneInfo("Europe/Rome")
        self.timestamp = datetime.now(rome_tz).strftime("%Y%m%d_%H%M%S")
        self.results_file = f"spark_results_{self.timestamp}.csv"
        
        # Environment validation
        self._validate_environment()
        
    def _validate_environment(self):
        """Validate that required files exist."""
        if not self.main_script.exists():
            print(f"Main script not found: {self.main_script}")
            sys.exit(1)
        print("Environment validation complete")
    
    def analyze_dataset(self) -> Tuple[int, Dict]:
        """Analyze available dataset directories."""
        print("Analyzing available dataset directories...")
        
        try:
            # Get directory list from HDFS
            result = subprocess.run([
                f"{self.hadoop_home}/bin/hdfs", "dfs", "-ls", self.input_base
            ], capture_output=True, text=True, timeout=30)
            
            if result.returncode != 0:
                print("ERROR: No input directories found")
                print("Please run validate_setup.sh first to upload files")
                return 0, {}
            
            # Parse directory information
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
                print("ERROR: No testing directories found")
                return 0, {}
            
            # Create mapping from size to directory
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
                    size_to_dir[200] = dir_name   # Map to 200MB for mixed sizes (avoid conflict)
            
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
    
    def calculate_optimal_split_sizes_for_dataset(self, dataset_size_mb: int) -> Tuple[int, int, str]:
        """Calculate optimal split sizes for a specific dataset size."""
        
        if dataset_size_mb == 200:
            optimal_split_minsize = 8 * 1024 * 1024  # 8MB minimum
            # Special case for 200MB dataset: use 512MB splits
            optimal_split_maxsize = 512 * 1024 * 1024
            split_rationale = "Special case for 200MB dataset, using 512MB splits"
        elif dataset_size_mb < 256:
            optimal_split_minsize = 8 * 1024 * 1024  # 8MB minimum
            # Small dataset: smaller splits to create more parallelism
            optimal_split_maxsize = 24 * 1024 * 1024  # 24MB
            split_rationale = "Small dataset, using 24MB maxsize for better parallelism"
        elif dataset_size_mb < 1024:
            optimal_split_minsize = 8 * 1024 * 1024  # 8MB minimum
            # Medium dataset: moderate splits to balance parallelism and overhead
            optimal_split_maxsize = 96 * 1024 * 1024  # 96MB
            split_rationale = "Medium dataset, using 96MB maxsize for balanced parallelism"
        else:
            optimal_split_minsize = 16 * 1024 * 1024  # 16MB minimum
            # Large dataset: larger splits to reduce overhead
            optimal_split_maxsize = 512 * 1024 * 1024  # 512MB
            split_rationale = "Large dataset, using 512MB maxsize for efficient processing"

        return optimal_split_maxsize, optimal_split_minsize, split_rationale    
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
                        # Count any file that is not a directory and not hidden
                        if not filename.startswith('.'):
                            file_count += 1
            
            return file_count
            
        except Exception as e:
            print(f"Error counting files in {hdfs_path}: {e}")
            return 0

    def get_input_path_for_size(self, target_size_mb: int, dataset_stats: Dict) -> Tuple[str, float, int]:
        """Get input path for the target size using predefined directories."""
        print(f"    Getting input path for target size: {target_size_mb}MB")
        
        size_to_dir = dataset_stats.get('size_to_dir', {})
        
        if target_size_mb not in size_to_dir:
            print(f"    No directory available for size {target_size_mb}MB")
            return "", 0.0, 0
        
        dir_name = size_to_dir[target_size_mb]
        input_path = f"{self.input_base}/{dir_name}"
        
        # Count files in the directory
        file_count = self.count_files_in_directory(input_path)
        
        print(f"    Using directory: {dir_name}")
        print(f"    Input path: {input_path} (contains {file_count} files)")
        
        return input_path, float(target_size_mb), file_count
    
    def initialize_results_file(self):
        """Initialize CSV results file with headers."""
        headers = [
            "exec_timestamp", "test_id", "variant", "executor_count", "target_size_mb",
            "actual_size_mb", "num_files", "wall_clock_duration_s", "application_id",
            "output_path", "status", "mb_seconds", "vcore_seconds"
        ]
        with open(self.results_file, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(headers)
    
    def run_spark_test(self, executor_config: Tuple[int, str, int], target_size_mb: int, 
                      actual_size_mb: float, input_path: str, file_count: int) -> Dict:
        """Execute a single Spark test with specified parameters."""
        
        if not input_path:
            print(f"    Skipping test - no input path available for target size {target_size_mb}MB")
            return {'status': 'SKIPPED'}

        # Calculate optimal split sizes for this specific dataset
        optimal_split_maxsize, optimal_split_minsize, split_rationale = self.calculate_optimal_split_sizes_for_dataset(target_size_mb)
        
        print(f"    Split configuration for {target_size_mb}MB dataset:")
        print(f"      Max split size: {optimal_split_maxsize // (1024 * 1024)}MB")
        print(f"      Min split size: {optimal_split_minsize // (1024 * 1024)}MB")
        print(f"      Rationale: {split_rationale}")
        # Unpack executor configuration
        num_executors, executor_memory, executor_cores = executor_config

        start_time = time.time()
        rome_tz = ZoneInfo("Europe/Rome")
        timestamp = datetime.now(rome_tz).strftime("%Y%m%d_%H%M%S")
        test_id = f"S{self.test_id}"
        
        output_dir = f"{self.output_base}/test_{test_id}_{self.algorithm_name}_{num_executors}E_{target_size_mb}MB_{timestamp}"
        
        try:
            # Build Spark command with optimized configuration for RDD workloads
            spark_command = [
                f"{self.spark_home}/bin/spark-submit",
                "--master", "yarn",
                "--deploy-mode", "cluster",
                "--num-executors", str(num_executors),
                "--executor-cores", str(executor_cores),
                "--executor-memory", executor_memory,
                "--driver-memory", "5g",
                "--conf", "spark.yarn.am.memory=3g",
                str(self.main_script),
                input_path,                    # Positional argument 1: input_path
                output_dir,                    # Positional argument 2: output_path
                "--maxsize", str(optimal_split_maxsize),  # Max split size per dataset
                "--minsize", str(optimal_split_minsize)   # Min split size per dataset
            ]
            
            print(f"Running Spark job...")
            print(f"   Command: {' '.join(spark_command)}")
            print(f"   Algorithm: {self.algorithm_name}")
            print(f"   Executors: {num_executors} x {executor_memory} x {executor_cores} cores")
            print(f"   [DEBUG] Test ID: {test_id}, Input: {input_path} ({file_count} files)")
            
            # Execute Spark job
            process = subprocess.run(
                spark_command,
                capture_output=True,
                text=True,
                timeout=1800  # 30-minute timeout
            )
            
            wall_clock_duration = int(time.time() - start_time)
            
            if process.returncode != 0:
                print(f"ERROR: Spark job failed for test {test_id}")
                print(f"   Return code: {process.returncode}")
                print(f"   STDERR: {process.stderr[-500:]}")
                
                self.write_result(
                    timestamp, test_id, "advanced_optimization", num_executors, target_size_mb,
                    actual_size_mb, file_count, wall_clock_duration,
                    "N/A", output_dir, "ERROR", 0, 0
                )
                return {'status': 'ERROR', 'duration': wall_clock_duration}
            
            print(f"Spark job completed successfully in {wall_clock_duration}s")
            
            # Extract Application ID
            app_id_match = re.search(r"application_\d+_\d+", process.stdout + process.stderr)
            app_id = app_id_match.group(0) if app_id_match else "N/A"
            
            if app_id != "N/A":
                print(f"   Found Application ID: {app_id}")
            
            # Write result
            exec_timestamp = datetime.now(rome_tz).strftime("%Y%m%d_%H%M%S")
            url = f"http://10.1.1.204:8088/ws/v1/cluster/apps/{app_id}"
            resp = urllib.request.urlopen(url, timeout=10)
            data = json.load(resp)["app"]

            mb_seconds    = data.get("memorySeconds", 0)
            vcore_seconds = data.get("vcoreSeconds", 0)
            self.write_result(
                exec_timestamp, test_id, "advanced_optimization", num_executors, target_size_mb,
                actual_size_mb, file_count, wall_clock_duration,  # Use actual file count
                app_id, output_dir, "SUCCESS", mb_seconds, vcore_seconds
            )
            
            self.test_id += 1
            return {
                'status': 'SUCCESS',
                'duration': wall_clock_duration,
                'app_id': app_id
            }
            
        except Exception as e:
            wall_clock_duration = int(time.time() - start_time)
            print(f"ERROR during job execution: {e}")
            return {'status': 'ERROR', 'duration': wall_clock_duration}
    
    def write_result(self, exec_timestamp: str, test_id: str, variant: str, 
                    num_executors: int, target_size_mb: int, actual_size_mb: float,
                    num_files: int, wall_clock_duration: int, app_id: str, 
                    output_dir: str, status: str, mb_seconds: int, vcore_seconds: int):
        """Write test result to CSV file."""
        row = [
            exec_timestamp, test_id, variant, num_executors, target_size_mb,
            actual_size_mb, num_files, wall_clock_duration, app_id, output_dir, status,
            mb_seconds, vcore_seconds
        ]
        with open(self.results_file, 'a', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(row)
    
    def run_tests(self) -> bool:
        """Main test execution method."""
        # Analyze dataset
        file_count, dataset_stats = self.analyze_dataset()
        if file_count == 0:
            return False
        
        # Initialize results file
        self.initialize_results_file()
        
        print(f"\nDataset configuration for incremental size testing:")
        print(f"  Available directories: {len(dataset_stats['available_dirs'])}")
        print(f"  Directories: {dataset_stats['available_dirs']}")
        print(f"  Size range: {min(self.size_increments)}MB to {max(self.size_increments)}MB")
        print(f"  Test strategy: Progressive data size scaling using predefined directories")
        
        # Create output directory
        try:
            subprocess.run([
                f"{self.hadoop_home}/bin/hdfs", "dfs", "-mkdir", "-p", self.output_base
            ], capture_output=True, timeout=30)
        except Exception as e:
            print(f"Warning: Could not create output directory: {e}")
        
        # Calculate total tests (single algorithm, multiple executor configs and data sizes)
        valid_size_increments = [size for size in self.size_increments if size > 0]
        total_tests = len(self.executor_configs) * len(valid_size_increments)
        print(f"Total planned tests: {total_tests}")
        print(f"Results will be saved to: {self.results_file}")
        
        print("\nExecuting test matrix...")
        
        # Main testing loop
        test_count = 0
        for executor_config in self.executor_configs:
            num_executors, executor_memory, executor_cores = executor_config
            for target_size_mb in valid_size_increments:
                test_count += 1
                print(f"\n--- Test {test_count}/{total_tests} ---")
                print(f"Algorithm: {self.algorithm_name}")
                print(f"Executor config: {num_executors} x {executor_memory} x {executor_cores} cores")
                print(f"Target Size: {target_size_mb}MB")
                
                # Get input path for the current size
                input_path, actual_size_mb, file_count = self.get_input_path_for_size(
                    target_size_mb, dataset_stats
                )
                
                # Run the test
                result = self.run_spark_test(
                    executor_config, target_size_mb, actual_size_mb, input_path, file_count
                )
                
                if result['status'] == 'ERROR':
                    print(f"Test failed, continuing with next test...")
        
        print(f"\nTest suite completed! Results saved to: {self.results_file}")
        return True


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(description="Spark Test Suite for Inverted Index")
    parser.add_argument("--run-only", action="store_true",
                        help="Only run the tests")
    
    args = parser.parse_args()
    
    tester = SparkInvertedIndexTester()
    success = tester.run_tests()
    
    if success:
        print("\nAll tests completed successfully!")
    else:
        print("\nTest suite failed!")
        sys.exit(1)


if __name__ == "__main__":
    main()