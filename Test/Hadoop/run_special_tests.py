import os
import sys
import subprocess
import time
import csv
import re
import argparse
from datetime import datetime
from typing import List, Dict, Tuple, Optional
import pandas as pd
import requests
import urllib.request
import json
            
class InvertedIndexTester:
    def __init__(self):
        print("Inverted Index - Hadoop Special Test Suite")
        print("===========================================")
        print("Focus: Algorithm comparison, Reducer scaling on special datasets")
        print("Special datasets: KB-sized files and Mixed file sizes")

        # Environment configuration
        self.hadoop_home = "/opt/hadoop"
        self.jar_path = "target/InvertedIndex-1.0-SNAPSHOT.jar"
        self.main_class = "it.unipi.hadoop.InvertedIndex"
        self.input_base = "/user/hadoop/project/input"
        self.output_base = "/user/hadoop/project/output"
        
        # Cluster configuration: 3 machines, 8 CPU vcores, 6.8GB RAM each
        self.n_nodes = 3
        self.vcores_per_node = 8
        self.total_cores = self.n_nodes * self.vcores_per_node
        self.ram_per_node_gb = 6
        self.usable_ram_per_node = int(self.ram_per_node_gb * 0.95)

        print(f"Cluster: {self.n_nodes} nodes, {self.vcores_per_node} vcores per node, {self.ram_per_node_gb}GB RAM per node")

        # Test variants (3 main algorithms - focus on core MapReduce approaches)
        self.variants = ["in_mapper_combining", "standard_no_combiner", "standard_with_combiner"]
        
        # Reducer configurations for systematic scaling test
        self.reducer_configs = [1, 2, 4, 8, 16]
        print(f"Reducer scaling test: {self.reducer_configs} (1=min, 16=max)")

        # Initialize test configuration
        self.test_id = 1
        self.timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        self.results_file = f"hadoop_special_results_{self.timestamp}.csv"
        

        # Define the two special datasets for testing
        self.special_datasets = {
            "kb_files": {
                "dir_name": "kb_files_testing",
                "description": "Small KB-sized files",
                "expected_size_mb": 23
            },
            "mixed_sizes": {
                "dir_name": "mixed_sizes_testing", 
                "description": "Mixed file sizes",
                "expected_size_mb": 648
            }
        }

        # Optimal parameters (will be calculated per dataset)
        self.optimal_split_size = 0
        self.optimal_map_memory = 0
        self.optimal_reduce_memory = 0
                
    def analyze_dataset(self) -> Tuple[int, Dict]:
        """Check for existence of the two special testing directories on HDFS."""
        print("\nChecking for required special dataset directories...")
        
        found_datasets = []
        missing_datasets = []
        
        for dataset_key, dataset_info in self.special_datasets.items():
            dir_name = dataset_info["dir_name"]
            expected_size = dataset_info["expected_size_mb"]
            description = dataset_info["description"]
            dir_path = f"project/input/{dir_name}"
            
            try:
                # Check if directory exists and get its size
                result = subprocess.run([
                    f"{self.hadoop_home}/bin/hdfs", "dfs", "-du", "-s", dir_path
                ], capture_output=True, text=True, timeout=10)
                
                if result.returncode != 0:
                    missing_datasets.append((dataset_key, dir_path, 'not found'))
                    print(f"Directory not found: {dir_path} ({description})")
                    continue
                    
                # Parse the size from the output (first column)
                size_bytes = int(result.stdout.strip().split()[0])
                size_mb = size_bytes / (1024 * 1024)
                
                found_datasets.append({
                    'dataset_key': dataset_key,
                    'dir_path': dir_path, 
                    'size_mb': size_mb,
                    'description': description,
                    'expected_size_mb': expected_size
                })
                print(f"Found {description}: {dir_path} ({size_mb:.2f}MB)")
                
            except Exception as e:
                missing_datasets.append((dataset_key, dir_path, f'error: {e}'))
                print(f"Error checking directory {dir_path}: {e}")
        
        if len(found_datasets) != len(self.special_datasets):
            print("\nERROR: Not all required special dataset directories are present.")
            print("Missing datasets:")
            for dataset_key, dir_path, reason in missing_datasets:
                print(f"  {dataset_key}: {dir_path} - {reason}")
            return 0, {}
            
        print(f"All special dataset directories found successfully.")
        
        dataset_stats = {
            'total_size_mb': sum(d['size_mb'] for d in found_datasets),
            'dataset_count': len(found_datasets),
            'datasets': found_datasets
        }
        
        return len(found_datasets), dataset_stats
    
    def calculate_optimal_parameters(self, dataset_stats: Dict):
        """Calculate optimal parameters based on dataset characteristics"""
        print("\nCalculating optimal parameters based on dataset characteristics...")
        
        total_size_mb = dataset_stats['total_size_mb']
        
        # 1. SPLIT_SIZE calculation based on dataset and cluster
        if total_size_mb < 256:
            # Small dataset: smaller splits to create more parallelism
            self.optimal_split_size = 16 * 1024 * 1024  # 16MB
            split_size_rationale = "Small dataset, using 16MB splits for better parallelism"
        elif total_size_mb < 1024:
            # Medium dataset: moderate splits to balance parallelism and overhead
            self.optimal_split_size = 32 * 1024 * 1024  # 32MB
            split_size_rationale = "Medium dataset, using 32MB splits for balanced parallelism"
        else:
            # Large dataset: larger splits to reduce overhead
            self.optimal_split_size = 128 * 1024 * 1024  # 128MB
            split_size_rationale = "Large dataset, using 128MB splits for efficient processing"

        # 2. MAP_MEMORY and REDUCE_MEMORY calculations

        available_ram_per_task = int(self.usable_ram_per_node * 1024 / 2)
        self.optimal_map_memory = min(2048, available_ram_per_task)  # up to 2GB
        self.optimal_reduce_memory = min(int(self.optimal_map_memory * 1.5), available_ram_per_task)

            
        print("Optimal parameters calculated:")
        print(f"  Split size: {self.optimal_split_size // (1024 * 1024)}MB - {split_size_rationale}")
        print(f"  Map memory: {self.optimal_map_memory}MB - based on dataset size and available RAM")
        print(f"  Reduce memory: {self.optimal_reduce_memory}MB - based on map memory and available RAM")
        
    def get_dataset_for_key(self, dataset_key: str, datasets: List[Dict]) -> Tuple[float, str, str]:
        """Get the dataset information for the specified dataset key."""
        print(f"    Getting dataset information for: {dataset_key}")
        
        # Find the dataset with the matching key
        for dataset in datasets:
            if dataset['dataset_key'] == dataset_key:
                input_dir = f"{self.input_base}/{dataset['dataset_key']}_testing"
                actual_size_mb = dataset['size_mb']
                description = dataset['description']
                
                print(f"    Found dataset: {description}")
                print(f"    Input path: {input_dir} ({actual_size_mb:.2f}MB)")
                
                return actual_size_mb, input_dir, description
        
        print(f"    ERROR: Dataset key '{dataset_key}' not found")
        return 0.0, "", ""
    
    def initialize_results_file(self):
        """Initialize CSV results file with headers"""
        
        headers = [
            "exec_timestamp", "test_id", "variant", "reducer_count", "target_size_mb", 
            "actual_size_mb", "num_files", "split_size_mb", "map_mem_mb", "reduce_mem_mb", 
            "wall_clock_duration_s", "map_cpu_ms", "reduce_cpu_ms",
            "hdfs_bytes_read", "hdfs_bytes_written",
            "map_output_records", "reduce_output_records", "spilled_records", "shuffle_bytes", "total_launched_maps", 
            "total_launched_reduces", "memory_seconds", "vcore_seconds", "application_id", "output_path"
        ]
        with open(self.results_file, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(headers)
    
    def extract_metrics_from_output(self, hadoop_output: str) -> Dict:
        """Extract comprehensive metrics from Hadoop output using robust regex patterns."""
        
        metrics = {
            'map_cpu_ms': 0, 
            'reduce_cpu_ms': 0, 
            'hdfs_bytes_read': 0, 
            'hdfs_bytes_written': 0, 
            'map_output_records': 0, 
            'reduce_output_records': 0, 
            'spilled_records': 0,
            'shuffle_bytes': 0,
            'total_launched_maps': 0,
            'total_launched_reduces': 0,
            'memory_seconds': 0,
            'vcore_seconds': 0
        }

        def safe_int_extract(value_str: str) -> int:
            if not value_str:
                return 0
            try:
                # Remove commas for safe conversion
                return int(value_str.replace(',', ''))
            except (ValueError, TypeError):
                return 0

        def extract_counter_value(pattern: str, exact_match: bool = False) -> int:
            if exact_match:
                # Exact match pattern to avoid false positives
                regex_pattern = r"^[\s]*" + re.escape(pattern) + r"[=:\s]+(\d+(?:,\d+)*)"
            else:
                # Flexible pattern to match variations in output
                regex_pattern = r"^[\s]*" + pattern + r"[=:\s]+(\d+(?:,\d+)*)"
            
            match = re.search(regex_pattern, hadoop_output, re.MULTILINE | re.IGNORECASE)
            if match:
                return safe_int_extract(match.group(1))
            return 0

        # Map-Reduce Framework Counters
        metrics['map_output_records'] = extract_counter_value("Map output records")
        metrics['reduce_output_records'] = extract_counter_value("Reduce output records")
        metrics['spilled_records'] = extract_counter_value("Spilled Records")
        metrics['shuffle_bytes'] = extract_counter_value("Reduce shuffle bytes")
        
        # Task Resource Counters
        metrics['map_cpu_ms'] = extract_counter_value(r"Total time spent by all map tasks \(ms\)")
        metrics['reduce_cpu_ms'] = extract_counter_value(r"Total time spent by all reduce tasks \(ms\)")

        # File System Counters
        metrics['hdfs_bytes_read'] = extract_counter_value("HDFS: Number of bytes read")
        metrics['hdfs_bytes_written'] = extract_counter_value("HDFS: Number of bytes written")
        
        # Job Counters
        metrics['total_launched_maps'] = extract_counter_value("Launched map tasks")
        metrics['total_launched_reduces'] = extract_counter_value("Launched reduce tasks")

        # Memory and Vcore Counters
        metrics['memory_seconds'] = extract_counter_value("Memory seconds")
        metrics['vcore_seconds'] = extract_counter_value("Vcore seconds")

        return metrics

    def run_hadoop_special_test(self, variant, num_reducers, target_size_mb, actual_size_mb, input_paths):
        """Run a MapReduce test using the special dataset directory."""
        # Check if we have a directory to process
        if not input_paths:
            print(f"    Skipping test - no directory available for dataset")
            return {
                'status': 'SKIPPED',
                'reason': 'No directory available for dataset'
            }

        start_time = time.time() 
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        test_id = f"{variant[0].upper()}{self.test_id}"
        output_dir = f"{self.output_base}/hadoop_special/{test_id}_{variant}_{num_reducers}R_{target_size_mb}MB_special_{timestamp}"
        input_path = input_paths[0]

        try:
            subprocess.run([f"{self.hadoop_home}/bin/hdfs", "dfs", "-rm", "-r", "-f", output_dir], 
                          capture_output=True, timeout=30)
            if not os.path.exists(self.jar_path):
                print(f"ERROR: JAR file not found at {self.jar_path}")
                print(f"    Skipping test {test_id} due to missing JAR file.")
                return {
                    'status': 'SKIPPED',
                    'reason': 'JAR file not found'
                }
            print(f"Pre-flight checks passed:")
            print(f"   JAR: {self.jar_path}")
            print(f"   Input: {input_path}")
            print(f"   Output: {output_dir}")
            print(f"   Directory to process: {input_path}")
            # Build the Hadoop command
            hadoop_command = [
                f"{self.hadoop_home}/bin/hadoop",
                "jar",
                self.jar_path,
                self.main_class,
                f"-Dinvertedindex.variant={variant}",
                f"-Dmapreduce.job.reduces={num_reducers}",
                f"-Dmapreduce.job.profiling.tasks=true",
                f"-Dmapreduce.input.fileinputformat.split.maxsize={self.optimal_split_size}",
                f"-Dmapreduce.map.memory.mb={self.optimal_map_memory}",
                f"-Dmapreduce.reduce.memory.mb={self.optimal_reduce_memory}",
                input_path,
                output_dir
            ]
            job_env = os.environ.copy()
            print("Running MapReduce job...")
            print(f"   Command: {' '.join(hadoop_command)}")
            print(f"   [DEBUG] Test ID: {test_id}, Variant: {variant}, Reducers: {num_reducers}, Input: {input_path}")
            process = subprocess.run(
                hadoop_command,
                capture_output=True,
                text=True,
                timeout=1800,
                env=job_env
            )
            wall_clock_duration = int(time.time() - start_time)
            output = process.stdout + "\n" + process.stderr
            if process.returncode != 0:
                print(f"ERROR: Hadoop job failed for test {test_id}")
                print(f"   Return code: {process.returncode}")
                print(f"   Last 500 chars STDOUT: {process.stdout[-500:]}")
                print(f"   Last 500 chars STDERR: {process.stderr[-500:]}")
                with open(f"failed_task_{test_id}.log", "w", encoding="utf-8") as flog:
                    flog.write(process.stdout)
                    flog.write("\n--- STDERR ---\n")
                    flog.write(process.stderr)
                print(f"   [DEBUG] Full log saved in failed_task_{test_id}.log")
                print(f"    Skipping test {test_id} due to Hadoop job failure.")
                return {
                    'status': 'FAILED',
                    'reason': 'Hadoop job failed',
                    'duration': wall_clock_duration
                }
            print(f"Hadoop job completed successfully in {wall_clock_duration}s")
            app_id_match = re.search(r"application_\d+_\d+", output)
            app_id = app_id_match.group(0) if app_id_match else "N/A"
            if app_id != "N/A":
                print(f"   Found Application ID: {app_id} (logs will be processed later)")
            metrics = self.extract_metrics_from_output(output)
            exec_timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            split_size_mb = self.optimal_split_size // (1024 * 1024)
            self.write_successful_result(
                exec_timestamp, variant, num_reducers, target_size_mb,
                actual_size_mb, len(input_paths), wall_clock_duration, 
                app_id, output_dir, metrics, split_size_mb
            )
            self.test_id += 1
            return {
                'status': 'SUCCESS',
                'duration': wall_clock_duration,
                'metrics': metrics
            }
        except Exception as e:
            wall_clock_duration = int(time.time() - start_time)
            print(f"ERROR: Unexpected error during job execution: {e}")
            print(f"    Skipping test {test_id} due to unexpected error.")
            return {
                'status': 'FAILED',
                'reason': f'Unexpected error: {e}',
                'duration': wall_clock_duration
            }
    
    def write_successful_result(self, exec_timestamp: str, variant: str, num_reducers: int, 
                              target_size_mb: int, actual_size_mb: float,
                              num_files: int, wall_clock_duration: int, 
                              app_id: str, output_dir: str,
                              metrics: dict, split_size_mb: int):
        
        row = [
            exec_timestamp, f"I{self.test_id}", variant, num_reducers,
            target_size_mb, str(actual_size_mb), num_files, split_size_mb,
            self.optimal_map_memory, self.optimal_reduce_memory, wall_clock_duration,
            metrics.get('map_cpu_ms', 0), metrics.get('reduce_cpu_ms', 0),
            metrics.get('hdfs_bytes_read', 0), metrics.get('hdfs_bytes_written', 0),
            metrics.get('map_output_records', 0), metrics.get('reduce_output_records', 0), 
            metrics.get('spilled_records', 0), metrics.get('shuffle_bytes', 0), 
            metrics.get('total_launched_maps', 0), metrics.get('total_launched_reduces', 0), 
            metrics.get('memory_seconds', 0), metrics.get('vcore_seconds', 0), 
            app_id, output_dir
        ]
        with open(self.results_file, 'a', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(row)
    
    def extract_yarn_metrics(self, application_id, yarn_host="10.1.1.204", yarn_port=8088):
        """Extract memorySeconds and vcoreSeconds from YARN ResourceManager REST API."""
        url = f"http://{yarn_host}:{yarn_port}/ws/v1/cluster/apps/{application_id}"
        try:
            resp = urllib.request.urlopen(url, timeout=10)
            data = json.load(resp)["app"]
            mb_seconds = data.get("memorySeconds", 0)
            vcore_seconds = data.get("vcoreSeconds", 0)
            return {
                "memory_seconds": mb_seconds,
                "vcore_seconds": vcore_seconds
            }
        except Exception as e:
            print(f"Error extracting YARN metrics: {e}")
            return {
                "memory_seconds": 0,
                "vcore_seconds": 0
            }
    
    def post_process_results(self, results_file_path: str, jobhistory_host="10.1.1.204", jobhistory_port=19888, yarn_host="10.1.1.204", yarn_port=8088):
        """
        After all tests are complete, read the results file, fetch detailed phase times
        from the JobHistory REST API for each application ID, and update the CSV.
        Also fetch memorySeconds and vcoreSeconds from YARN ResourceManager REST API.
        """
        print(f"\nPost-processing results in {results_file_path} to enrich with detailed phase times from JobHistory and YARN metrics...")

        if not os.path.exists(results_file_path):
            print(f"   Results file not found: {results_file_path}")
            return
        def application_id_to_job_id(application_id):
            return re.sub(r'^application', 'job', application_id)
        def extract_phase_times_from_jobhistory(application_id, jobhistory_host, jobhistory_port):
            job_id = application_id_to_job_id(application_id)
            url = f"http://{jobhistory_host}:{jobhistory_port}/ws/v1/history/mapreduce/jobs/{job_id}"
            try:
                response = requests.get(url, timeout=10)
                if response.status_code != 200:
                    print(f"Could not fetch job history for {job_id} (HTTP {response.status_code})")
                    return None
                data = response.json()
                job = data.get('job', {})
                return {
                    'map_phase_ms': job.get('avgMapTime', 0),
                    'shuffle_phase_ms': job.get('avgShuffleTime', 0),
                    'merge_phase_ms': job.get('avgMergeTime', 0),
                    'reduce_phase_ms': job.get('avgReduceTime', 0),
                }
            except Exception as e:
                print(f"Error extracting phase times from JobHistory: {e}")
                return None
        try:
            df = pd.read_csv(results_file_path)
            if 'application_id' not in df.columns:
                print("   'application_id' column missing in results file.")
                return
            # Add phase time columns if they don't exist
            phase_columns = ['map_phase_ms', 'shuffle_phase_ms', 'merge_phase_ms', 'reduce_phase_ms']
            for col in phase_columns:
                if col not in df.columns:
                    df[col] = 0
            # Add YARN metric columns if they don't exist
            yarn_columns = ['memory_seconds', 'vcore_seconds']
            for col in yarn_columns:
                if col not in df.columns:
                    df[col] = 0
            updates_made = False
            for index, row in df.iterrows():
                if pd.notna(row['application_id']) and row['application_id'] != 'N/A':
                    app_id = row['application_id']
                    print(f"   Fetching phase times for {app_id} from JobHistory...")
                    phase_times = extract_phase_times_from_jobhistory(app_id, jobhistory_host, jobhistory_port)
                    if phase_times:
                        for key, value in phase_times.items():
                            if key in df.columns:
                                df.loc[index, key] = value
                                updates_made = True
                        print(f"   Updated phase times for {app_id}")
                    else:
                        print(f"   Could not retrieve phase times for {app_id}")
                    # Fetch YARN metrics
                    print(f"   Fetching YARN metrics for {app_id} from ResourceManager...")
                    yarn_metrics = self.extract_yarn_metrics(app_id, yarn_host, yarn_port)
                    for key, value in yarn_metrics.items():
                        if key in df.columns:
                            df.loc[index, key] = value
                            updates_made = True
                    print(f"   Updated YARN metrics for {app_id}")
            if updates_made:
                print(f"\nSaving updated results file: {results_file_path}")
                df.to_csv(results_file_path, index=False, quoting=csv.QUOTE_NONNUMERIC)
                print("Results successfully updated.")
            else:
                print("   No new phase times or YARN metrics were added or all jobs were already processed.")
        except Exception as e:
            print(f"   An error occurred during post-processing: {e}")
    
    def run_tests(self):
        """Main test execution method"""
        # Analyze dataset
        file_count, dataset_stats = self.analyze_dataset()
        if file_count == 0:
            return False
        
        # Initialize results file
        self.initialize_results_file()
        
        print(f"\nDataset configuration for special testing:")
        print(f"  Available datasets: {len(dataset_stats['datasets'])}")
        for dataset in dataset_stats['datasets']:
            print(f"    {dataset['dataset_key']}: {dataset['description']} ({dataset['size_mb']:.2f}MB)")
        print(f"  Test strategy: Special datasets (small KB files and mixed sizes)")
        
        # Create output directories
        try:
            subprocess.run([f"{self.hadoop_home}/bin/hdfs", "dfs", "-mkdir", "-p", f"{self.output_base}/hadoop"], 
                          capture_output=True, timeout=30)
        except Exception as e:
            print(f"Warning: Could not create output directory: {e}")
        
        print("\nStarting hadoop special test suite...")
        print(f"Results will be saved to: {self.results_file}")
        
        # Calculate total number of tests
        dataset_keys = list(self.special_datasets.keys())
        total_planned_tests = len(self.variants) * len(self.reducer_configs) * len(dataset_keys)

        print(f"Total planned tests: {total_planned_tests}")
        
        print("\nExecuting hadoop test matrix...")
        
        # Initialize progress tracking
        test_count = 0
        
        # Main testing loop - iterate over special datasets instead of size increments
        for variant_idx, variant in enumerate(self.variants):
            for reducer_idx, num_reducers in enumerate(self.reducer_configs):
                for dataset_idx, dataset_key in enumerate(dataset_keys):
                    test_count += 1
                    print(f"\n--- Test {test_count}/{total_planned_tests} ---")
                    print(f"Variant: {variant}, Reducers: {num_reducers}, Dataset: {dataset_key}")
                    
                    # Get dataset information for the current dataset key
                    actual_size_mb, input_path, description = self.get_dataset_for_key(dataset_key, dataset_stats['datasets'])
                    
                    if not input_path:
                        print(f"    Skipping test - dataset {dataset_key} not available")
                        continue
                    
                    # Dynamically calculate optimal parameters for this dataset
                    per_test_stats = {
                        'total_size_mb': actual_size_mb,
                        'file_count': 1,
                        'file_info': [input_path]
                    }
                    self.calculate_optimal_parameters(per_test_stats)
                    
                    # Run the test (pass the expected size for naming consistency)
                    expected_size = self.special_datasets[dataset_key]['expected_size_mb']
                    self.run_hadoop_special_test(variant, num_reducers, expected_size, actual_size_mb, [input_path])

        return True

def main():
    """Main entry point with argument parsing for flexible execution"""
    parser = argparse.ArgumentParser(description="Hadoop Testing Suite for Inverted Index MapReduce Variants.")
    parser.add_argument("--process-only", type=str, metavar="RESULTS_FILE",
                        help="Only run the post-processing step on an existing results CSV file.")
    parser.add_argument("--run-only", action="store_true",
                        help="Only run the tests without starting the post-processing step.")

    args = parser.parse_args()
    
    tester = InvertedIndexTester()

    if args.process_only:
        # Only run the post-processing step
        tester.post_process_results(args.process_only)
    else:
        # Run the full test suite
        tests_completed = tester.run_tests()
        
        if tests_completed and not args.run_only:
            # After tests are done, run post-processing on the file created in this run
            tester.post_process_results(tester.results_file)

if __name__ == "__main__":
    main()