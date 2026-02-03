import os
import random
import re
import sys
import argparse
from pathlib import Path

def parse_size(size_str):
    """Parse size string like '10KB', '5MB', '2GB' and return size in bytes"""
    pattern = r'^(\d+(?:\.\d+)?)(KB|MB|GB)$'
    match = re.match(pattern, size_str.upper())
    
    if not match:
        raise ValueError("Invalid size format. Use format like '10KB', '5MB', '2GB'")
    
    number = float(match.group(1))
    unit = match.group(2)
    
    multipliers = {
        'KB': 1024,
        'MB': 1024 * 1024,
        'GB': 1024 * 1024 * 1024
    }
    
    return int(number * multipliers[unit])

def read_source_files(scraped_folder):
    """Read all text files from the Scraped folder"""
    source_texts = []
    scraped_path = Path(scraped_folder)
    
    if not scraped_path.exists():
        raise FileNotFoundError(f"Scraped folder '{scraped_folder}' not found")
    
    txt_files = list(scraped_path.glob("*.txt"))
    if not txt_files:
        raise FileNotFoundError(f"No .txt files found in '{scraped_folder}'")
    
    print(f"Found {len(txt_files)} source files in Scraped folder")
    
    for file_path in txt_files:
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                content = f.read()
                if content.strip():  # Only add non-empty files
                    source_texts.append(content)
                    print(f"Loaded: {file_path.name} ({len(content)} characters)")
        except Exception as e:
            print(f"Warning: Could not read {file_path.name}: {e}")
    
    if not source_texts:
        raise ValueError("No readable content found in source files")
    
    return source_texts

def generate_content(source_texts, target_size):
    """Generate content of specified size by repeating and mixing source texts"""
    if not source_texts:
        return ""
    
    content = ""
    content_length = 0
    
    while content_length < target_size:
        # Randomly select a source text
        selected_text = random.choice(source_texts)
        
        # Add some variation by starting from a random position
        start_pos = random.randint(0, max(0, len(selected_text) - 1000))
        text_chunk = selected_text[start_pos:]
        
        # Add the chunk
        remaining_size = target_size - content_length
        if len(text_chunk) > remaining_size:
            content += text_chunk[:remaining_size]
            break
        else:
            content += text_chunk
            content += "\n\n" 
            content_length = len(content)
    
    return content[:target_size]  # Ensure exact size

def generate_files(num_files, file_size_bytes, source_texts, output_folder, offset=0):
    """Generate the specified number of files with the given size"""
    output_path = Path(output_folder)
    output_path.mkdir(exist_ok=True)
    
    print(f"\nGenerating {num_files} files of {file_size_bytes:,} bytes each...")
    
    for i in range(1, num_files + 1):
        filename = f"generated_file_{i + offset:03d}.txt"
        file_path = output_path / filename
        
        # Generate content for this file
        content = generate_content(source_texts, file_size_bytes)

        # Remove completely empty lines before writing
        lines = content.splitlines()
        non_empty_lines = [line for line in lines if line.strip()]
        content = '\n'.join(non_empty_lines)

        # Write the file
        with open(file_path, 'w', encoding='utf-8') as f:
            f.write(content)

        actual_size = len(content.encode('utf-8')) / (1024 * 1024)
        print(f"Created: {filename} ({actual_size:,} MB)")

    print(f"\nAll files generated successfully in '{output_folder}' folder!")

def main():
    print("=== File Generator ===")
    print("This script generates files from content in the 'Scraped' folder")
    print()
    
    # Parse command line arguments
    parser = argparse.ArgumentParser(
        description="Generate files of specified size from content in Scraped folder",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python file_generator.py --files 5 --size 100KB
  python file_generator.py --files 10 --size 5MB
  python file_generator.py --files 3 --size 1GB
  python file_generator.py -f 20 -s 50KB
        """
    )
    
    parser.add_argument(
        '--files', '-f',
        type=int,
        help='Number of files to generate'
    )
    
    parser.add_argument(
        '--size', '-s',
        type=str,
        help='Size of each file (e.g., 10KB, 5MB, 2GB)'
    )
    
    parser.add_argument(
        '--offset', '-o',
        type=int,
        help='Offset for file naming'
    )

    args = parser.parse_args()
    
    # Configuration
    scraped_folder = "Scraped"
    output_folder = "FileGenerated"
    
    try:
        # Read source files
        print("Reading source files...")
        source_texts = read_source_files(scraped_folder)
        total_source_size = sum(len(text) for text in source_texts)
        print(f"Total source content: {total_source_size:,} characters")
        print()
        
        # Get number of files (from command line or input)
        if args.files:
            num_files = args.files
            print(f"Number of files (from command line): {num_files}")
        else:
            while True:
                try:
                    num_files = int(input("Enter number of files to generate: "))
                    if num_files > 0:
                        break
                    else:
                        print("Please enter a positive number")
                except ValueError:
                    print("Please enter a valid integer")
        
        # Get file size (from command line or input)
        if args.size:
            size_input = args.size
            print(f"File size (from command line): {size_input}")
            file_size_bytes = parse_size(size_input)
        else:
            while True:
                try:
                    size_input = input("Enter file size (e.g., '10KB', '5MB', '2GB'): ").strip()
                    file_size_bytes = parse_size(size_input)
                    break
                except ValueError as e:
                    print(f"Error: {e}")
        
        print(f"Target size: {file_size_bytes:,} bytes")
        print()
        
        if args.offset:
            offset = args.offset
            print(f"Offset for file naming: {offset}")
        else:
            offset = 0
            print("No offset specified, starting from 0")
            
        # Generate files
        generate_files(num_files, file_size_bytes, source_texts, output_folder, offset)
        
        # Summary
        total_generated_size = num_files * file_size_bytes
        print(f"\nSummary:")
        print(f"- Generated {num_files} files")
        print(f"- Each file size: {file_size_bytes:,} bytes ({size_input})")
        print(f"- Total generated data: {total_generated_size:,} bytes")
        print(f"- Files saved in: {output_folder}/")
        
    except Exception as e:
        print(f"Error: {e}")
        return 1
    
    return 0

if __name__ == "__main__":
    exit(main())
