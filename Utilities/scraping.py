import os
import requests
from bs4 import BeautifulSoup
from tqdm import tqdm
import re

# Create a folder
os.makedirs("Scraped", exist_ok=True)

# Get the most popular books in English from Project Gutenberg
top_url = "https://www.gutenberg.org/browse/scores/top"
r = requests.get(top_url)
soup = BeautifulSoup(r.text, 'html.parser')

# Find book links from the top list - extract IDs from URLs
book_ids = []
# Look for links that point to ebooks
ebook_links = soup.find_all("a", href=re.compile(r"/ebooks/\d+"))

# Extract the first 20 unique book IDs
seen_ids = set()
for link in ebook_links:
    href = link.get("href", "")
    if href.startswith("/ebooks/"):
        book_id = href.split("/")[-1]
        if book_id.isdigit():
            book_id_int = int(book_id)
            if book_id_int not in seen_ids:
                book_ids.append(book_id_int)
                seen_ids.add(book_id_int)
                if len(book_ids) >= 20:
                    break

print(f"Found {len(book_ids)} books to download")

# Download books in .txt format
for book_id in tqdm(book_ids, desc="Downloading top 20 English books"):
    txt_url = f"https://www.gutenberg.org/files/{book_id}/{book_id}-0.txt"
    r = requests.get(txt_url)
    
    # If the file with -0.txt doesn't exist, try with simple .txt
    if r.status_code != 200:
        txt_url = f"https://www.gutenberg.org/files/{book_id}/{book_id}.txt"
        r = requests.get(txt_url)

    if r.status_code == 200:
        with open(f"Scraped/{book_id}.txt", "w", encoding="utf-8") as f:
            f.write(r.text)
        print(f"Downloaded book {book_id}")
    else:
        print(f"Book {book_id} not available in txt format.")

print(f"Completed! Downloaded {len(book_ids)} of the most popular English books")
