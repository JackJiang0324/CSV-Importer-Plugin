CSV Importer Plugin

A small Python utility to import CSV files into a SQLite database. Supports one-shot imports and a watch mode to automatically import new CSV files dropped into a folder.

Files:

- csv_importer.py: main script
- sample.csv: example data

Usage:

1. Create a virtualenv and install dependencies:
   python -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt

2. One-shot import:
   python csv_importer.py --db data.db --csv sample.csv

3. Watch a folder and auto-import new CSVs:
   python csv_importer.py --db data.db --watch ./incoming

Notes:

- Table names are derived from the CSV filename (non-alphanumeric replaced with \_).
- Simple type inference is used for ints, floats, dates, and text.
- For production, consider using PostgreSQL/MySQL and transactions.
