# Sales Data ETL

This repository contains scripts for extracting, transforming, and loading (ETL) sales, customer, and source code data from the Royal Green API. The ETL process is designed to support both historical and incremental data loads, enabling robust and up-to-date reporting for business analytics.

## Project Structure

- **historical_data_v2.py**: Fetches and saves historical customer, program, and source code data for a specified range of years.
- **sales_historical.py**: Similar to `historical_data_v2.py`, but with a different output path and minor logic differences.
- **sales_query_incremental.py**: Loads historical data, fetches new incremental data, merges them, and outputs combined datasets for reporting.

## Features

- **Asynchronous API Calls**: Efficiently fetches large volumes of data using Python's `asyncio` and `aiohttp`.
- **Data Merging**: Supports incremental updates by merging new data with historical datasets.
- **Flexible Output**: Saves data in CSV, Parquet, and Tableau Hyper formats for downstream analytics.
- **Logging**: Detailed logging for monitoring ETL runs and troubleshooting.

## Requirements

- Python 3.9+
- [polars](https://pola-rs.github.io/polars/)
- [pantab](https://pantab.readthedocs.io/)
- [aiohttp](https://docs.aiohttp.org/)
- [pandas](https://pandas.pydata.org/)
- [python-dotenv](https://pypi.org/project/python-dotenv/) (for environment variable management)
- [nest_asyncio](https://github.com/erdewit/nest_asyncio)

Install dependencies with:

```bash
pip install -r requirements.txt
```

## Usage

1. **Set up API Key**  
   Store your API key in a `.env` file as `API_KEY=your_api_key_here`.

2. **Run Historical Data Extraction**  
   To fetch and save historical data:

   ```bash
   python historical_data_v2.py
   # or
   python sales_historical.py
   ```

3. **Run Incremental Data Extraction**  
   To fetch only new data and merge with historical:

   ```bash
   python sales_query_incremental.py
   ```

4. **Output**
   - Data files are saved in the specified output folders as CSV, Parquet, and Hyper files.
   - Logs are written to `script_test.log`.

## Customization

- **Date Ranges**: Adjust the `years` and `months` lists in the scripts to control the data extraction periods.
- **Output Paths**: Modify the `output_folder` variable as needed for your environment.

## License

This project is intended for internal use. Please contact the repository owner for licensing details.

---
