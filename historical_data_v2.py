import os
import logging
from typing import override
import pantab
import polars as pl
from datetime import datetime
import pandas as pd
import asyncio
import aiohttp
import logging
import nest_asyncio
import time
import ast
from dotenv import load_dotenv


# Load environment variables
load_dotenv()

api_key = os.getenv("API_KEY")

# Set up logging
logging.basicConfig(
    filename="script_test.log",
    level=logging.INFO,
    format="%(asctime)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
start_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
logging.info(f"----- Start of Script: {start_time} -----")
logging.info("Script started successfully.")

# Apply nest_asyncio
nest_asyncio.apply()

# Fetch data
API_KEY = "**************************"

headers = {
    "apiKey": API_KEY,
    "Content-Type": "application/json"
}

endpoints_dict = {
    "customerSearch": "https://restapi.royalgreen.com/Customer/Search",
    "programSearch": "https://restapi.royalgreen.com/Program/Search",
    "sourceCode": "https://restapi.royalgreen.com/SourceCode"
}

customer_data = []
program_data = []

# Global API counter
total_api_requests = 0

# Fetch customer data
params_customer = {}
years = [2020, 2021] 
# years = [2006, 2007, 2008, 2009,
#          2010, 2011, 2012, 2013, 2014, 2015, 2016, 2017, 2018, 
#          2019, 2020, 2021, 2022, 2023, 2024]  # removed 2025
# years = [year for year in years if year < datetime.now().year]
months = [
    ("01-01", "01-31"),
    ("02-01", "02-28"),
    ("03-01", "03-15"),
    ("03-16", "03-31"),
    ("04-01", "04-30"),
    ("05-01", "05-31"),
    ("06-01", "06-30"),
    ("07-01", "07-31"),
    ("08-01", "08-31"),
    ("09-01", "09-30"),
    ("10-01", "10-31"),
    ("11-01", "11-30"),
    ("12-01", "12-31")
]

# Fetch data from api endpoint asynchronously
async def fetch_data_async(url, params, session):
    global total_api_requests
    total_api_requests += 1  # Increment API counter for each request
    try:
        async with session.get(url, params=params) as response:
            response.raise_for_status()
            data = await response.json()
            logging.info(f"Data successfully retrieved from {url}: {len(data)} records.")
            print(f"Data successfully retrieved from {url}: {len(data)} records.")
            return data
    except aiohttp.ClientError as e:
        logging.error(f"Error fetching data from {url}: {e}")
        print(f"Error fetching data from {url}: {e}")
        return []


# Fetch customer data from api endpoint synchronously
async def fetch_all_customer_data():
    async with aiohttp.ClientSession(headers=headers) as session:
        tasks = []
        for year in years:
            for start_suffix, end_suffix in months:
                start_date = f"{year}-{start_suffix}"
                end_date = f"{year}-{end_suffix}"
                logging.info(f"Fetching customer data for quarter: {start_date} to {end_date}")
                print(f"Fetching data for quarter: {start_date} to {end_date}")

                params_customer = {
                    "CustomerSinceDateMinValue": start_date,
                    "CustomerSinceDateMaxValue": end_date
                }
                task = fetch_data_async(endpoints_dict["customerSearch"], params=params_customer, session=session)
                tasks.append(task)

        results = await asyncio.gather(*tasks)
        for result in results:
            customer_data.extend(result)


# New helper function for paginated program data fetching
async def fetch_program_data_with_pagination(start_date: str, end_date: str, session: aiohttp.ClientSession) -> list:
    paginated_results = []
    offset = 0
    limit = 500
    while True:
        params_program = {
            "DateSoldMinValue": start_date,
            "DateSoldMaxValue": end_date,
            "offset": offset,
            "limit": limit
        }
        logging.info(f"Fetching historic program data for period: {start_date} to {end_date} with offset: {offset}")
        data = await fetch_data_async(endpoints_dict["programSearch"], params=params_program, session=session)
        if not data:
            break
        paginated_results.extend(data)
        if len(data) < limit:
            break
        offset += limit
    return paginated_results

# Updated fetch_all_program_data using pagination
async def fetch_all_program_data():
    async with aiohttp.ClientSession(headers=headers) as session:
        tasks = []
        for year in years:
            for start_suffix, end_suffix in months:
                start_date = f"{year}-{start_suffix}"
                end_date = f"{year}-{end_suffix}"
                logging.info(f"Fetching historic program data for period: {start_date} to {end_date}")
                tasks.append(fetch_program_data_with_pagination(start_date, end_date, session))
        results = await asyncio.gather(*tasks)
        for result in results:
            program_data.extend(result)


# Fetch source data from api endpoint synchronously
async def fetch_all_source_data():
    async with aiohttp.ClientSession(headers=headers) as session:
        source_code = await fetch_data_async(endpoints_dict["sourceCode"], params={}, session=session)
        return source_code


# Extract address data
def extract_address(address_dict):
    extract_address_data = f"{address_dict['houseNumber']} {address_dict['streetName']} {address_dict['streetSuffix']} {address_dict['city']} {address_dict['state']} {address_dict['zip']}"
    return extract_address_data


# Parse address data from string to dictionary
def parse_address(x):
    # If x is already a dictionary, return it directly.
    if isinstance(x, dict):
        return x
    # Otherwise, try converting it from a string.
    try:
        return ast.literal_eval(x)
    except Exception as e:
        print("Error parsing address:", x, e)
        return {}


if __name__ == "__main__":
    start_time = time.time()

    # Run the asynchronous functions
    asyncio.run(fetch_all_customer_data())
    asyncio.run(fetch_all_program_data())
    source_code_data = asyncio.run(fetch_all_source_data())

    # Save the data to dataframes
    df_program_async = pd.DataFrame(program_data)
    df_customer_async = pd.DataFrame(customer_data)
    df_source_sync = pd.DataFrame(source_code_data)

    logging.info(f"Total response count of Customer Data : {len(customer_data)}")
    logging.info(f"Total response count of Program Data : {len(program_data)}")
    logging.info(f"Total response count of Source Code Data : {len(source_code_data)}")

    # Define output folder
    output_folder = "historical_data_temp/"

    # Create the folder if it does not exist
    if not os.path.exists(output_folder):
        os.makedirs(output_folder)
        logging.info(f"Created output folder: {output_folder}")
    
    # Convert pandas DataFrames to polars DataFrames
    pl_program = pl.from_pandas(df_program_async)
    pl_customer = pl.from_pandas(df_customer_async)
    pl_source = pl.from_pandas(df_source_sync)
    
    # Save using polars (CSV and Parquet) with years range suffix and Hyper file via pandas
    suffix = f"{years[0]}_{years[-1]}"
    df_program_async.to_csv(f"{output_folder}program_data_{suffix}.csv")
    logging.info("Program data saved to CSV using Pandas successfully.")
    df_program_async.to_parquet(f"{output_folder}program_data_{suffix}.parquet")
    logging.info("Program data saved to Parquet using Pandas successfully.")
    # pantab.frame_to_hyper(pl_program, f"{output_folder}program_data_{suffix}.hyper", table="program_data")
    # logging.info("Program data saved to Hyper using Polars successfully.")
    
    df_customer_async.to_csv(f"{output_folder}customer_data_{suffix}.csv")
    logging.info("Customer data saved to CSV using Pandas successfully.")
    df_customer_async.to_parquet(f"{output_folder}customer_data_{suffix}.parquet")
    logging.info("Customer data saved to Parquet using Pandas successfully.")
    # pantab.frame_to_hyper(pl_customer, f"{output_folder}customer_data_{suffix}.hyper", table="customer_data")
    # logging.info("Customer data saved to Hyper using Polars successfully.")
    
    df_customer_async.to_csv(f"{output_folder}source_code_data_{suffix}.csv")
    logging.info("Source code data saved to CSV using Pandas successfully.")
    df_customer_async.to_parquet(f"{output_folder}source_code_data_{suffix}.parquet")
    logging.info("Source code data saved to Parquet using Pandas successfully.")
    # pantab.frame_to_hyper(pl_source, f"{output_folder}source_code_data_{suffix}.hyper", table="source_code_data")
    # logging.info("Source code data saved to Hyper using Polars successfully.")
    
    end_time = time.time()
    elapsed_time = end_time - start_time
    logging.info(f"Total API requests sent: {total_api_requests}")
    print(f"Total API requests sent: {total_api_requests}")
    logging.info(f"----- End of Script: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} -----")
    logging.info(f"Total execution time: {elapsed_time:.2f} seconds")
    print(f"Total execution time: {elapsed_time:.2f} seconds")
