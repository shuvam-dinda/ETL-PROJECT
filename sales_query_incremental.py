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
API_KEY = "*****************************"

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
years = [2006, 2007, 2008, 2009,
         2010, 2011, 2012, 2013, 2014, 2015, 2016, 2017, 2018, 
         2019, 2020, 2021, 2022, 2023, 2024, 2025]
# years = [year for year in years if year < datetime.now().year]

# Define the historical maximum year and update years to fetch only new data
historical_max_year = 2024
years = [year for year in years if year > historical_max_year]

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


# Updated fetch_all_program_data function to pull historic program data based on DateSold
async def fetch_all_program_data():
    async with aiohttp.ClientSession(headers=headers) as session:
        tasks = []
        for year in years:
            for start_suffix, end_suffix in months:
                start_date = f"{year}-{start_suffix}"
                end_date = f"{year}-{end_suffix}"
                logging.info(f"Fetching program data for period: {start_date} to {end_date}")
                params_program = {
                    "DateSoldMinValue": start_date,
                    "DateSoldMaxValue": end_date
                }
                task = fetch_data_async(endpoints_dict["programSearch"], params=params_program, session=session)
                tasks.append(task)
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

    # Load historical data from parquet files
    try:
        historical_program = pd.read_parquet("historical_data/program_data_2006_2024.parquet")
    except Exception as e:
        logging.error(f"Error loading historical program data: {e}")
        historical_program = pd.DataFrame()
    try:
        historical_customer = pd.read_parquet("historical_data/customer_data_2006_2024.parquet")
    except Exception as e:
        logging.error(f"Error loading historical customer data: {e}")
        historical_customer = pd.DataFrame()
    # try:
    #     historical_source = pd.read_parquet("historical_data/source_data_2006_2024.parquet")
    # except Exception as e:
    #     logging.error(f"Error loading historical source code data: {e}")
    #     historical_source = pd.DataFrame()

    # Added print statements for historical data shapes
    print("Historical program data shape:", historical_program.shape)
    print("Historical customer data shape:", historical_customer.shape)

    # Save the latest asynchronous data to dataframes
    df_program_async = pd.DataFrame(program_data)
    df_customer_async = pd.DataFrame(customer_data)
    df_source_sync = pd.DataFrame(source_code_data)

    # Added print statements for latest fetched data shapes
    print("Latest program data shape:", df_program_async.shape)
    print("Latest customer data shape:", df_customer_async.shape)
    print("Latest source code data shape:", df_source_sync.shape)

    # Merge historical data with latest data
    if not historical_program.empty:
        df_program_async = pd.concat([historical_program, df_program_async], ignore_index=True)
    if not historical_customer.empty:
        df_customer_async = pd.concat([historical_customer, df_customer_async], ignore_index=True)
    # if not historical_source.empty:
    #     df_source_sync = pd.concat([historical_source, df_source_sync], ignore_index=True)

    logging.info(f"Total response count of Customer Data : {len(df_customer_async)}")
    logging.info(f"Total response count of Program Data : {len(df_program_async)}")
    logging.info(f"Total response count of Source Code Data : {len(df_source_sync)}")

    # Create zip and city columns
    df_customer_async["zip"] = df_customer_async["address"].apply(lambda x: parse_address(x).get("zip"))
    df_customer_async["city"] = df_customer_async["address"].apply(lambda x: parse_address(x).get("city"))
    logging.info("Zip and City columns created successfully.")

    # Filter out columns from dataframes
    df_program = df_program_async[["id", "canceledBy", "cancelCode", "cancelDate", "customerNumber", "dateSold", "numberOfServices",
                                   "programCodeId", "route", "standardPrice", "sourceCode", "programDescription"]]

    df_customer = df_customer_async[
        ["id", "address", "since", "statusCharacter", "firstName", "lastName", "zip", "city"]]

    df_source_code = df_source_sync[["id", "sourceDescription"]]
    logging.info(f"Columns filtered from dataframes: {df_program.columns}, {df_customer.columns},"
                 f" {df_source_code.columns}")

    # Joining the program and customer dataframes using overall data
    df_program_customer = pd.merge(df_program, df_customer, left_on="customerNumber", right_on="id", how="inner",
                                   suffixes=("Program", "Customer"))

    # Joining the merged dataframe with the source dataframe
    df_program_customer_source = pd.merge(df_program_customer, df_source_code, left_on="sourceCode", right_on="id",
                                          how="inner", suffixes=("Program", "Source"))
    logging.info("Join operation performed successfully.")

    # Rename the columns Id to Id Source
    df_program_customer_source.rename(columns={"id": "Id Source"}, inplace=True)

    # Extract address data
    df_program_customer_source["address"] = df_program_customer_source["address"].apply(extract_address)
    logging.info("Address data extracted successfully.")

    # Save the dataframes to a polars dataframe
    df_final = pl.from_pandas(df_program_customer_source)
    logging.info("Data saved to polars dataframe successfully.")

    # Save the dataframe to hyper file
    pantab.frame_to_hyper(df_final, "sales_output_incremental.hyper", table="sales report")
    df_final.write_csv("sales_output_incremental.csv")
    logging.info("Data saved to hyper,csv file successfully.")

    end_time = time.time()
    elapsed_time = end_time - start_time
    logging.info(f"Total API requests sent: {total_api_requests}")
    print(f"Total API requests sent: {total_api_requests}")
    logging.info(f"----- End of Script: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} -----")
    logging.info(f"Total execution time: {elapsed_time:.2f} seconds")
    print(f"Total execution time: {elapsed_time:.2f} seconds")
