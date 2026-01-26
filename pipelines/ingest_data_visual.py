
import pandas as pd
from sqlalchemy import create_engine
from rich.progress import Progress, SpinnerColumn, TextColumn, BarColumn, TaskProgressColumn, TimeRemainingColumn
from rich.console import Console  # Separate import for Console
from pipelines.config import DATABASE_CONFIG, INGEST_CONFIG

# Phase : 1 =>  Load Data from csv files



# ...existing code...
base_url = "https://github.com/DataTalksClub/nyc-tlc-data/releases/download/yellow/"
csv_name = f"yellow_tripdata_{INGEST_CONFIG['year']:04d}-{INGEST_CONFIG['month']:02d}.csv.gz"
url = f"{base_url}{csv_name}"
# ...existing code...

# Phase : 2 => database connection
# Format: postgresql://user:password@host:port/database_name
engine = create_engine(f'postgresql://{DATABASE_CONFIG['user']}:{DATABASE_CONFIG['password']}@{DATABASE_CONFIG['host']}:{DATABASE_CONFIG['port']}/{DATABASE_CONFIG['database_name']}')


def csv_to_db(url, database_engine):
    first_iteration = True
    dtypes =    {
    "VendorID": "Int64",
    "passenger_count": "Int64",
    "trip_distance": "float64",
    "RatecodeID": "Int64",
    "store_and_fwd_flag": "str",
    "PULocationID": "Int64",
    "DOLocationID": "Int64",
    "payment_type": "Int64",
    "fare_amount": "float64",
    "extra": "float64",
    "mta_tax": "float64",
    "tip_amount": "float64",
    "tolls_amount": "float64",
    "improvement_surcharge": "float64",
    "total_amount": "float64",
    "congestion_surcharge": "float64"
    }
    # Calculate total rows for ETA (approximate, as gzipped)
    total_rows = sum(1 for _ in pd.read_csv(url, compression='gzip', usecols=[0]))  # Count rows using first column
    total_chunks = (total_rows // INGEST_CONFIG['chunksize']) + 1

    dataframe_iterator = pd.read_csv(url,iterator=True, chunksize=INGEST_CONFIG['chunksize'], compression='gzip', dtype=dtypes)
    # Use Rich progress bar
    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TaskProgressColumn(),
        TimeRemainingColumn(),
    ) as progress:
        task = progress.add_task("Ingesting data...", total=total_chunks)  # Set total if known, else None for indeterminate

        for dataframe in dataframe_iterator:
            try:
                # convert the date string into timestamp
                dataframe.tpep_pickup_datetime = pd.to_datetime(dataframe.tpep_pickup_datetime)
                dataframe.tpep_dropoff_datetime = pd.to_datetime(dataframe.tpep_dropoff_datetime)
                if first_iteration:
                    # 'replace' creates the table and schema fresh
                    dataframe.to_sql(name=INGEST_CONFIG['target_table'], con=database_engine, if_exists='replace')
                    first_iteration = False
                else:
                    dataframe.to_sql(name=INGEST_CONFIG['target_table'], con=database_engine, if_exists='append')
                # IMPORTANT: This line makes the bar move
                progress.update(task, advance=1, description=f"Ingested {len(dataframe)} rows...")
                progress.console.log(f"Inserted chunk {dataframe.shape[0]} rows into {INGEST_CONFIG['target_table']}")
            except Exception as e:
                progress.console.print(f'[ERROR]: {e}')

    console = Console()
    console.print(f"Finished ingesting data into the {INGEST_CONFIG['target_table']}")
if __name__ == "__main__":
    csv_to_db(url, engine)



