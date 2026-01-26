# filepath: tests/test_ingest_data_visual.py
import pytest
import pandas as pd
from unittest.mock import MagicMock, patch
from pipelines.ingest_data_visual import csv_to_db  # Now works with package


@pytest.fixture
def sample_data():
    # Mock a small DataFrame for testing
    return pd.DataFrame({
        "VendorID": [1, 2],
        "passenger_count": [1, 2],
        "trip_distance": [1.5, 2.0],
        "tpep_pickup_datetime": ["2021-01-01 00:00:00", "2021-01-01 00:01:00"],
        "tpep_dropoff_datetime": ["2021-01-01 00:10:00", "2021-01-01 00:11:00"],
        # Add other columns as needed
    })

# filepath: test/test_ingest_data_visual.py
@patch('pipelines.ingest_data_visual.pd.read_csv')
@patch('pipelines.ingest_data_visual.create_engine')
def test_csv_to_db(mock_engine, mock_read_csv, sample_data):
    # Mock the CSV iterator (return an iterator, not a list)
    mock_read_csv.side_effect = [
        iter([1, 2]),  # First call: count rows (simulate 2 rows)
        iter([sample_data])  # Second call: chunk iterator
    ]
    mock_db_engine = MagicMock()
    mock_engine.return_value = mock_db_engine

    csv_to_db("fake_url", mock_db_engine)

    # Assertions: Check both calls happened
    assert mock_read_csv.call_count == 2  # Expect 2 calls
    # Check first call (row count)
    mock_read_csv.assert_any_call('fake_url', compression='gzip', usecols=[0])
    # Check second call (iterator)
    mock_read_csv.assert_any_call('fake_url', iterator=True, chunksize=100000, compression='gzip', dtype={...})  # Fill in your dtypes
    # Check DB interaction (adjust for your code)
    mock_db_engine.assert_has_calls([MagicMock().to_sql.call_args_list])  # Example for to_sql