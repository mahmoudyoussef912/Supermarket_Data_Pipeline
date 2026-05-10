import pandas as pd
import numpy as np
import os

# Configuration for data generation
source_file = '/opt/airflow/data/SuperMarket_Data.csv'
output_dir = '/opt/airflow/landing_zone/'

def simulate_ingestion():
    # Read the master dataset
    if not os.path.exists(source_file):
        print("Source data not found.")
        return

    data = pd.read_csv(source_file)
    
    # Select a random subset of data to simulate new transactions
    sample_size = np.random.randint(5, 20)
    batch_data = data.sample(n=sample_size)
    
    # Generate a unique filename for each batch
    file_id = len(os.listdir(output_dir))
    output_path = f"{output_dir}transaction_{file_id}.csv"
    
    # Save to Landing Zone
    batch_data.to_csv(output_path, index=False)
    print(f"Simulation Complete: {output_path} generated.")

if __name__ == "__main__":
    simulate_ingestion()