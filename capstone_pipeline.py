import requests
import pandas as pd
from sqlalchemy import create_engine
from snowflake.sqlalchemy import URL
import logging

from datetime import datetime



# Setup logging
logging.basicConfig(
    filename='capstone_pipeline.log',
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

CITIES = [
    {'city': 'Mumbai', 'lat': 19.07, 'lon': 72.87},
    {'city': 'Delhi', 'lat': 28.61, 'lon': 77.20},
    {'city': 'Bangalore', 'lat': 12.97, 'lon': 77.59},
    {'city': 'Chennai', 'lat': 13.08, 'lon': 80.27},
    {'city': 'Kolkata', 'lat': 22.57, 'lon': 88.36},
    {'city': 'Hyderabad', 'lat': 17.38, 'lon': 78.47},
    {'city': 'Pune', 'lat': 18.52, 'lon': 73.85},
    {'city': 'Ahmedabad', 'lat': 23.02, 'lon': 72.57},
    {'city': 'Jaipur', 'lat': 26.91, 'lon': 75.79},
    {'city': 'Lucknow', 'lat': 26.85, 'lon': 80.95}
]

def extract_weather_data():
    logging.info("Starting extraction from Open Meteo API...")
    records = []
    
    for city in CITIES:
        try:
            url = "https://api.open-meteo.com/v1/forecast"
            params = {
                'latitude': city['lat'],
                'longitude': city['lon'],
                'current_weather': True
            }
            response = requests.get(url, params=params)
            response.raise_for_status()
            data = response.json()
            weather = data['current_weather']
            records.append({
                'city': city['city'],
                'temperature': weather['temperature'],
                'windspeed': weather['windspeed'],
                'winddirection': weather['winddirection'],
                'weathercode': weather['weathercode'],
                'is_day': weather['is_day'],
                'extracted_at': datetime.now()
            })
            logging.info(f"Extracted data for {city['city']}")
        except Exception as e:
            logging.error(f"Failed to extract {city['city']}: {str(e)}")
    
    df = pd.DataFrame(records)
    logging.info(f"Extracted {len(df)} cities successfully!")
    return df

# Test extraction
df = extract_weather_data()
print(df)


def transform_data(df):
    logging.info("Starting transformation...")
    
    # Add heat category
    df['heat_category'] = df['temperature'].apply(
        lambda x: 'Extreme' if x > 40 else 
                  'Hot' if x > 35 else 
                  'Warm' if x > 25 else 'Cool'
    )
    
    # Add weather description
    weather_codes = {
        0: 'Clear sky',
        1: 'Mainly clear',
        2: 'Partly cloudy',
        3: 'Overcast',
        51: 'Light drizzle',
        95: 'Thunderstorm'
    }
    df['weather_description'] = df['weathercode'].map(weather_codes).fillna('Unknown')
    
    # Add pipeline run timestamp
    df['loaded_at'] = datetime.now()
    
    logging.info(f"Transformation complete — {len(df)} rows transformed!")
    return df
df = extract_weather_data()
df = transform_data(df)
print(df[['city', 'temperature', 'heat_category', 'weather_description']])

#####

def validate_data(df):
    logging.info("Starting validation...")
    
    # Check no nulls
    assert df.isnull().sum().sum() == 0, "Null values found!"
    
    # Check realistic temperatures
    assert df['temperature'].between(-10, 60).all(), "Temperature out of range!"
    
    # Check no duplicates
    assert df.duplicated(subset=['city']).sum() == 0, "Duplicate cities found!"
    
    logging.info("Validation passed — data is clean!")
    return df

def load_to_snowflake(df):
    logging.info("Connecting to Snowflake...")
    
    snowflake_engine = create_engine(URL(
        account='ALKLZGQ-JZ69493',
        user='subiyasnowflake84',
        password='Subiyatabassum84',
        database='WEATHER_DB',
        schema='RAW',
        warehouse='WEATHER_WH'
    ))
    
    logging.info("Loading data into Snowflake...")
    df.to_sql(
        'weather',
        snowflake_engine,
        if_exists='replace',
        index=False
    )
    logging.info(f"Successfully loaded {len(df)} rows into Snowflake!")

def run_pipeline():
        try:
            logging.info("Pipeline started!")
            df = extract_weather_data()
            df = transform_data(df)
            df = validate_data(df)
            load_to_snowflake(df)
            logging.info("Pipeline completed successfully!")
            print("Pipeline completed successfully!")
            print(df[['city', 'temperature', 'heat_category', 'weather_description']])
        except Exception as e:
            logging.error(f"Pipeline failed: {str(e)}")
            print(f"Pipeline failed: {str(e)}")

if __name__ == "__main__":
    run_pipeline()