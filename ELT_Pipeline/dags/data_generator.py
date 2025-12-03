"""
Synthetic Air Quality Data Generator
Simulates sensors in different city zones
"""
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import random

def generate_air_quality_data(start_date, end_date, sensors=10):
    """
    Generate synthetic air quality data
    
    Parameters:
    - start_date: initial date
    - end_date: final date
    - sensors: number of sensors
    """
    date_range = pd.date_range(start=start_date, end=end_date, freq='H')
    
    zones = ['Downtown', 'North', 'South', 'East', 'West', 
             'Industrial', 'Residential', 'Commercial', 'Park', 'Suburbs']
    
    data = []
    
    for sensor_id in range(1, sensors + 1):
        zone = random.choice(zones)
        
        # Base pollution level by zone
        base_pm25 = {
            'Industrial': 45, 'Downtown': 35, 'Commercial': 30,
            'North': 25, 'South': 28, 'East': 26, 'West': 27,
            'Residential': 20, 'Park': 15, 'Suburbs': 18
        }
        
        for timestamp in date_range:
            # Variation by time of day (higher pollution during rush hours)
            hour_factor = 1.0
            if 7 <= timestamp.hour <= 9 or 17 <= timestamp.hour <= 19:
                hour_factor = 1.5
            elif 22 <= timestamp.hour or timestamp.hour <= 5:
                hour_factor = 0.7
            
            # Random variation
            noise = np.random.normal(0, 5)
            
            pm25 = max(0, base_pm25.get(zone, 25) * hour_factor + noise)
            pm10 = pm25 * 1.8 + np.random.normal(0, 8)
            no2 = pm25 * 0.8 + np.random.normal(0, 4)
            co = pm25 * 0.3 + np.random.normal(0, 0.2)
            o3 = 50 + np.random.normal(0, 10)
            
            # Temperature and humidity
            temp = 20 + 10 * np.sin(timestamp.hour * np.pi / 12) + np.random.normal(0, 2)
            humidity = 60 + 20 * np.sin((timestamp.hour - 6) * np.pi / 12) + np.random.normal(0, 5)
            
            # Insert some missing values randomly (5% probability)
            if random.random() < 0.05:
                pm25 = None
            if random.random() < 0.03:
                no2 = None
            
            data.append({
                'timestamp': timestamp,
                'sensor_id': f'SENSOR_{sensor_id:03d}',
                'zone': zone,
                'pm2_5': round(pm25, 2) if pm25 is not None else None,
                'pm10': round(pm10, 2),
                'no2': round(no2, 2) if no2 is not None else None,
                'co': round(co, 2),
                'o3': round(o3, 2),
                'temperature': round(temp, 1),
                'humidity': round(humidity, 1),
                'status': random.choice(['active', 'active', 'active', 'maintenance'])
            })
    
    df = pd.DataFrame(data)
    return df

if __name__ == "__main__":
    # Generate data for the last 30 days
    end_date = datetime.now()
    start_date = end_date - timedelta(days=30)
    
    df = generate_air_quality_data(start_date, end_date, sensors=10)
    
    # Save as CSV
    output_file = '/tmp/air_quality_raw.csv'
    df.to_csv(output_file, index=False)
    print(f"Data generated: {len(df)} records")
    print(f"File saved at: {output_file}")
    print(f"\nFirst rows:")
    print(df.head())