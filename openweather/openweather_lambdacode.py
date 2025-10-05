# LAMBDA_CODE_ONE

import os
import json
import boto3
import urllib.request
import urllib.error # Import for specific error handling
from datetime import datetime
from decimal import Decimal # <-- ADD THIS IMPORT

# Environment variables
API_KEY = os.environ['OPENWEATHER_API_KEY']
# Ensure your CITIES environment variable is clean, e.g., "London,New York,India"
CITIES = os.environ['CITIES'].split(',')
DYNAMODB_TABLE_NAME = os.environ['DYNAMODB_TABLE_NAME']

def lambda_handler(event, context):
    dynamodb = boto3.resource('dynamodb')
    table = dynamodb.Table(DYNAMODB_TABLE_NAME)
    
    # Base URL for the OpenWeather API
    BASE_URL = "http://api.openweathermap.org/data/2.5/weather"
    
    for city in CITIES:
        try:
            # Construct the full API URL
            url = f"{BASE_URL}?q={city}&appid={API_KEY}&units=metric"
            
            # Use urllib.request to make the API call
            with urllib.request.urlopen(url) as response:
                
                # Check for HTTP errors
                if response.getcode() != 200:
                    raise Exception(f"API returned status code {response.getcode()} for {city}")
                
                # Read and decode the response body
                data_json = response.read().decode('utf-8')
                data = json.loads(data_json)
            
            # Prepare data for DynamoDB
            timestamp = datetime.now().isoformat()
            
            # --- START OF THE CRITICAL FIX: CONVERTING FLOATS TO DECIMAL ---
            item = {
                'city': data['name'],
                'timestamp': timestamp,
                # Use Decimal(str(value)) for all numerical attributes
                'temperature_c': Decimal(str(data['main']['temp'])),
                'feels_like_c': Decimal(str(data['main']['feels_like'])),
                'humidity': Decimal(str(data['main']['humidity'])),
                'pressure_hpa': Decimal(str(data['main']['pressure'])),
                'wind_speed_m_s': Decimal(str(data['wind']['speed'])),
                'weather_description': data['weather'][0]['description']
            }
            # --- END OF THE CRITICAL FIX ---
            
            print(f"Item prepared for DB: {item}")
            # Write data to DynamoDB
            table.put_item(Item=item)
            print(f"Successfully ingested data for {city}")
        
        # Catch 4xx and 5xx HTTP errors specifically
        except urllib.error.HTTPError as e:
            print(f"HTTP Error for {city} (Code: {e.code}): {e.reason}")
        # Catch other network/URL errors (e.g., DNS failure, no internet connection)
        except urllib.error.URLError as e:
            print(f"URL Error for {city}: {e.reason}")
        except Exception as e:
            print(f"An unexpected error occurred for {city}: {e}")

    return {
        'statusCode': 200,
        'body': json.dumps('Weather data ingestion complete.')
    }


# LAMBDA_CODE_TWO


import decimal
import json
import os
import boto3
from datetime import datetime
from boto3.dynamodb.types import TypeDeserializer

# --- REQUIRED FIX: CUSTOM JSON ENCODER FOR DECIMAL TYPES ---
class DecimalEncoder(json.JSONEncoder):
    """
    Custom JSON encoder to handle Decimal types (used by DynamoDB).
    Converts Decimal objects to standard JSON numbers (int or float).
    """
    def default(self, obj):
        if isinstance(obj, decimal.Decimal):
            # Check if it's an integer and return as int to avoid unnecessary '.0'
            if obj % 1 == 0:
                return int(obj)
            # Otherwise, return as a float
            return float(obj)
        # Let the base class handle other types
        return super(DecimalEncoder, self).default(obj)
# -----------------------------------------------------------

# Initialize Boto3 clients
s3_client = boto3.client('s3')
# We need to deserialize the DynamoDB format into standard Python types (floats, strings)
deserializer = TypeDeserializer()

# Environment Variable (MUST BE SET IN LAMBDA CONFIGURATION)
# Key: S3_BUCKET_NAME, Value: chrisopenweatherbucket
S3_BUCKET_NAME = os.environ.get('S3_BUCKET_NAME', 'chrisopenweatherbucket')

def lambda_handler(event, context):
    
    # 1. INITIALIZE AGGREGATION VARIABLES
    # Track metrics for aggregation
    total_temp = 0.0
    total_humidity = 0
    record_count = 0
    
    # List to hold all processed records for the final report file
    processed_records = []

    # 2. PROCESS DYNAMODB STREAM RECORDS
    # Note: If the error 'Records' is seen again, it means a manual test without a 'Records' key was used.
    for record in event['Records']:
        
        # We only care about new items (INSERT) or modified items (MODIFY)
        if record['eventName'] in ['INSERT', 'MODIFY']:
            try:
                # DynamoDB Stream sends the data in a nested, specific format (DynamoDB JSON).
                # We use the TypeDeserializer to convert it back to standard Python dict.
                new_image_ddb = record['dynamodb']['NewImage']
                
                # Convert DDB types to standard Python types (e.g., Decimal -> float)
                new_item = {k: deserializer.deserialize(v) for k, v in new_image_ddb.items()}
                
                # --- AGGREGATION LOGIC ---
                # Ensure the fields exist before accessing them
                if 'temperature_c' in new_item and 'humidity' in new_item:
                    
                    # Store the record for the file
                    processed_records.append(new_item)
                    
                    # Aggregate data
                    # Ensure conversion to float/int, although deserializer should handle it
                    total_temp += float(new_item['temperature_c'])
                    total_humidity += int(new_item['humidity'])
                    record_count += 1
                
                print(f"Successfully processed record for city: {new_item.get('city', 'N/A')}")
                
            except KeyError as e:
                # Log if a field is missing, but continue processing other records
                print(f"KeyError processing DynamoDB record. Missing key: {e}. Record will be skipped.")
                continue
            except Exception as e:
                print(f"Unexpected error during record processing: {e}")
                continue

    # 3. CALCULATE AGGREGATE METRICS
    if record_count > 0:
        avg_temp = round(total_temp / record_count, 2)
        avg_humidity = round(total_humidity / record_count, 2)
    else:
        # No valid records processed in this batch
        print("No valid records found in the DynamoDB stream event. Exiting.")
        return {'statusCode': 200, 'body': 'No records processed.'}

    # 4. PREPARE THE FINAL REPORT
    report_data = {
        'timestamp_of_report': datetime.now().isoformat(),
        'processed_records_count': record_count,
        'average_temperature_c': avg_temp,
        'average_humidity': avg_humidity,
        'individual_records': processed_records # Include all records in the report for detail
    }
    
    # Uses the defined DecimalEncoder to handle Decimal values from DynamoDB
    report_json = json.dumps(report_data, indent=4, cls=DecimalEncoder)
    
    # 5. UPLOAD TO S3
    
    # Create a unique key (path + filename) based on the current minute
    file_key = f"aggregated/report_{datetime.now().strftime('%Y-%m-%d-%H-%M')}.json"
    
    try:
        s3_client.put_object(
            Bucket=S3_BUCKET_NAME,
            Key=file_key,
            Body=report_json,
            ContentType='application/json'
        )
        print(f"Successfully uploaded aggregated report to s3://{S3_BUCKET_NAME}/{file_key}")
        
    except Exception as e:
        print(f"FATAL S3 UPLOAD ERROR: {e}")
        # Re-raise the exception to signal Lambda failure and potentially retry the batch
        raise e 

    return {
        'statusCode': 200,
        'body': json.dumps('Weather aggregation and S3 upload complete.')
    }