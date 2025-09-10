import boto3
import time

athena = boto3.client('athena')

DATABASE = "movie_failed_redord_analysis"
TABLE = "faild_record_analysis"
OUTPUT = "s3://movie-raw-data/failed_data/"

def lambda_handler(event, context):
    query = f"""
        SELECT Series_Title, Released_Year, IMDB_Rating
        FROM {TABLE}
        WHERE IMDB_Rating IS NULL
    """
    
    response = athena.start_query_execution(
        QueryString=query,
        QueryExecutionContext={'Database': DATABASE},
        ResultConfiguration={'OutputLocation': OUTPUT}
    )
    
    execution_id = response['QueryExecutionId']
    
    # Optionally wait for query to complete
    while True:
        result = athena.get_query_execution(QueryExecutionId=execution_id)
        state = result['QueryExecution']['Status']['State']
        
        if state in ['SUCCEEDED', 'FAILED', 'CANCELLED']:
            break
        time.sleep(2)
    
    if state == 'SUCCEEDED':
        return {"status": "success", "query_id": execution_id}
    else:
        return {"status": "failed", "reason": result}
