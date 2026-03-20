import os
import subprocess
import time
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import clickhouse_connect

# Get the absolute path of the directory containing this DAG file
DAGS_FOLDER = os.path.dirname(os.path.realpath(__file__))

# Navigate up two levels to get the root of the veloStream repository
PROJECT_ROOT = os.path.abspath(os.path.join(DAGS_FOLDER, '../../'))

# Construct bulletproof absolute paths
CONSUMER_PATH = os.path.join(PROJECT_ROOT, 'src/consumer')
PRODUCER_PATH = os.path.join(PROJECT_ROOT, 'src/producer')

default_args = {
    'owner': 'data-eng',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,                                  
    'retry_delay': timedelta(seconds=10),          
}

def provision_clickhouse_table():
    """Idempotently creates the target MergeTree table in ClickHouse."""
    client = clickhouse_connect.get_client(
        host='localhost', port=8123, username='default', 
        password='password123', database='velostream'
    )
    query = """
    CREATE TABLE IF NOT EXISTS taxi_trips (
        vendor_id Int64,
        tpep_pickup_datetime Int64,
        tpep_dropoff_datetime Int64,
        trip_distance Float64,
        fare_amount Float64
    ) ENGINE = MergeTree()
    ORDER BY (tpep_pickup_datetime, vendor_id)
    """
    client.command(query)
    print("ClickHouse table 'taxi_trips' provisioned successfully.")

def verify_clickhouse_data():
    client = clickhouse_connect.get_client(
        host='localhost', port=8123, username='default', 
        password='password123', database='velostream'
    )
    result = client.command('SELECT count() FROM taxi_trips')
    print(f"Total benchmark records successfully loaded into ClickHouse: {result}")

def start_consumer_process():
    """Starts the consumer in a completely detached background process."""
    log_path = os.path.join(CONSUMER_PATH, 'consumer.log')
    pid_path = os.path.join(CONSUMER_PATH, 'consumer.pid')
    
    # Bypass 'source venv' by calling the virtual environment's Python directly
    python_executable = os.path.join(CONSUMER_PATH, 'venv', 'bin', 'python')
    
    with open(log_path, 'w') as log_file:
        process = subprocess.Popen(
            ["python", 'main.py'],
            cwd=CONSUMER_PATH,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,  # Crucial: disconnect standard input
            start_new_session=True     # MAGIC BULLET: Detaches from Airflow's process tree
        )
        
    # Save the PID so the kill_consumer task can find it later
    with open(pid_path, 'w') as pid_file:
        pid_file.write(str(process.pid))
        
    print(f"Consumer safely detached and running with PID: {process.pid}")
    time.sleep(5) # Give the consumer 5 seconds to connect to Kafka

def monitor_consumer_lag():
    """Monitors Kafka Consumer Lag to ensure the queue is completely drained.
    Fails the task if the lag gets stuck, indicating a dead consumer."""
    
    print("Monitoring Kafka Consumer Lag...")
    previous_lag = -1
    stuck_iterations = 0
    
    while True:
        # Execute the native Kafka CLI tool inside the Docker container
        cmd = [
            "docker", "exec", "velostream-kafka",
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server", "localhost:9092",
            "--describe", "--group", "velostream-etl-group"
        ]
        
        result = subprocess.run(cmd, capture_output=True, text=True)
        
        lag = None
        # Parse the standard table output from the Kafka CLI tool
        for line in result.stdout.split('\n'):
            if 'taxi-trips' in line:
                parts = line.split()
                # The CLI outputs: GROUP TOPIC PARTITION CURRENT LOG-END LAG
                if len(parts) >= 6:
                    lag_str = parts[5]
                    
                    if lag_str == '-':
                        # Consumer group exists but hasn't committed its very first offset yet
                        continue
                    
                    lag = int(lag_str)
                    break
        
        if lag is None:
            print("Consumer group not registered or no offsets committed yet. Waiting...")
            time.sleep(5)
            continue
            
        print(f"Current Kafka Lag: {lag} messages remaining in queue")
        
        if lag == 0:
            print("Kafka queue fully drained! All messages accounted for.")
            break
            
        # The ultimate safety check: Did the consumer die?
        if lag == previous_lag:
            stuck_iterations += 1
            if stuck_iterations >= 3: # 15 seconds of zero progress
                raise Exception(
                    f"CRITICAL FAILURE: Consumer lag is stuck at {lag}. "
                    "The Python consumer process likely crashed or was killed prematurely!"
                )
        else:
            stuck_iterations = 0 # Reset the counter because the consumer is chewing through data
            
        previous_lag = lag
        time.sleep(5)

with DAG(
    'velostream_benchmark_run',
    default_args=default_args,
    catchup=False,
    description='Automated orchestration of the high-throughput ETL benchmark'
) as dag:

    # Phase 1: Use Docker exec to provision the topic instead of Strimzi
    provision_topic = BashOperator(
        task_id='provision_kafka_topic',
        bash_command='docker exec velostream-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic taxi-trips --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1'
    )

    provision_table = PythonOperator(
        task_id='provision_clickhouse_table',
        python_callable=provision_clickhouse_table,
    )

    start_consumer = PythonOperator(
        task_id='start_etl_consumer',
        python_callable=start_consumer_process,
    )

    wait_for_drain = PythonOperator(
        task_id='monitor_consumer_lag',
        python_callable=monitor_consumer_lag,
    )

    run_producer_benchmark = BashOperator(
        task_id='run_go_producer',
        bash_command=f'cd {PRODUCER_PATH} && go run .',
    )
    
    kill_consumer = BashOperator(
        task_id='stop_etl_consumer',
        bash_command=f'kill $(cat {CONSUMER_PATH}/consumer.pid) || true',  # Use '|| true' to prevent failure if the process is already stopped
        trigger_rule='all_done'
    )

    validate_data = PythonOperator(
        task_id='verify_clickhouse_insertion',
        python_callable=verify_clickhouse_data,
    )

    # Phase 1 Execution Order
    provision_topic >> provision_table >> start_consumer >> run_producer_benchmark >> wait_for_drain >> kill_consumer >> validate_data