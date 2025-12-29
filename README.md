Predictive Maintenance System using Kafka, InfluxDB, and Grafana

This project implements a real-time predictive maintenance system to monitor machine health using continuously generated sensor data.
Machine parameters such as temperature, vibration, pressure, and torque are simulated and streamed using Apache Kafka. 
A Kafka consumer processes the data, detects potential failures, and stores time-series metrics in InfluxDB. Grafana dashboards are used to visualize real-time machine status and trends. 
The system helps in early detection of abnormal behavior, supporting proactive maintenance decisions.

## How to Run
1. Start Kafka and InfluxDB using Docker:
   docker-compose up -d

2. Run the Kafka producer:
   python producer.py

3. Run the Kafka consumer:
   python consumer_to_influx.py

4. Access Grafana to view real-time machine metrics and alerts.


