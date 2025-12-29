Predictive Maintenance System using Kafka, InfluxDB, and Grafana

This project implements a real-time predictive maintenance system to monitor machine health using continuously generated sensor data.
Machine parameters such as temperature, vibration, pressure, and torque are simulated and streamed using Apache Kafka. 
A Kafka consumer processes the data, detects potential failures, and stores time-series metrics in InfluxDB. Grafana dashboards are used to visualize real-time machine status and trends. 
The system helps in early detection of abnormal behavior, supporting proactive maintenance decisions.
