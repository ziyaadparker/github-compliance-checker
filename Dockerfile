# Custom Airflow image with the pipeline's Python dependencies baked in.
# We base off the official Apache Airflow 2.11.0 image (Python 3.11 slim).
FROM apache/airflow:2.11.0-python3.11

# Install project Python dependencies.
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
