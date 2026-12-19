FROM apache/spark:3.5.1-python3

USER root
RUN apt-get update && \
    apt-get install -y --no-install-recommends python3-pip && \
    pip3 install --no-cache-dir numpy mlflow-skinny==2.16.2 requests && \
    rm -rf /var/lib/apt/lists/*