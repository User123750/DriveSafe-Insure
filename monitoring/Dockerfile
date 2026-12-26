FROM python:3.11-slim

WORKDIR /app
RUN pip install --no-cache-dir kafka-python-ng==2.2.3 psycopg2-binary==2.9.9
COPY realtime_monitor.py /app/realtime_monitor.py

CMD ["python", "-u", "/app/realtime_monitor.py"]