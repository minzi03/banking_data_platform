FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir psycopg2-binary==2.9.10 kafka-python==3.0.13 boto3==1.44.23 PyYAML==6.0.3
USER 65534:65534
EXPOSE 9120
CMD ["python", "-u", "/app/cdc_exporter.py"]
