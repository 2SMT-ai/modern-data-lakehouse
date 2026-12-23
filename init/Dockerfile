FROM python:3.11-slim
RUN pip install --no-cache-dir boto3==1.35.0
COPY *.py ./
CMD ["python", "create_buckets.py"]
