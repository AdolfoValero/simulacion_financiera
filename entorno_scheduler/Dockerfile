FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir \
    trino \
    schedule

COPY scheduler.py .

CMD ["python", "scheduler.py"]
