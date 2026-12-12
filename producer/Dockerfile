FROM python:3.12-slim

WORKDIR /app
COPY producer/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --timeout=120 --retries=10 -r /app/requirements.txt
COPY producer.py /app/producer.py
COPY schemas /app/schemas

CMD ["python", "producer.py"]
