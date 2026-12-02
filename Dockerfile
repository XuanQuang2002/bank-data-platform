FROM python:3.12-slim

WORKDIR /app

# Dependencies first: this layer is cached until requirements.txt changes
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/transaction_api/ ./transaction_api/

# Don't run the app as root inside the container
USER nobody

CMD ["uvicorn", "transaction_api.transaction_api_main:app", "--host", "0.0.0.0", "--port", "8000"]