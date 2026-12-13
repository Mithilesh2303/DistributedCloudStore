FROM python:3.11-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . ./client_ui

EXPOSE 3000

CMD ["uvicorn", "client_ui.src.main:app", "--host", "0.0.0.0", "--port", "3000"]

