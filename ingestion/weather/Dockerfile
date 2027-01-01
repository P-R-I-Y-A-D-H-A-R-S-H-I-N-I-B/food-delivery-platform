FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY weather_ingest ./weather_ingest

# Run as a non-root user
RUN useradd --create-home --uid 10001 appuser
USER appuser

CMD ["python", "-m", "weather_ingest.main"]
