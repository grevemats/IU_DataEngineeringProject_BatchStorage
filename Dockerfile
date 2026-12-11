FROM python:3.11-slim

WORKDIR /app

# System-Abhängigkeiten installieren
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Python-Abhängigkeiten installieren
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Ingestion-Skript kopieren
COPY ingestion.py .

# Befehl zum Ausführen der Ingestion-Pipeline
CMD ["python", "ingestion.py"]
