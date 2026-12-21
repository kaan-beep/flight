# Legacy single-process image. Build from the repository root:
#   docker build -f legacy/Dockerfile -t flight-radar:latest .
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY legacy/app.py ./

CMD ["python", "app.py"]
