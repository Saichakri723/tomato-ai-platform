FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Override the start command per Railway service:
#   data_plane:          uvicorn data_plane.main:app --host 0.0.0.0 --port ${PORT:-8000}
#   control_plane:       uvicorn control_plane.main:app --host 0.0.0.0 --port ${PORT:-8001}
#   async_trace_worker:  python async_trace_worker.py
CMD ["sh", "-c", "uvicorn data_plane.main:app --host 0.0.0.0 --port ${PORT:-8000} --workers ${WEB_CONCURRENCY:-2}"]
