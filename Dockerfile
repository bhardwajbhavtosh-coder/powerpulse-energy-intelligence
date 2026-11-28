FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY . .
EXPOSE 8000
CMD ["python", "-m", "backend.powerpulse.cli", "--db", "/app/runtime/powerpulse.db", "serve", "--host", "0.0.0.0", "--port", "8000", "--static-dir", "."]
