FROM python:3.11-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app
COPY serving ./serving
EXPOSE 3000
ENTRYPOINT ["python", "-m", "serving.dashboard", "--host", "0.0.0.0", "--port", "3000"]
