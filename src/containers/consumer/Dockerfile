FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir boto3==1.40.76
COPY src/lambdas/transaction_consumer/handler.py src/lambdas/transaction_consumer/pipeline.py src/lambdas/transaction_consumer/file_flow.py ./
COPY src/containers/consumer/worker.py .
RUN useradd --system --uid 10001 worker
USER 10001
ENV PYTHONUNBUFFERED=1
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=3s CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/health',timeout=2)"
CMD ["python","worker.py"]
