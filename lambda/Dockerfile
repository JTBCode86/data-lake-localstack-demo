FROM python:3.12-slim
RUN pip install --no-cache-dir --target /opt/deps duckdb==1.2.2
COPY lambda/package.py /opt/package.py
CMD ["python", "/opt/package.py"]
