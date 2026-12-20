FROM python:3.12-slim
RUN pip install --no-cache-dir "fastapi==0.115.*" "uvicorn==0.32.*" "httpx==0.27.*" "pyjwt[crypto]==2.10.*"
WORKDIR /app
COPY gateway.py .
USER nobody
EXPOSE 8443
CMD ["uvicorn", "gateway:app", "--host", "0.0.0.0", "--port", "8443", "--no-access-log"]
