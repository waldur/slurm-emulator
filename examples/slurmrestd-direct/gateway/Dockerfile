FROM python:3.14-slim
RUN pip install --no-cache-dir "fastapi==0.168.*" "uvicorn==0.58.*" "httpx==0.29.*" "pyjwt[crypto]==2.15.*"
WORKDIR /app
COPY gateway.py .
USER nobody
EXPOSE 8443
CMD ["uvicorn", "gateway:app", "--host", "0.0.0.0", "--port", "8443", "--no-access-log"]
