FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY llm_bridge llm_bridge
USER 65534
EXPOSE 8000
CMD ["uvicorn", "llm_bridge.main:app", "--host", "0.0.0.0", "--port", "8000"]
