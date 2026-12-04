FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY main.py view_counter.py ./
ENV PYTHONUNBUFFERED=1
EXPOSE 8000
# One worker per pod: CPU per pod is what the HPA scales on.
# HTTP_IMPL / LOOP_IMPL let the bottleneck experiment run the "before" server (h11 + asyncio).
ENV HTTP_IMPL=httptools LOOP_IMPL=uvloop
CMD ["sh", "-c", "exec uvicorn main:app --host 0.0.0.0 --port 8000 --workers 1 --no-access-log --http $HTTP_IMPL --loop $LOOP_IMPL"]
