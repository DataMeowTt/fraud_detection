# syntax=docker/dockerfile:1.7
# The API plus the transaction generator it runs as a child process (routes/generator.py). The generator's code comes
# from the named build context "generator" (= transaction-generator/, see infra/scripts/build-images.sh).
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    GENERATOR_DIR=/app/generator
WORKDIR /app

COPY requirements.txt .
COPY --from=generator requirements.txt ./generator-requirements.txt
RUN pip install --no-cache-dir -r requirements.txt -r generator-requirements.txt

COPY *.py ./
COPY routes/ ./routes/
COPY --from=generator src/ ./generator/src/

EXPOSE 8000
# 1 worker: the generator run lives in the API process's memory
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
