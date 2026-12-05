# Official Playwright image: ships Chromium + all required system libs already installed,
# which avoids a long/fragile apt-get list and keeps the image reliable across Fly deploys.
FROM mcr.microsoft.com/playwright/python:v1.47.0-jammy

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .
EXPOSE 8080
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8080"]