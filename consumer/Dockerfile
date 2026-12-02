# Use lightweight official Python image
FROM python:3.11-slim

# Set working directory inside container
WORKDIR /app

# Python environment variables for container optimization
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

# Copy requirements first to leverage Docker layer caching
COPY requirements.txt .

# Install dependencies without caching to keep image size minimal
RUN pip install --no-cache-dir -r requirements.txt

# Copy consumer application code
COPY db_writer.py .

# Entrypoint command to run consumer script
CMD ["python", "-u", "db_writer.py"]
