FROM python:3.9-slim

# Install system dependencies (ffmpeg is crucial for audio processing)
RUN apt-get update && apt-get install -y \
    ffmpeg \
    && rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Copy requirements and install
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY . .

# Expose ports
# 8765: WebSocket Server
# 8080: Gradio UI
EXPOSE 8765 8080

# Make run script executable
RUN chmod +x run.sh

# Run the startup script
CMD ["./run.sh"]
