FROM python:3.12-alpine
WORKDIR /app
COPY relay_server.py .
EXPOSE 22121
CMD ["python", "-u", "relay_server.py"]