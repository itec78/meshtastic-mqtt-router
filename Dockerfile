FROM python:3.10-alpine
RUN apk update && apk add --no-cache tzdata
ENV TZ=UTC

COPY requirements.txt .
RUN pip install -r requirements.txt

WORKDIR /app
COPY app/ .

ENTRYPOINT [ "python", "mqttrouter.py" ]
