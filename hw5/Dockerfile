FROM alpine:3.20

RUN sed -i 's|https://|http://|g' /etc/apk/repositories && \
    apk add --no-cache python3 py3-boto3

WORKDIR /app
COPY skills_pairs.py /app/skills_pairs.py

ENTRYPOINT ["python3", "/app/skills_pairs.py"]
