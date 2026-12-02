FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod *.go ./
RUN CGO_ENABLED=0 go build -trimpath -o /pulsestream .
FROM alpine:3.22
RUN adduser -D -u 10001 ingest && install -d -o ingest /data
COPY --from=build /pulsestream /usr/local/bin/pulsestream
USER 10001
ENV PULSESTREAM_DATA=/data PULSESTREAM_ADDR=0.0.0.0:8080
ENTRYPOINT ["pulsestream"]
