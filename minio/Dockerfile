# MinIO n'est plus publie sur Docker Hub ni quay.io : on le compile depuis les sources officielles.
FROM golang:alpine AS build
RUN apk add --no-cache git
RUN go install github.com/minio/minio@latest

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=build /go/bin/minio /usr/local/bin/minio
EXPOSE 9000 9001
ENTRYPOINT ["minio"]
CMD ["server", "/data", "--console-address", ":9001"]
