FROM golang:1.26-alpine3.23 AS builder

WORKDIR /app

RUN apk add --no-cache git

COPY . .
RUN go mod download
RUN go build -buildvcs=false -o /bin/app ./cmd/app
RUN go install -tags 'postgres' github.com/golang-migrate/migrate/v4/cmd/migrate@v4.18.1

FROM alpine:3.23

RUN apk upgrade --no-cache && apk add --no-cache tzdata

ENV TZ=Europe/Moscow

WORKDIR /app

COPY ./entrypoint.sh .
COPY ./migrations /app/migrations
COPY --from=builder /bin/app /app/app
COPY --from=builder /go/bin/migrate /app/migrate

RUN chmod +x /app/entrypoint.sh

EXPOSE 8080

USER nobody

ENTRYPOINT ["/app/entrypoint.sh"]
CMD ["/app/app"]
