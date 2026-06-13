# syntax=docker/dockerfile:1

# ---- build stage ----
FROM golang:1.24-alpine AS build

WORKDIR /src

# Cache module downloads.
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Build a static binary. CGO is disabled so the result runs on a scratch image.
RUN CGO_ENABLED=0 GOOS=linux go build \
    -trimpath \
    -ldflags="-s -w" \
    -o /out/metricstream ./cmd/metricstream

# ---- runtime stage ----
FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=build /out/metricstream /usr/local/bin/metricstream

EXPOSE 9090
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/metricstream"]
