FROM golang:1.21 AS builder

WORKDIR /app

# Install build dependencies
RUN apt-get update && apt-get install -y gcc libc6-dev

# Copy source code first
COPY . .

# Initialize go module if needed and download dependencies
RUN go mod download

# Build the LightQueue binary
RUN CGO_ENABLED=1 go build -o lightqueue .
RUN chmod +x lightqueue

# Final stage
FROM alpine:latest

# Install runtime dependencies
RUN apk add --no-cache ca-certificates

WORKDIR /app

# Copy the binary from builder stage
COPY --from=builder /app/lightqueue .

# Create data directory
RUN mkdir -p /app/data

# Expose port for HTTP API
EXPOSE 8080

# Default command
CMD ["./lightqueue"]
