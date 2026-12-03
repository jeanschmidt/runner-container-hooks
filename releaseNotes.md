## Features

- The k8s hook retries Kubernetes API calls that fail with transient network or TLS errors (such as `Client network socket disconnected before secure TLS connection was established`, `ECONNRESET`, `ETIMEDOUT`) or apiserver 429/5xx, with backoff (up to 5 attempts, waiting 1s, 3s, 9s and 27s between them), instead of failing the step on the first error. Each retry is logged as a warning. Pod and secret creation is retried only when the request provably never reached the apiserver.

## SHA-256 Checksums

- docker: `<DOCKER_SHA>`
- k8s: `<K8S_SHA>`
