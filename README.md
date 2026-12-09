# tproxy (`telemetry-proxy`)

Standalone, payload-agnostic Go MQTT transport proxy for GitOps/ArgoCD deployments. It intercepts configurable local MQTT topics, frames batches in a length-prefixed binary format, applies zlib compression and ChaCha20-Poly1305 AEAD encryption for bridge transit, handles network backpressure with backfill queuing, and unpacks inbound batches back to their original topics (or an optional downstream prefix).

## Repository Layout

```text
tproxy/
├── code/
│   ├── Dockerfile
│   ├── go.mod
│   ├── go.sum
│   ├── main.go
│   └── VERSION
├── docs/
│   └── tproxy_architecture_implementation_overview.md
├── gitops-example/
│   └── apps/
│       └── tproxy/
│           ├── base/
│           │   ├── kustomization.yaml
│           │   ├── tproxy-deployment.yaml
│           │   ├── tproxy-hpa.yaml
│           │   └── tproxy-service.yaml
│           └── overlays/
│               ├── edge/
│               │   ├── kustomization.yaml
│               │   └── tproxy-sealedsecret.yaml
│               └── server/
│                   ├── kustomization.yaml
│                   └── tproxy-sealedsecret.yaml
├── LICENSE
└── README.md
```

---

### Legal Disclaimer

*This repository is a software product and is not official communication of the National Oceanic and Atmospheric Administration (NOAA), or the United States Department of Commerce (DOC). All NOAA GitHub project code is provided on an 'as is' basis and the user assumes responsibility for its use. Any claims against the DOC or DOC bureaus stemming from the use of this GitHub project will be governed by all applicable Federal law. Any reference to specific commercial products, processes, or services by service mark, trademark, manufacturer, or otherwise, does not constitute or imply their endorsement, recommendation, or favoring by the DOC. The DOC seal and logo, or the seal and logo of a DOC bureau, shall not be used in any manner to imply endorsement of any commercial product or activity by the DOC or the United States Government.*
````[cite: 21]
