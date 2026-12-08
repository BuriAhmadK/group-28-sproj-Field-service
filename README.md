# Group 28 — SProj Field Service

Repository for Group 28's senior-year project: an industrial equipment monitoring and field service platform.

The first implemented deliverable is the self-contained [telemetry streaming and fault detection demo](telemetry-demo/README.md). It simulates equipment, publishes telemetry to Kafka, processes it with Spark, archives raw messages in Parquet, and persists fault incidents in PostgreSQL.

```text
Sproj_Repo/
├── README.md                  # Overall project overview
├── .gitignore                 # Shared repository ignores
└── telemetry-demo/            # Standalone initial engineering demo
    ├── README.md              # Demo setup, architecture and operation
    ├── VERIFICATION.md        # Executed verification results
    ├── docker-compose.yml     # Multi-node Kafka and telemetry deployment
    ├── common/                # Shared configuration and telemetry contract
    ├── config/                # Fleet, scenarios and detection rules
    ├── infrastructure/        # One-shot Kafka provisioning and inspection
    ├── database/              # PostgreSQL schema
    ├── simulator/             # Stateful equipment simulator / Kafka producer
    ├── stream_processor/      # Spark consumer, archive, detection and sink
    ├── scripts/               # Demo, verification and explicit reset utilities
    ├── tests/                 # Unit and live-service integration tests
    └── data/                  # Local runtime data; only .gitkeep is tracked
```

## Run the demo

From this repository's root:

```bash
cd telemetry-demo
docker compose up --build -d
docker compose ps
```

Run all demo commands from `telemetry-demo/`; see its [README](telemetry-demo/README.md) for configuration, fault injection, inspection, testing, recovery and safe shutdown. The demo's environment settings and Docker build context belong to that folder.

The repository root is reserved for the overall SProj project. Future project components can sit alongside `telemetry-demo/` as they are implemented; this demo does not implement work orders, technician scheduling, Jira integration or cloud deployment.
