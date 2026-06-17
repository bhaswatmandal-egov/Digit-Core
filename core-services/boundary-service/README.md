# Boundary Service

Spring Boot service that manages a tenant's administrative hierarchy — boundary **entities**, boundary **hierarchy definitions**, and the boundary **relationships** that record, for each boundary, its type, parent, and materialized path within a hierarchy (country → province → district → … → village).

- **Java:** 17
- **Framework:** Spring Boot 3.2.2
- **Datastore:** PostgreSQL (Flyway migrations under `src/main/resources/db/migration/main`)
- **Messaging:** Kafka (entity/relationship create & update are published to topics and written by `egov-persister`)
- **Context path:** `/boundary-service` &nbsp;•&nbsp; **Default port:** `8081`

---

## API surface

All endpoints are `POST`. Base URL: `http://<host>:8081/boundary-service`.

| Resource | Path | Purpose | Write model |
| --- | --- | --- | --- |
| Hierarchy definition | `/boundary-hierarchy-definition/_create` | Define the boundary-type order for a hierarchy | async (Kafka) |
| Hierarchy definition | `/boundary-hierarchy-definition/_search` | Search hierarchy definitions | — |
| Boundary entity | `/boundary/_create` | Create boundary entities (geometry) | async (Kafka) |
| Boundary entity | `/boundary/_search` | Search boundary entities | — |
| Boundary entity | `/boundary/_update` | Update boundary entities | async (Kafka) |
| Boundary relationship | `/boundary-relationships/_create` | Create a **single** relationship | async (Kafka) → `202 Accepted` |
| Boundary relationship | **`/boundary-relationships/bulk/_create`** | **Create relationships in bulk** | **sync, committed** → `200 OK` |
| Boundary relationship | `/boundary-relationships/_search` | Search the relationship tree | — |
| Boundary relationship | `/boundary-relationships/_update` | Update a relationship's parent | async (Kafka) |

### Single vs. bulk relationship create

The single `_create` **validates then publishes to Kafka**; `egov-persister` writes the row asynchronously. The API returns `202 Accepted` — acceptance, not a committed write. This is fine for one record but, at scale, makes it hard to (a) know a record is actually persisted before creating its children, and (b) detect a write that was accepted but silently failed to persist.

The bulk endpoint exists to remove both problems for high-volume hierarchy creation. See [`docs/Bulk-Boundary-Relationship-Creation-Design.docx`](docs/Bulk-Boundary-Relationship-Creation-Design.docx) for the full design.

---

## Bulk Boundary Relationship Creation

`POST /boundary-relationships/bulk/_create`

Creates many relationships in one request, **synchronously**, with a **per-record outcome**. The valid records are committed inside a single database transaction (a deterministic, durable write — not a Kafka publish), and the response reports exactly which records were created and which failed, with a reason for each. Individual record failures do **not** fail the whole request.

### Semantics

- **Per-record validation.** Each record runs the same business rules as the single create (boundary entity exists, no duplicate, parent exists, correct hierarchy level). A record that fails validation is reported in `failedBoundaryRelationships`; the rest continue.
- **Synchronous, atomic persistence.** All validated records are inserted in one `@Transactional` batch. On success they are durably committed and returned in `successfulBoundaryRelationships` (with their generated `id`). If the commit itself fails (a database error), nothing is persisted and the whole validated set is reported as failed with `BULK_RELATIONSHIP_PERSIST_FAILED` — clean for resubmission.
- **Intra-batch de-duplication.** Two records with the same `(tenantId, hierarchyType, code)` in one request are rejected (`DUPLICATE_RECORD_IN_REQUEST`) so a single duplicate cannot trip the primary key and fail the batch.
- **Batch size.** 1–100 records per request (`@Size(min = 1, max = 100)`). Larger levels must be chunked by the caller.

### Caller contract

The endpoint expects each batch to be a set of **siblings whose parent is already persisted**:

1. Create the hierarchy **top-down**, one level at a time (country, then province, …). Confirm a level is persisted before creating its children — the bulk write being synchronous and committed makes this a genuine barrier.
2. For high-cardinality lower levels (locality, village), split into batches of ≤ 100 where **every record in a batch shares one already-persisted parent** (e.g. villages grouped by their parent locality).
3. On failures, act per record. Because re-submission targets only the missing records, the operation is idempotent in practice. (Note: re-submitting a relationship that already exists currently returns `DUPLICATE_RECORD` for that record, not a silent no-op.)

> Chunking, level sequencing, parallel submission, and Kafka job distribution across workers are the **caller's** responsibility (e.g. boundary-management / project-factory). This service only provides the synchronous bulk write with per-record results.

### Request

```json
{
  "RequestInfo": { "apiId": "boundary", "ver": "1.0", "msgId": "...", "userInfo": { } },
  "BoundaryRelationships": [
    { "tenantId": "pg", "code": "VILLAGE_001", "hierarchyType": "ADMIN", "boundaryType": "Village", "parent": "LOCALITY_01" },
    { "tenantId": "pg", "code": "VILLAGE_002", "hierarchyType": "ADMIN", "boundaryType": "Village", "parent": "LOCALITY_01" }
  ]
}
```

| Field | Required | Notes |
| --- | --- | --- |
| `code` | yes | Boundary code; a matching boundary **entity** must already exist. |
| `tenantId` | yes | Tenant. |
| `hierarchyType` | yes | Must have a hierarchy definition. |
| `boundaryType` | yes | Must be part of the hierarchy definition. |
| `parent` | no | Parent boundary code; required for every non-root level and must already be persisted. Omit only for the root level. |

### Response — `200 OK`

```json
{
  "ResponseInfo": { "status": "successful" },
  "successfulBoundaryRelationships": [
    {
      "id": "a1b2...-uuid",
      "tenantId": "pg",
      "code": "VILLAGE_001",
      "hierarchyType": "ADMIN",
      "boundaryType": "Village",
      "parent": "LOCALITY_01",
      "auditDetails": { "createdBy": "...", "createdTime": 1718600000000, "lastModifiedBy": "...", "lastModifiedTime": 1718600000000 }
    }
  ],
  "failedBoundaryRelationships": [
    {
      "boundaryRelationship": { "tenantId": "pg", "code": "VILLAGE_002", "hierarchyType": "ADMIN", "boundaryType": "Village", "parent": "LOCALITY_99" },
      "errorCode": "PARENT_NOT_FOUND",
      "errorMessage": "Parent entity for current boundary relationship does not exist."
    }
  ]
}
```

A partial outcome still returns `200 OK`; the caller inspects the two lists. Callers should treat this contract explicitly — `successfulBoundaryRelationships` is the durably-persisted set, `failedBoundaryRelationships` is the work to retry or escalate.

### Per-record error codes

| `errorCode` | Meaning |
| --- | --- |
| `BOUNDARY_ENTITY_DOES_NOT_EXIST` | No boundary entity exists for the given `code` + `tenantId`. |
| `PARENT_NOT_FOUND` | The referenced `parent` relationship is not (yet) persisted. |
| `DUPLICATE_RECORD` | A relationship with this `code` already exists in the database. |
| `DUPLICATE_RECORD_IN_REQUEST` | The same `(tenantId, hierarchyType, code)` appears more than once in this request. |
| `BOUNDARY_TYPE_ERROR` | `boundaryType` is not part of the hierarchy definition. |
| `HIERARCHY_ERROR` | The record's level is not a direct child of its parent's level (or a non-root record has no parent). |
| `HIERARCHY_DEFINITION_DOES_NOT_EXIST_ERR` | No hierarchy definition for the `tenantId` + `hierarchyType`. |
| `BULK_RELATIONSHIP_PERSIST_FAILED` | The atomic commit failed (database error); no record in the validated batch was persisted. |

---

## Build & run

```bash
# Build
mvn clean install

# Run (after configuring datasource & kafka in application.properties)
mvn spring-boot:run
# or
java -jar target/boundary-service-1.0.1.jar
```

### Key configuration (`src/main/resources/application.properties`)

| Property | Default | Purpose |
| --- | --- | --- |
| `server.port` | `8081` | HTTP port |
| `spring.datasource.url` | `jdbc:postgresql://localhost:5432/postgres` | PostgreSQL connection (used by the synchronous bulk write) |
| `spring.flyway.enabled` | `false` | Enable to run DB migrations on startup |
| `kafka.config.bootstrap_server_config` | `localhost:9092` | Kafka brokers |
| `kafka.topics.create.boundary.relationship` | `save-boundary-relationship` | Topic for the async single create (consumed by `egov-persister`) |
| `boundary.default.limit` / `boundary.max.default.limit` | `50` / `300` | Search paging defaults |

> The bulk endpoint writes directly to PostgreSQL via JDBC, so it depends on the datasource and its connection pool. When parallelising bulk submission from the caller, front the database with a connection pool (PgBouncer / PgPool / RDS Proxy) so concurrent requests queue for a connection instead of failing.

---

## Database

Relationships are stored in `boundary_relationship` (`tenantId, code, hierarchyType` primary key; `ancestralMaterializedPath` holds the `|`-delimited ancestor chain used for subtree search). The bulk insert mirrors the columns written by the `egov-persister` mapping in `src/main/resources/boundary-persister.yml`.
