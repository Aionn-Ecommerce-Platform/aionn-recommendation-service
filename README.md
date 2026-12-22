# Aionn Recommendation Service

Product recommendation microservice for the Aionn platform, built with Java 21 and Spring Boot 4.1.2. It owns interaction history, user affinity profiles, item-to-item similarity, popularity snapshots, and the erased-user marker for privacy deletion. It serves home feeds, similar products, "also bought" results, and cart suggestions; it does not own products, stock, orders, or user accounts.

## Architecture

The service exposes REST APIs under `/api/v1/recommendations` on port `8089`. State lives in PostgreSQL (`aionn_recommendation`) and Redis (two-tier recommendation cache); offline rebuild jobs run in-process under ShedLock and serving hydrates catalog/inventory/promotion data through contract ports.

```mermaid
flowchart LR
    Client["Clients via gateway"] --> API["aionn-recommendation-service :8089"]
    Kafka["Kafka integration events"] --> Listeners["Interaction / account listeners"]
    Listeners --> App["Ingest · rebuild jobs · read service"]
    API --> App

    App --> PG[("PostgreSQL · aionn_recommendation")]
    App --> Redis[("Redis · two-tier cache")]
    App --> Catalog["aionn-catalog-service"]
    App --> Inventory["aionn-inventory-service"]
    App --> Ordering["aionn-ordering-service"]
    App --> Promotion["aionn-promotion-service"]
```

Service map:

- `aionn-recommendation-service` (`SERVER_PORT`, default `8089`): REST recommendation API plus in-process ingestion and rebuild schedulers.
- PostgreSQL database `aionn_recommendation` (Flyway `V7.0`): recommendation_interactions, recommendation_user_profiles, recommendation_item_similarity, recommendation_popularity, recommendation_erased_users.
- Redis + Caffeine: two-tier (L1 in-process / L2 Redis) caches for home, similar, and trending results.
- Consumed integration events: catalog (`ProductViewed`, `SearchPerformed`, `WishlistItemAdded`), ordering (`CartItemAdded`, `OrderPlaced`), payment (`PaymentPaid`), identity (`AccountDeleted`).
- Outbound contract calls: catalog (`CatalogProductAttributeQueryPort`), inventory (`StockAvailabilityQueryPort`), ordering (`OrderQueryPort`), promotion (`FlashSaleQueryPort`) used to hydrate and rank candidates; no inbound contract ports are exposed and no integration events are published.

## What it does

- **Interaction ingestion:** converts catalog views/searches/wishlist adds, cart additions, order placements, and payments into weighted interactions with exponential half-life decay (view `1.0`/14 days, search `0.5`/7 days, wishlist `2.5`/30 days, cart `4.0`/30 days, order placed `4.0`/60 days, purchase `6.0`/180 days by default).
- **Home feed:** `/home` returns a personalised feed for authenticated callers and trending results for anonymous callers (optional authentication).
- **Similar products:** `/products/{productId}/similar` ranks on item co-occurrence/similarity with content/popularity fallbacks.
- **Also bought:** `/products/{productId}/also-bought` returns recommendations ranked from co-interaction similarity (using both `CART_ADD` and `PURCHASE` signals) and falls back to category or popularity candidates when collaborative candidates are absent; treat results as recommendations, not confirmed frequent co-purchases.
- **Cart suggestions:** `/cart/suggestions?skuIds=...` returns complementary products for the authenticated user's current cart.
- **Hybrid ranking:** combines collaborative, content, and popularity signals with category affinity, brand affinity, and price fit; candidate over-fetching and max candidate caps bound query cost; cold-start switches from content-only to full hybrid when interaction history is sparse.
- **Offline refresh jobs:** rebuild user profiles, item similarity, and popularity snapshots; prune interactions beyond retention; maintain job metrics; serving results are cached in the two-tier cache.
- **Privacy deletion:** on `AccountDeletedIntegrationEvent`, records the user in `recommendation_erased_users`, erases interactions/profile data, and prevents future ingestion for that user.
- **Flash-sale and availability awareness:** serving filters using inventory availability when available; if the inventory query throws, `InventoryStockAvailabilityAdapter` fails open and treats every requested SKU as available, so recommendations are not a stock guarantee. `RECOMMENDATION_SERVING_MAX_FLASH_SALE_SHARE` (default `0.40`) caps the flash-sale share of the hydrated candidate slate before availability filtering, so returned results can exceed that share if non-sale items are filtered out.

## API surface

All REST responses use the shared `ApiResponse<T>` envelope. `/home`, `/similar`, and `/also-bought` allow anonymous access; `/cart/suggestions` requires authentication.

| Route | Purpose |
| --- | --- |
| `GET /api/v1/recommendations/home` | Personalised home feed (anonymous callers receive trending). |
| `GET /api/v1/recommendations/products/{productId}/similar` | Similar products to a given product. |
| `GET /api/v1/recommendations/products/{productId}/also-bought` | Recommendations from co-interaction similarity (`CART_ADD` + `PURCHASE`), with category/popularity fallback when collaborative candidates are absent. |
| `GET /api/v1/recommendations/cart/suggestions` | Cart complement suggestions (authenticated, requires `skuIds`). |

All endpoints accept `limit` (default `10`, min `1`, max `50`).

## Data and messaging

Flyway `V7.0__init_recommendation_schema.sql` creates `recommendation_interactions`, `recommendation_user_profiles`, `recommendation_item_similarity`, `recommendation_popularity`, and `recommendation_erased_users`.

Consumed integration events: `ProductViewedIntegrationEvent`, `SearchPerformedIntegrationEvent`, `WishlistItemAddedIntegrationEvent` (catalog), `CartItemAddedIntegrationEvent`, `OrderPlacedIntegrationEvent` (ordering), `PaymentPaidIntegrationEvent` (payment), and `AccountDeletedIntegrationEvent` (identity). Ingestion flows through `InteractionIngestService` and `InteractionRetentionService`; no outbound integration events are published.

## Background jobs

Scheduled jobs use ShedLock so only one instance runs each task:

| Job | Schedule | Purpose |
| --- | --- | --- |
| Profile refresh | Fixed delay, default `900000ms` (15 min), batch `500` | Rebuild user affinity profiles from recent interactions. Enabled by `RECOMMENDATION_SCHEDULING_PROFILE_REFRESH_ENABLED`. |
| Item similarity | Fixed delay, default `3600000ms` (1 hour) | Rebuild item-to-item co-occurrence similarity within lookback window. Enabled by `RECOMMENDATION_SCHEDULING_ITEM_SIMILARITY_ENABLED`. |
| Popularity | Fixed delay, default `900000ms` (15 min) | Rebuild popularity snapshots within lookback window. Enabled by `RECOMMENDATION_SCHEDULING_POPULARITY_ENABLED`. |
| Interaction prune | Fixed delay, default `86400000ms` (24 hours), batch `1000` | Delete interactions older than retention (`180` days by default). Enabled by `RECOMMENDATION_SCHEDULING_PRUNE_ENABLED`. |

## Configuration

Secrets are supplied through environment variables (local `envs/recommendation.env`; Kubernetes `aionn-runtime` plus `aionn-db-recommendation`). Never commit real values.

| Variable | Default | Purpose |
| --- | --- | --- |
| `SERVER_PORT` | `8089` | HTTP port. |
| `POSTGRES_HOST`, `POSTGRES_LOCAL_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` | `localhost`, `5432`, `aionn_recommendation`, `postgres`, `postgres` | Recommendation database connection. |
| `DB_POOL_MAX_SIZE`, `DB_POOL_MIN_IDLE` | `10`, `2` | Hikari pool bounds. |
| `REDIS_HOST`, `REDIS_LOCAL_PORT`, `REDIS_PASSWORD` | `localhost`, `6379`, empty | Redis connection for L2 cache. |
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | unset | Kafka bootstrap servers for consuming integration events. |
| `EUREKA_CLIENT_ENABLED`, `EUREKA_URL` | `true`, `http://localhost:8761/eureka/` | Eureka discovery in local Compose; Kubernetes disables it and uses Service DNS. |
| `RECOMMENDATION_SERVING_MAX_PAGE_SIZE`, `..._SEED_LIMIT`, `..._SEED_LOOKBACK_DAYS`, `..._MAX_FLASH_SALE_SHARE` | `50`, `20`, `30`, `0.40` | Serving limits. |
| `RECOMMENDATION_WEIGHT_VIEW_BASE` / `..._HALF_LIFE_DAYS` (same pattern for search, wishlist-add, cart-add, order-placed, purchase) | `1.0`/`14`, `0.5`/`7`, `2.5`/`30`, `4.0`/`30`, `4.0`/`60`, `6.0`/`180` | Interaction weights and decay. |
| `RECOMMENDATION_RANKING_COLLABORATIVE_WEIGHT`, `..._CONTENT_WEIGHT`, `..._POPULARITY_WEIGHT` | `0.50`, `0.35`, `0.15` | Hybrid ranking weights. |
| `RECOMMENDATION_RANKING_CATEGORY_AFFINITY_WEIGHT`, `..._BRAND_AFFINITY_WEIGHT`, `..._PRICE_FIT_WEIGHT` | `0.45`, `0.35`, `0.20` | Affinity/price-fit weights. |
| `RECOMMENDATION_RANKING_CANDIDATE_OVER_FETCH_FACTOR`, `..._MAX_CANDIDATES` | `3`, `200` | Candidate bounds. |
| `RECOMMENDATION_COLD_START_CONTENT_ONLY_THRESHOLD`, `..._FULL_HYBRID_THRESHOLD` | `1`, `5` | Cold-start thresholds. |
| `RECOMMENDATION_PROFILE_MAX_AFFINITIES`, `..._LOOKBACK_DAYS`, similarity/popularity/retention windows | `10`, `180`, `180`/`30`/`180` days | Offline rebuild and retention windows. |
| `RECOMMENDATION_EXECUTION_COMPUTE_TIMEOUT_SECONDS`, `..._UPSERT_BATCH_SIZE` | `900`, `500` | Offline rebuild transaction limits. |
| `RECOMMENDATION_SCHEDULING_*` (`_ENABLED`, `_DELAY_MS`, `_BATCH_SIZE`) | enabled, see jobs table | Background job switches and schedules. |
| `RECOMMENDATION_CACHE_HOME_L1_TTL_SECONDS` / `L1_MAX_SIZE` / `L2_TTL_SECONDS` (same for similar, trending) | home `60`/`1000`/`900`, similar `300`/`2000`/`3600`, trending `60`/`10`/`900` | Two-tier cache tuning. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `OTEL_TRACES_SAMPLER_PROBABILITY` | `http://localhost:4318/v1/traces`, `1.0` | OpenTelemetry trace export. |

## Development

Requires Java 21 and a working Docker-compatible container runtime (`ServiceContextSmokeTest` starts PostgreSQL and Redis with Testcontainers). Tests use JUnit 5, Spring slices, Testcontainers for the full Spring context smoke test, and shared test support. The build resolves `com.aionn.platform:shared-*` artifacts from GitHub Packages or `mavenLocal`; set `GITHUB_ACTOR` and `GITHUB_TOKEN` (or Gradle properties `gpr.user`/`gpr.key`) before building a clean checkout, or install the shared artifacts to `mavenLocal`.

```bash
chmod +x ./gradlew
./gradlew test
./gradlew bootRun
./gradlew bootJar
```

Build and run the container image (the Dockerfile copies the already-built boot jar). The example joins the workspace Compose network `aionn_default` (project name `aionn`) so `postgres-recommendation`, `redis`, `kafka`, `aionn-discovery`, and other service names resolve; start the Compose dependencies first and set the placeholder values locally:

```bash
chmod +x ./gradlew
export POSTGRES_PASSWORD='change-me'
export REDIS_PASSWORD='redis'
./gradlew bootJar
docker build -t aionn-recommendation-service .
docker run --rm -p 8089:8089 --network aionn_default \
  -e POSTGRES_HOST=postgres-recommendation \
  -e POSTGRES_USER=aionn_recommendation_app \
  -e POSTGRES_PASSWORD="$POSTGRES_PASSWORD" \
  -e REDIS_HOST=redis \
  -e REDIS_PASSWORD="$REDIS_PASSWORD" \
  -e EUREKA_URL=http://aionn-discovery:8761/eureka/ \
  -e SPRING_KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
  aionn-recommendation-service
```

In the workspace Docker Compose stack, start it with `infra/scripts/start-local.ps1`; the service connects to `postgres-recommendation`, Redis, Eureka, and Kafka, and reads optional overrides from `envs/recommendation.env`. Local demo recommendation data can be seeded with `infra/scripts/seed-demo.ps1`. In Kubernetes, `aionn-infra` runs `aionn-recommendation-service` as one Deployment with startup/readiness/liveness probes on `/actuator/health*`.
