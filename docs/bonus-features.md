# Blinkut Flash Sale — Official Bonus Features (+30 pts)

## Bonus 1 — Nearest-Store Fulfilment
- **Migration:** [003_store_locations.up.sql](file:///d:/BlinkutFlashSale/services/inventory-service/migrations/003_store_locations.up.sql) / [down.sql](file:///d:/BlinkutFlashSale/services/inventory-service/migrations/003_store_locations.down.sql) (seeds 5 sample dark stores with lat/lng; no PostGIS extension required).
- **Service:** [bonus-features.ts](file:///d:/BlinkutFlashSale/services/inventory-service/src/bonus-features.ts)
- **Endpoints (exposed via API Gateway & Inventory Service):**
  - `GET /api/inventory/nearest?product_id=...&lat=...&lng=...&qty=1&max_distance_km=50` — ranks active dark stores with `available_qty >= qty` using exact Haversine distance.
  - `POST /api/cart/reserve/nearest` — `{ product_id, lat, lng, qty }` → attempts atomic PostgreSQL reservation nearest-first, **automatically falling back to the next closest store** if the closest sells out in a concurrent race (**zero overselling**).
  - `PUT /internal/stores/:storeId/location` — internal auth endpoint to register/update dark-store coordinates.
- **Verified:** Real PostgreSQL 18.3 test (`bonus-features.integration.test.ts`) confirms distance ordering, fallback from sold-out `store-near` → `store-mid` → `store-far`, `409 SOLD_OUT` when no store fits, and `oversell_count = 0`.

## Bonus 2 — Restock Suggestions from Sales Velocity
- **Service:** [bonus-features.ts](file:///d:/BlinkutFlashSale/services/inventory-service/src/bonus-features.ts)
- **Endpoint:**
  - `GET /api/inventory/restock-suggestions?store_id=...&window_minutes=60&lead_time_hours=2&target_cover_hours=6`
- **How it works:** Aggregates real `CONFIRM` (and early `RESERVE`) demand directly from the append-only `inventory_ledger` table inside the sliding window, returning `velocity_per_hour`, `estimated_hours_until_stockout`, `recommended_restock_qty`, and `urgency` (`CRITICAL` / `HIGH` / `MEDIUM` / `LOW`).
- **Verified:** Real PostgreSQL 18.3 test confirms `8` confirmed units in 60 min with `2` left → `velocity=8/hr`, `ETA=0.25h`, `urgency=CRITICAL`, `recommended_restock_qty=46`, sorted ahead of `LOW` stock items.

## Bonus 3 — Production Kubernetes / Helm Chart
- **Chart directory:** `infra/helm/blinkut-flash-sale/`
  - [Chart.yaml](file:///d:/BlinkutFlashSale/infra/helm/blinkut-flash-sale/Chart.yaml)
  - [values.yaml](file:///d:/BlinkutFlashSale/infra/helm/blinkut-flash-sale/values.yaml)
  - [templates/configmap.yaml](file:///d:/BlinkutFlashSale/infra/helm/blinkut-flash-sale/templates/configmap.yaml)
  - [templates/services.yaml](file:///d:/BlinkutFlashSale/infra/helm/blinkut-flash-sale/templates/services.yaml) (all 7 Deployments, Services, HPAs, PDBs, non-root `readOnlyRootFilesystem`, Prometheus annotations, liveness/readiness probes)
  - [templates/ingress.yaml](file:///d:/BlinkutFlashSale/infra/helm/blinkut-flash-sale/templates/ingress.yaml)
  - [secret-template.yaml](file:///d:/BlinkutFlashSale/infra/helm/blinkut-flash-sale/secret-template.yaml) (placeholders only — zero committed secrets)
- **Deploy command:**
  ```bash
  # Apply secrets first (never commit real secrets)
  kubectl apply -f infra/helm/blinkut-flash-sale/secret-template.yaml
  helm upgrade --install blinkut infra/helm/blinkut-flash-sale --namespace blinkut --create-namespace
  ```
