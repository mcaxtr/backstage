---
'@backstage/plugin-catalog-backend': patch
---

Fixed a bug that left stale relations in catalog entities and search results when a provider or orphan cleanup removed the entity that reported them.
