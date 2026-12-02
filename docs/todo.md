# Ideen und zurückgestellte Entscheidungen

## Lesepfad: dynamisches Striping über Replikate

- **Status:** zurückgestellt (2026-11-30), nicht in v1
- **Idee:** Bei r ≥ 3 liegen Chunks auf mehreren Nodes. Statt alle Chunks lokal zu lesen,
  verteilt der angefragte Node die Chunk-Anfragen auf die lokale Platte und die Replikate.
  Latenz und Durchsatz werden laufend gemessen; die Entscheidung fällt pro Objekt oder pro
  Zeitfenster.
- **Nutzen:** Höhere Aggregatbandbreite, wenn das Netz schneller ist als die Platte
  (10 GbE oder mehr). Bei 1 GbE schadet es.
- **Voraussetzung:** Chunks sind unveränderlich, jedes Replikat ist gültig. Integrität per
  BLAKE3 prüfen.
- **Offen:** Messverfahren, Schwellwerte, Verhalten bei Node-Ausfall, Wechselwirkung mit
  Repair-Traffic.
- **Ziel:** Der Cluster optimiert den Lesepfad selbst, ohne Konfiguration.