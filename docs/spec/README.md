# Nodaric — Spezifikation

> Nodaric ist ein Peer-to-Peer-Speichercluster: Unabhängige Nodes schliessen sich zu einem
> Cluster zusammen und stellen dessen Kapazität Nutzern über eine S3-kompatible
> Object-Storage-API zur Verfügung.

**Status:** Entwurf
**Sprache:** Deutsch

## Zweck

Dieses Verzeichnis enthält die normative Spezifikation des Projekts. Sie beschreibt, *was*
Nodaric ist und *wie* es sich verhält — Protokoll, Datenmodell, APIs, Fehlerbehandlung,
Sicherheit und Betrieb. Implementierungsdetails ohne Auswirkung auf die Interoperabilität
gehören in den Code oder nach `docs/`.

## Dokumente

| ID  | Dokument                              | Status  | Beschreibung                                                |
| --- | ------------------------------------- | ------- | ----------------------------------------------------------- |
| 000 | [Vision & Umfang](000-vision.md)      | Entwurf | Problem, Ziele, Nicht-Ziele, Zielgruppe                     |
| 001 | Glossar                               | Entwurf | Einheitliche Begriffe für die gesamte Spezifikation         |
| 002 | Architektur                           | Entwurf | Node-Rollen, Cluster-Topologie, Komponentenübersicht        |
| 003 | Cluster-Mitgliedschaft                | Entwurf | Beitritt/Austritt, Discovery, Fehlererkennung, Gossip       |
| 004 | Objektmodell & Metadaten              | Entwurf | Buckets, Objekte, Versionen, Schlüssel, Konsistenzgarantien |
| 005 | Datenplatzierung & Haltbarkeit        | Entwurf | Chunking, Erasure Coding, Replikation, Reparatur            |
| 006 | Node-Protokoll                        | Entwurf | Wire-Protokoll zwischen Nodes (Transport, Nachrichten, Auth) |
| 007 | S3-API-Oberfläche                     | Entwurf | Unterstützte S3-Operationen und ihre Semantik               |
| 008 | Identität & Sicherheit                | Entwurf | Node-Identität, Nutzer-Auth, Verschlüsselung, Zugriffskontrolle |
| 009 | Betrieb & Observability               | Entwurf | CLI, Konfiguration, Metriken, Upgrades                      |
| 010 | Roadmap                               | Entwurf | Meilensteine und Umfang je Release                          |

Dokumente werden nach und nach ergänzt; diese Tabelle ist das einzige Inhaltsverzeichnis.

## Konventionen

- Ein Thema pro Dokument, nummeriert mit stabiler ID. IDs werden nie wiederverwendet.
- Anforderungen verwenden die Schlüsselwörter nach RFC 2119: **MUSS**, **DARF NICHT**,
  **SOLLTE**, **KANN**.
- Status ist einer von: `Entwurf`, `Review`, `Akzeptiert`, `Ersetzt`.
- Normative Aussagen sind testbar. Offene Fragen werden explizit aufgeführt.

## Vorlage für Dokumente

```markdown
# NNN — Titel

- **Status:** Entwurf
- **Zuletzt aktualisiert:** JJJJ-MM-TT

## Zusammenfassung

Ein Absatz, der die Entscheidung oder das Verhalten beschreibt.

## Motivation

Warum es das gibt; welches Problem es löst.

## Spezifikation

Normativer Inhalt.

## Offene Fragen

- ...
```
