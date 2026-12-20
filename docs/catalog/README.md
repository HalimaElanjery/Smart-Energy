# Catalogue Smart Energy

Le catalogue décrit les quatorze emplacements Delta de la couche de données. Les métadonnées techniques proviennent des schémas des snapshots lus avec Delta-rs. Les clés indiquées sont des clés métier attendues, sans contrainte physique déclarée. Les propriétaires restent à désigner.

## Consultation

- [Catalogue YAML](data_catalog.yml) contient les chemins, versions observées, partitions, colonnes et attributs métier.
- [Dictionnaire](data_dictionary.md) présente les champs et leur sens.
- [Provenance](data_lineage.md) décrit les dépendances de transformation.

Les versions Delta correspondent à l’état observé pendant l’audit. Les données peuvent évoluer. Après une nouvelle exécution autorisée, comparer les schémas aux métadonnées et actualiser le catalogue si nécessaire. Les durées de conservation et les propriétaires doivent être validés par les responsables du projet. Le mode Stream est un rejeu historique simulé.
