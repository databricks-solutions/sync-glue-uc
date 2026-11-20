"""Shared building blocks for the Glue <-> Unity Catalog bi-directional sync.

Every component (Glue->UC Lambdas, initial sync job, UC->Glue job, UC->Glue Lambdas) imports the
same name-mapping, quoting and type-conversion code so that both directions agree on how a Glue
database maps to a UC catalog/schema."""
