Changelog
=========

0.6.3
-----

- [Update] Upgrade base images to 1.1.6
  (`MR139 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/139>`__)

0.6.2
-----

- [Update] (`MR137 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/137>`__)

  - Upgrade ska-sdp-config to 1.7.0
  - Upgrade base images to 1.1.5

0.6.1
-----

- [Fix] (`MR136 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/136>`__):

  - Upgrade base images to 1.1.4 to resolve vulnerabilities
  - Upgrade Python dependencies to resolve vulnerabilities

0.6.0
-----

- [Updates] (`MR134 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/134>`__):

  - Move to python 3.14
  - Update all dependencies
  - Move build process to venv, and move to ubuntu26

0.5.1
-----

- [Bugfix] Remove extra model field from queries
  (`MR133 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/133>`__)

0.5.0
-----

- [Fix] Load ``freq_min_hz`` and ``freq_max_hz`` values from metadata
  (`MR126 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/126>`__)
- [Fix] Strip whitespaces from beginning and end of ``catalogue_name`` before loading to database
  (`MR126 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/126>`__)
- [Update] Added ECSV output format for use with TOPCAT
  (`MR125 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/125>`__)
- [Update] Move all in-memory state to the DB. And allow listing of previous upload information
  (`MR124 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/124>`__)
- [Update] Upgrade ska-sdp-datamodels to 3.0.0. This versions renames and moves the SkyComponent and SkyModel
  classes and their use is updated throughout the GSM.
  (`MR130 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/130>`__)
- [Update] Upgrade ska-sdp-config to 1.6.5
  (`MR129 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/129>`__,
  `MR131 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/131>`__)

0.4.0
-----

- [Update] Use new metadata structure for LSM metadata yaml file
  (`MR122 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/122>`__)
- [Update] Dependencies, including
  (`MR120 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/120>`__,
  `MR122 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/122>`__):

    - ska-sdp-config 1.6.1
    - ska-sdp-datamodels 1.4.0
    - ska-sdp-dataproduct-metadata 1.3.0
    - alembic 1.18.4

- [Changed] Local sky model endpoint updated.
  (`MR118 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/118>`__)

  - CSV downloads by adding format=csv as query parameter.
  - LSM table has pagination.

- [Update] Catch issue when multiple versions are created for the same catalogue at the same time
  (`MR117 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/117>`__)
- [Change] Update LocalSkyModelQuery to do
  (`MR116 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/116>`__):

  - Allow HTTP endpoint to return multiple catalogues
  - Do not allow Flow based search to use multiple catalogues
  - Make Flow based LSM be forced to query by ``catalogue_name``
  - Update HTML page to be clear when no components match the query
  - Upgrade fastapi+uvicorn

- [Update] Delete metadata if ingest fails, or if upload is rejected
  (`MR115 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/115>`__)
- [New] new commands to cleanup catalogues
  (`MR106 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/106>`__)
- [Update] Redirect from '/' to '/docs' Improve swagger example code.
  (`MR112 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/112>`__,
  `MR114 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/114>`__)
- [BREAKING, Remove] Healpix related columns from schema and code
  (`MR105 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/105>`__)
- [Remove] Unused dependencies from pyproject.toml
  (`MR105 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/105>`__)
- [Deprecate] HTML upload page is deprecated
  (`MR105 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/105>`__)
- [Update] Improve error reporting during CSV file validation
  (`MR108 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/108>`__)
- [Fix] Allow only a single metadata file to be uploaded
  (`MR107 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/107>`__)
- [Update] Allow for LSM queries based on any metadata field
  (`MR103 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/103>`__)
- [Update] Process LSM flows with multiple sources requesting different LSM data
  (`MR100 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/100>`__,
  `MR109 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/109>`__,
  `MR111 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/111>`__)
- [Change] Location of the metadata file no longer relies on searching for ska_sdm directory
  (`MR98 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/98>`__)
- [Update] Add all metadata to Local Sky Model and fix bug with resource management
  (`MR99 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/99>`__)
- [Breaking change, Update] Update datamodels to latest
  (`MR96 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/96>`__)

  - Move Catalogue level metadata from components to the catalogue
  - Remove redundant fields
  - Cleanup data files
  - Allow docs pages to work in a kubernetes cluster

- [Update] Make the GSM aware of the Resource Management
  (`MR95 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/95>`__)
- [Update] Added generic migration commands for developers
  (`MR94 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/94>`__)
- [Update] Move LocalSkyModel class to ska-sdp-datamodels repository to
  provide CSV read functionality for pipelines
  (`MR92 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/92>`__)
- [Update] Removed deprecation warning, added more tests
  (`MR90 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/90>`__)
- [Changed] Catalogue version is now auto-assigned at commit time by incrementing the minor
  version per catalogue (e.g. ``0.1.0`` → ``0.2.0``), independently for each catalogue name.
  The ``version`` field has been removed from the upload metadata JSON — it is ignored if present.
  (`MR89 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/89>`__)
- [Fix] Fix use of FOV, converting it to radius
  (`MR88 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/88>`__)
- [Updated] Allow requests of sky components to include operators on any component field
  (`MR87 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/87>`__)
- [Updated] Write all Spectral Index Vectors with a fixed length
  (`MR85 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/85>`__)
- [Updated] Updated models to follow latest standard
  (`MR84 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/84>`__)
- [Added] Endpoint for querying metadata table that supports generic queries and multiple operators
  (`MR83 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/83>`__)


0.3.0
-----

- [Updated] Documentation structure and content
  (`MR81 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/81>`__)

- [Removed] Unused endpoints(
  (`MR79 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/79>`__)
- [Removed] Code generation scripts (``generate_models.py``, ``db_config.py``) in favor of runtime dynamic generation
  (`MR69 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/69>`__)
- [Removed] Unused ``post_process`` function and ``to_json`` method from Source model
  (`MR69 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/69>`__)
- [Removed] Unused ``/optimise-json`` API endpoint
  (`MR69 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/69>`__)
- [Removed]Remove the dependencies on a running PostgreSQL instance for tests
  (`MR59 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/59>`__)
- [Removed] Helm chart
  (`MR58 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/58>`__)

- [BREAKING] Implemented catalogue-level versioning with metadata files. Upload endpoint now requires
  a metadata.json file containing catalogue version, name, description, reference frequency, and epoch.
  All components in an upload share a single semantic version from the metadata file.
- [Added] Batch upload feature with staging table and review workflow for sky survey data:
  (`MR74 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/74>`__)

  - New ``sky_component_staging`` table for temporary upload storage with ``upload_id`` tracking
  - Browser-based upload interface at ``/upload`` endpoint with drag-and-drop support
  - Dataset-level semantic versioning (0.1.0 → 0.2.0)
  - Supports tracking with upload IDs, status queries, and automatic cleanup of temporary files

- [Added] Script to add sample data to database
  (`MR76 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/76>`__)
- [Added] Batch upload endpoint ``/upload-sky-survey-batch`` for atomic multi-file ingestion.
  Supports tracking with upload IDs, status queries, and automatic cleanup of temporary files.
  (`MR61 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/61>`__)
- [Added] Schema-level data validation for uploaded components.
  Invalid components are logged with ingestion failing if any validation errors occur.
  (`MR61 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/61>`__)
- [Added] Scripts to upgrade/downgrade from migrations into scripts in container
  (`MR72 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/72>`__)
- [Added] Utilities to write a local sky model CSV file and associated metadata.
  (`MR71 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/71>`__,
  `MR75 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/75>`__,
  `MR77 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/77>`__)
- [Added] etcd service to docker-compose setup and updated documentation
  (`MR60 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/60>`__)
- [Added] Alembic migrations to ease schema management.
  (`MR57 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/57>`__)
- [Added] Implemented ``_query_gsm_for_lsm`` function to query the Global Sky Model
  database and return components within a specified field of view as ``GlobalSkyModel`` objects.
  (`MR55 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/55>`__)
- [Added] Watcher for creating local sky models from Flow entries
  (`MR51 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/51>`__)
- [Added] Re-instated postgres backend storage starting from version 0.1.4.
  (`MR49 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/49>`__)

- [Updated] ``/local_sky_model`` endpoint to take optional version (only semantic version)
  (`MR82 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/82>`__)
- [Updated] Asynchronous batch upload processing. Uploads now run in background tasks,
  returning immediately with "uploading" status while ingestion proceeds asynchronously.
  This keeps the API responsive during large file uploads.
  (`MR61 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/61>`__)
- [Updated] Dynamic database models for automatic synchronization with ska-sdp-datamodels.
  (`MR69 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/69>`__)

  **Breaking Changes:**

  - Removed separate ``Telescope``, ``Band``, ``WideBandData``, and ``NarrowBandData`` tables
  - Database schema now consists of ``Source`` and ``GlobalSkyModelMetadata`` tables
  - Both models dynamically generate columns from their respective dataclasses at module import time
  - Field names match ska-sdp-datamodels exactly: ``ra``, ``dec``, ``i_pol``, ``healpix_index``

- [Updated] Migrated from deprecated ``@app.on_event("startup")`` to modern FastAPI lifespan
  context manager for application startup and shutdown handling.
  (`MR61 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/61>`__)
- [Updated] Logger ENV variable has changed behaviour, and remove links to Redis
  (`MR58 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/58>`__)

Note
----
The 0.2.0 release has been shelved and should not be used as a reference to main. The 'new' main
is based on version 0.1.4. The development changes post 0.2.0 (under 'Unreleased') were not
released and can also be disregarded.


Unreleased
----------

- Reorganized and updated the documentation
  (`MR44 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/44>`__)
- Fix RTD by upgrading to poetry 2
  (`MR42 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/42>`__)
- Update documentation and Make commands for datasets
  (`MR41 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/41>`__)


0.2.0 (former)
--------------

- Prepare deployment and release new version
  (`MR40 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/40>`__)
- Update uvicorn command line
  (`MR39 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/39>`__)
- Fix Deployment, and small fixes
  (`MR38 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/38>`__)
- Update the Chart and documentation
  (`MR37 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/37>`__)
- Initial Updates for restructure
  (`MR36 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/36>`__)
- Update readme
  (`MR35 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/35>`__)
- Only return default columns by default
  (`MR34 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/34>`__)
- Added free form search to local sky model
  (`MR32 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/32>`__)
- Added file base (polars) backend, sped up MWA (vizier) ingest and RACS (file based) ingest.
  (`MR31 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/31>`__)
- Allow deployments from ci pipelines to techops cluster
  (`MR30 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/30>`__)
- Reimplement precise cone search
  (`MR29 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/29>`__)


0.1.4
-----

- Bumped version to 0.1.4
  (`MR28 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/28>`__)
- Update docs to reflect changes to GSM
  (`MR27 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/27>`__)
- Increase code coverage
  (`MR26 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/26>`__)
- Use the ska-sdp-python image
  (`MR25 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/25>`__)
- Modify schema to include spectral index, variability, curvature, polarisation
  (`MR24 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/24>`__)
- Added flux minimum to query
  (`MR23 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/23>`__)


0.1.3
-----

- Changes to allow ingest of an arbitrary catalogue for testing.
  (`MR22 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/22>`__)
- Improve Local Sky Model creation speed
  (`MR21 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/21>`__)
- Make dev db available
  (`MR20 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/20>`__)
- Quick fix for key error
  (`MR19 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/19>`__)
- Speed up cone search
  (`MR18 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/18>`__)
- Fixed up dockerfile, ensure DB connection is up and running before finishing app startup
  (`MR17 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/17>`__)
- Make the ingest generic to be able to process both vizier and file based catalogue
  (`MR16 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/16>`__)
- Implement Cone Search
  (`MR15 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/15>`__)
- PG-Sphere extension removal
  (`MR14 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/14>`__)
- Addition of some logs
  (`MR13 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/13>`__)
- Added AOI model for DB based selects
  (`MR12 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/12>`__)
- Add probes, update volumes, update docker compose
  (`MR11 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/11>`__)
- Ingest GLEAM catalogue, updated models, added test endpoints
  (`MR10 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/10>`__)
- Use sqlalchemy for Data models
  (`MR7 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/7>`__)
- Add basic documentation
  (`MR5 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/5>`__)
- Documentation structure updates
  (`MR4 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/4>`__)
- Update dependencies to fix failing docs build
  (`MR3 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/3>`__)

0.1.1
-----
- Bump release
  (`MR2 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/2>`__)

0.1.0
-----

- Helm chart for Postgresql backend with pgsphere extension and a fastAPI
  (`MR1 <https://gitlab.com/ska-telescope/sdp/ska-sdp-global-sky-model/-/merge_requests/1>`__)
